"""One-at-a-time upload schedule and the Google Drive archive sweep."""

from __future__ import annotations

import asyncio
import os
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from loguru import logger

from core.automation import automation_enabled
from core.config import ChannelConfig, Settings, channel_label, is_inside
from core.database import Database, VideoBusy, VideoNotFound
from core.drive_archiver import DriveArchiver
from core.queue_scanner import QueueScanner
from uploaders.base import ContentBlockedError, DailyLimitReachedError, SessionExpiredError, UploadStepError
from uploaders.youtube_api import YouTubeDataApiUploader
from uploaders.youtube_shorts import YouTubeShortsUploader


def _parse_jakarta(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    zone = ZoneInfo("Asia/Jakarta")
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=zone)
    return parsed.astimezone(zone)


def _retry_decision(raw_publish_at: str | None, privacy: str) -> dict:
    moment = _parse_jakarta(raw_publish_at)
    now = datetime.now(ZoneInfo("Asia/Jakarta"))
    if moment is not None and moment >= now + timedelta(minutes=10):
        return {
            "publish_at": moment.isoformat(timespec="seconds"),
            "privacy": privacy or "public",
            "slot_claim": None,
            "message": f"Dijadwalkan ulang untuk tayang pukul {moment.strftime('%H:%M')}",
        }
    claim = moment.isoformat(timespec="seconds") if moment is not None else None
    return {
        "publish_at": None,
        "privacy": "public",
        "slot_claim": claim,
        "message": "Jam jadwal sudah lewat — langsung dipublikasikan sekarang",
    }


def day_bounds(moment: datetime) -> tuple[str, str]:
    start = moment.replace(hour=0, minute=0, second=0, microsecond=0)
    end = start + timedelta(days=1)
    return start.isoformat(timespec="seconds"), end.isoformat(timespec="seconds")


PREP_MINUTES = 60


def _newest_credential(profile_dir: Path) -> tuple[str, float] | None:
    newest: tuple[str, float] | None = None
    for name in ("youtube_token.json", "storage_state.json"):
        path = profile_dir / name
        try:
            mtime = path.stat().st_mtime
        except OSError:
            continue
        if newest is None or mtime > newest[1]:
            newest = (name, mtime)
    return newest


def _upload_cooldown_seconds() -> int:
    raw = os.getenv("UPLOAD_COOLDOWN_SECONDS", "60").strip()
    try:
        return max(0, int(raw))
    except ValueError:
        return 60


def slot_minutes(slot: str) -> int:
    hour, minute = slot.split(":")
    return int(hour) * 60 + int(minute)


def in_prep_window(slot: str, moment: datetime, prep_minutes: int = PREP_MINUTES) -> bool:
    """True only during the hour before a slot. A slot that already passed is skipped."""
    current = moment.hour * 60 + moment.minute
    slot_at = slot_minutes(slot)
    start = (slot_at - prep_minutes) % (24 * 60)
    if start < slot_at:
        return start <= current < slot_at
    return current >= start or current < slot_at


def publish_moment(moment: datetime, slot: str) -> datetime:
    hour, minute = slot.split(":")
    target = moment.replace(hour=int(hour), minute=int(minute), second=0, microsecond=0)
    if target <= moment:
        target += timedelta(days=1)
    return target


def due_publish_times(channel: ChannelConfig, moment: datetime, prep_minutes: int = PREP_MINUTES) -> list[datetime]:
    """Publish times whose prep hour is open, using that calendar day's weekday schedule."""
    start = moment.replace(hour=0, minute=0, second=0, microsecond=0)
    found: list[datetime] = []
    for offset in (0, 1):
        day = start + timedelta(days=offset)
        for slot in channel.times_on(day):
            hour, minute = slot.split(":")
            publish = day.replace(hour=int(hour), minute=int(minute), second=0, microsecond=0)
            prep = publish - timedelta(minutes=prep_minutes)
            if prep <= moment < publish:
                found.append(publish)
    found.sort()
    return found


def board_occurrences(moment: datetime, channel: ChannelConfig, prep_minutes: int = PREP_MINUTES) -> list[datetime]:
    """Today's publish times, plus tomorrow's slot when its prep hour has already started."""
    start = moment.replace(hour=0, minute=0, second=0, microsecond=0)
    found: list[datetime] = []
    for offset in (0, 1):
        day = start + timedelta(days=offset)
        for slot in channel.times_on(day):
            hour, minute = slot.split(":")
            publish = day.replace(hour=int(hour), minute=int(minute), second=0, microsecond=0)
            prep = publish - timedelta(minutes=prep_minutes)
            if offset == 0 or prep <= moment < publish:
                found.append(publish)
    found.sort()
    return found


def _slot_state(now: datetime, publish: datetime, assigned: dict | None, active: dict, channel_id: str, stamp: str) -> str:
    status = assigned["status"] if assigned else ""
    if status in {"uploaded_pending_archive", "archived"}:
        return "siap_tayang" if now < publish else "selesai"
    if status == "blocked":
        return "diblokir"
    if active.get("channel_id") == channel_id and active.get("publish_at") == stamp:
        return "sedang_upload"
    if now >= publish:
        return "lewat"
    if publish - timedelta(minutes=PREP_MINUTES) <= now < publish:
        return "menunggu"
    return "terjadwal"


class UploaderScheduler:
    """Serializes browser uploads with an asyncio lock and a single worker."""

    def __init__(self, settings: Settings, db: Database) -> None:
        self.settings = settings
        self.db = db
        self.scanner = QueueScanner(settings, db)
        self.archiver = DriveArchiver(settings, db)
        self.uploader = YouTubeShortsUploader(settings)
        self.api_uploader = YouTubeDataApiUploader(settings)
        self.upload_lock = asyncio.Lock()
        self._jobs: asyncio.Queue[dict] = asyncio.Queue()
        self._tick_lock = asyncio.Lock()
        self._scheduler: AsyncIOScheduler | None = None
        self._worker_task: asyncio.Task | None = None
        self.active_jobs = 0
        self.worker_status = "idle"
        self.worker_detail = ""
        self.last_error = ""
        self.blocked_channels: set[str] = set()
        self.blocked_at: dict[str, float] = {}
        self.consecutive_failures: dict[str, int] = {}
        self._queued_video_ids: set[int] = set()
        self._cooldown_until = 0.0
        self.skipped_slots: set[tuple[str, str]] = set()
        self._skipped_slot_seen: dict[tuple[str, str], datetime] = {}
        self.limit_notices: list[dict] = []
        self._notice_seq = 0
        self.active_video: dict | None = None

    async def start(self) -> None:
        interrupted = self.db.reset_interrupted_uploads()
        if interrupted:
            logger.warning("Re-queued {} upload(s) interrupted by the last shutdown", interrupted)
        self._worker_task = asyncio.create_task(self._worker_loop(), name="uploader-worker")
        self._scheduler = AsyncIOScheduler()
        self._scheduler.add_job(
            self.tick,
            "interval",
            seconds=self.settings.scan_interval_seconds,
            id="queue-tick",
            max_instances=1,
            coalesce=True,
            next_run_time=datetime.now(),
        )
        self._scheduler.add_job(
            self.archive_sweep,
            "interval",
            minutes=self.settings.archive_sweep_minutes,
            id="archive-sweep",
            max_instances=1,
            coalesce=True,
        )
        self._scheduler.start()
        logger.info(
            "Scheduler started (scan every {}s, archive sweep every {} min, timezone {})",
            self.settings.scan_interval_seconds,
            self.settings.archive_sweep_minutes,
            self.settings.timezone,
        )

    async def shutdown(self) -> None:
        if self._scheduler is not None:
            self._scheduler.shutdown(wait=False)
            self._scheduler = None
        if self._worker_task is not None:
            self._worker_task.cancel()
            try:
                await self._worker_task
            except asyncio.CancelledError:
                pass
            self._worker_task = None

    async def tick(self) -> int:
        if self._tick_lock.locked():
            return 0
        async with self._tick_lock:
            try:
                added = await self.scanner.scan()
            except Exception:
                logger.exception("Queue scan failed")
                return 0
            if added:
                logger.info("Registered {} new video(s)", added)
            try:
                self._enqueue_due_if_idle()
            except Exception:
                logger.exception("Schedule check failed")
            return added

    async def scan_now(self) -> int:
        return await self.tick()

    async def archive_sweep(self) -> None:
        try:
            pending = self.db.list_ids_by_status("uploaded_pending_archive")
        except Exception:
            logger.exception("Archive sweep could not read the database")
            return
        if not pending or self.active_jobs > 0 or self.upload_lock.locked():
            return
        sample = self.db.get_video(pending[0])
        self._enqueue(
            {
                "type": "sweep",
                "video_id": pending[0],
                "channel_id": sample["channel_id"] if sample else "",
                "filename": f"{len(pending)} pending",
            }
        )
        logger.info("Archive sweep queued for {} video(s)", len(pending))

    def request_upload(self, video_id: int) -> None:
        video = self.db.get_video(video_id)
        if video is None:
            raise VideoNotFound(str(video_id))
        if video["status"] not in {"queued", "failed"}:
            raise VideoBusy("This video is not waiting to be uploaded")
        channel = self.settings.channel_by_id(video["channel_id"])
        if channel is None:
            raise VideoBusy("This channel is not configured in channels.json")
        if channel.platform != "youtube_shorts":
            raise VideoBusy(f"No uploader is configured for platform {channel.platform}")
        self.db.set_publish_at(video_id, None)
        return self._begin_upload(video_id)

    def retry_failed(self, video_id: int) -> dict:
        """Upload a failed video now, keeping a future slot or publishing if that slot is gone."""
        video = self.db.get_video(video_id)
        if video is None:
            raise VideoNotFound(str(video_id))
        if video["status"] != "failed":
            raise VideoBusy("This video is not waiting to be retried")
        decision = _retry_decision(video.get("publish_at"), video.get("privacy") or "public")
        if not self.db.prepare_retry(
            video_id,
            publish_at=decision["publish_at"],
            privacy=decision["privacy"],
            slot_claim=decision["slot_claim"],
        ):
            raise VideoBusy("This video is not waiting to be retried")
        self._begin_upload(video_id)
        logger.info("Retry for {} — {}", video["filename"], decision["message"])
        return {"id": video_id, "ok": True, "message": decision["message"], "status": "uploading"}

    def _begin_upload(self, video_id: int) -> None:
        video = self.db.get_video(video_id)
        if video is None:
            raise VideoNotFound(str(video_id))
        if video["status"] not in {"queued", "failed"}:
            raise VideoBusy("This video is not waiting to be uploaded")
        channel = self.settings.channel_by_id(video["channel_id"])
        if channel is None:
            raise VideoBusy("This channel is not configured in channels.json")
        if channel.platform != "youtube_shorts":
            raise VideoBusy(f"No uploader is configured for platform {channel.platform}")
        if video_id in self._queued_video_ids:
            raise VideoBusy("This video is already being uploaded")
        self.blocked_channels.discard(video["channel_id"])
        self.blocked_at.pop(video["channel_id"], None)
        self.consecutive_failures[video["channel_id"]] = 0
        self._clear_channel_notices(video["channel_id"])
        self._enqueue(
            {
                "type": "upload",
                "video_id": video_id,
                "channel_id": video["channel_id"],
                "filename": video["filename"],
            }
        )
        logger.info("Manual upload queued for {}", video["filename"])

    def notify_queue(self) -> None:
        """Look again for a due slot after a failed video returns to the queue."""
        try:
            self._enqueue_due_if_idle()
        except Exception:
            logger.exception("Schedule check failed")

    def request_archive(self, video_id: int) -> None:
        video = self.db.get_video(video_id)
        if video is None:
            raise VideoNotFound(str(video_id))
        if video["status"] != "uploaded_pending_archive":
            raise VideoBusy("Only videos waiting for Google Drive can be archived now")
        self._enqueue(
            {
                "type": "archive",
                "video_id": video_id,
                "channel_id": video["channel_id"],
                "filename": video["filename"],
            }
        )

    async def _worker_loop(self) -> None:
        while True:
            job = await self._jobs.get()
            try:
                async with self.upload_lock:
                    await self._dispatch(job)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Background job failed")
            finally:
                self.active_jobs = max(0, self.active_jobs - 1)
                self._jobs.task_done()
                if self.active_jobs == 0 and not self.upload_lock.locked():
                    self.worker_status = "idle"
                    self.worker_detail = ""
                    self.active_video = None
                    if job.get("type") == "upload":
                        cooldown = _upload_cooldown_seconds()
                        if cooldown:
                            self._cooldown_until = time.monotonic() + cooldown
                            logger.info("Waiting {}s before the next scheduled upload", cooldown)
                            await asyncio.sleep(cooldown)
                            self._cooldown_until = 0.0
                    try:
                        self._enqueue_due_if_idle()
                    except Exception:
                        logger.exception("Schedule check failed")

    async def _dispatch(self, job: dict) -> None:
        kind = job.get("type")
        if kind == "upload":
            await self._upload_and_archive(int(job["video_id"]))
        elif kind == "archive":
            self.worker_status = "archiving"
            self.worker_detail = f"{job.get('channel_id', '')} · {job.get('filename', '')}".strip(" ·")
            await self.archiver.archive_video(int(job["video_id"]))
        elif kind == "sweep":
            self.worker_status = "archiving"
            self.worker_detail = "Archive sweep"
            for video_id in self.db.list_ids_by_status("uploaded_pending_archive"):
                await self.archiver.archive_video(video_id)

    async def _upload_and_archive(self, video_id: int) -> None:
        try:
            await self._upload_and_archive_locked(video_id)
        finally:
            self._queued_video_ids.discard(video_id)

    async def _upload_and_archive_locked(self, video_id: int) -> None:
        video = self.db.get_video(video_id)
        if video is None or video["status"] not in {"queued", "uploading"}:
            return
        channel = self.settings.channel_by_id(video["channel_id"])
        if channel is None or channel.id != video["channel_id"]:
            self._fail(
                video,
                video["channel_id"],
                "Channel is not configured in channels.json",
                session=False,
            )
            return
        path = Path(video["filepath"])
        expected = self.settings.queue_dir / channel.id
        if path.parent.name != channel.id or not is_inside(path, expected):
            self._fail(
                video,
                channel.id,
                f"Video is not inside queue/{channel.id}",
                session=False,
            )
            return
        profile = self.settings.profiles_dir / channel.id
        label = channel_label(channel.id, channel.name)
        if channel.platform != "youtube_shorts":
            self._fail(video, channel.id, f"Unsupported platform {channel.platform}", session=False)
            return
        if not self.db.mark_uploading(video_id):
            logger.warning("Upload for video {} was no longer waiting in stock", video_id)
            return
        self.worker_status = "uploading"
        self.worker_detail = f"{label} · {video['filename']}"
        self.active_video = {
            "channel_id": channel.id,
            "label": label,
            "filename": video["filename"],
            "publish_at": video.get("publish_at") or "",
            "phase": "uploading",
        }
        try:
            uploader = self.api_uploader if (profile / "youtube_token.json").is_file() else self.uploader
            url = await uploader.upload(video, channel, profile)
        except DailyLimitReachedError:
            self._skip_daily_limit(video, channel, label)
            return
        except ContentBlockedError as exc:
            self._leave_blocked(video, str(exc))
            return
        except SessionExpiredError as exc:
            self._return_expired_session(video, channel, label, str(exc))
            return
        except UploadStepError as exc:
            self._fail(video, channel.id, str(exc), session=False)
            return
        except Exception as exc:
            logger.exception("Upload failed for {}", video["filename"])
            self._fail(video, channel.id, str(exc), session=False)
            return

        if not str(url or "").strip():
            self._fail(
                video,
                channel.id,
                "Upload was not verified as Scheduled or Public. The local file was kept.",
                session=False,
            )
            return

        uploaded_at = self.settings.now().isoformat(timespec="seconds")
        if not self.db.mark_uploaded(video_id, url or None, uploaded_at):
            logger.error("Upload finished but the row was not marked uploaded: {}", video_id)
            return
        self.consecutive_failures[channel.id] = 0
        self.blocked_channels.discard(channel.id)
        self.blocked_at.pop(channel.id, None)
        self._clear_channel_notices(channel.id)
        self.last_error = ""
        self.worker_status = "archiving"
        try:
            archived = await self.archiver.archive_video(video_id)
        except Exception as exc:
            logger.exception("Archive failed for {}", video["filename"])
            self.last_error = f"Archive failed for {video['filename']}: {exc}"
            return
        if not archived:
            fresh = self.db.get_video(video_id)
            if fresh and fresh.get("error_message"):
                self.last_error = fresh["error_message"]

    def _skip_daily_limit(self, video: dict, channel, label: str) -> None:
        """Put the clip back in stock and skip only this channel's current hour."""
        publish_at = str(video.get("publish_at") or "")
        self.db.requeue_video_on_limit(video["id"])
        if publish_at:
            self._remember_skipped_slot(channel.id, publish_at)
        message = (
            f"Batas upload harian penuh untuk channel {label} — "
            "klip video dikembalikan ke stock dan jadwal jam ini dilewati."
        )
        self._push_notice(channel.id, label, message)
        logger.warning(message)

    def _return_expired_session(self, video: dict, channel, label: str, message: str) -> None:
        """Keep the file in stock and pause the channel until its Studio session is refreshed."""
        self.db.requeue_video_on_limit(video["id"])
        self._block_channel(channel.id)
        notice = (
            f"Sesi YouTube habis untuk channel {label} — klip dikembalikan ke stock. "
            "Login ulang profil channel ini."
        )
        self._push_notice(channel.id, label, notice)
        self.last_error = message
        logger.error(notice)

    def _remember_skipped_slot(self, channel_id: str, publish_at: str) -> None:
        self._prune_skipped_slots()
        key = (str(channel_id), str(publish_at))
        self.skipped_slots.add(key)
        self._skipped_slot_seen[key] = self.settings.now()

    def _prune_skipped_slots(self) -> None:
        cutoff = self.settings.now() - timedelta(hours=36)
        stale = [key for key, seen in self._skipped_slot_seen.items() if seen < cutoff]
        for key in stale:
            self.skipped_slots.discard(key)
            self._skipped_slot_seen.pop(key, None)

    def _push_notice(self, channel_id: str, label: str, message: str) -> None:
        self._prune_notices()
        self._notice_seq += 1
        now = self.settings.now()
        self.limit_notices.append(
            {
                "id": f"limit-{self._notice_seq}",
                "channel_id": channel_id,
                "label": label,
                "message": message,
                "created_at": now.isoformat(timespec="seconds"),
                "expires_at": (now + timedelta(hours=18)).isoformat(timespec="seconds"),
            }
        )

    def _prune_notices(self) -> None:
        now = self.settings.now()
        kept = []
        for item in self.limit_notices:
            try:
                expires = datetime.fromisoformat(item["expires_at"])
            except (TypeError, ValueError):
                continue
            if expires.tzinfo is None:
                expires = expires.replace(tzinfo=now.tzinfo)
            if expires > now:
                kept.append(item)
        self.limit_notices = kept

    def _clear_channel_notices(self, channel_id: str) -> None:
        self.limit_notices = [item for item in self.limit_notices if item["channel_id"] != channel_id]

    def dismiss_notice(self, notice_id: str) -> bool:
        before = len(self.limit_notices)
        self.limit_notices = [item for item in self.limit_notices if item["id"] != notice_id]
        return len(self.limit_notices) != before

    def notice_payload(self) -> list[dict]:
        self._prune_notices()
        return list(self.limit_notices)

    def _fail(self, video: dict, channel_id: str, message: str, *, session: bool) -> None:
        """Record the failure and leave the queued file on disk for a retry."""
        self.db.mark_failed(video["id"], message)
        logger.error("Local file kept for retry: {}", video.get("filepath") or video.get("filename"))
        count = self.consecutive_failures.get(channel_id, 0) + 1
        self.consecutive_failures[channel_id] = count
        if session or count >= 3:
            self._block_channel(channel_id)
            logger.error(
                "Paused scheduled uploads for {} after {} failure(s). {}",
                channel_id,
                count,
                message,
            )
        else:
            logger.error("Upload failed for {} on {}: {}", video["filename"], channel_id, message)
        self.last_error = message

    def _leave_blocked(self, video: dict, message: str) -> None:
        self.db.mark_blocked(video["id"], message)
        self.last_error = message
        logger.warning("Left a blocked video in place: {} ({})", video["filename"], message)

    def _enqueue_due_if_idle(self) -> None:
        if not automation_enabled(self.settings):
            logger.debug("Automation is off; scheduled uploads stay in stock")
            return
        if self.active_jobs > 0 or self.upload_lock.locked():
            return
        if time.monotonic() < self._cooldown_until:
            return
        found = self._find_due()
        if found is None:
            return
        video, channel, publish_at = found
        if video["id"] in self._queued_video_ids:
            return
        self.db.set_publish_at(video["id"], publish_at)
        self._enqueue(
            {
                "type": "upload",
                "video_id": video["id"],
                "channel_id": channel.id,
                "filename": video["filename"],
            }
        )
        logger.info("Scheduled upload for {} ({})", video["filename"], channel.id)

    def _find_due(self) -> tuple[dict, object, str] | None:
        now = self.settings.now()
        self._prune_skipped_slots()
        start, end = day_bounds(now)
        for channel in self.settings.load_channels():
            if not channel.enabled or channel.platform != "youtube_shorts":
                continue
            self._check_profile_refreshed(channel.id)
            if channel.id in self.blocked_channels:
                logger.debug("Skipping {}: scheduled uploads are paused", channel.id)
                continue
            done = self.db.count_uploaded_between(start, end, channel.id)
            if done >= channel.max_daily_uploads:
                continue
            zone = ZoneInfo(self.settings.timezone)
            noted_deferral = False
            for publish_at in due_publish_times(channel, now):
                publish = publish_at.isoformat(timespec="seconds")
                if (channel.id, publish) in self.skipped_slots:
                    logger.debug("Skipping {} at {}: daily upload limit already reached", channel.id, publish)
                    continue
                if self.db.video_for_publish(channel.id, publish) is not None:
                    continue
                if self.db.queued_for_slot(channel.id, publish):
                    continue
                video = self.db.next_diverse_queued(
                    channel.id,
                    publish_at.astimezone(zone).date(),
                    zone,
                )
                if video is not None:
                    return video, channel, publish
                if not noted_deferral and self.db.oldest_queued(channel.id) is not None:
                    logger.info(
                        "Deferred scheduled upload for {}: remaining clips repeat a title or today's source video",
                        channel.id,
                    )
                    noted_deferral = True
        return None

    def schedule_board(self) -> list[dict]:
        now = self.settings.now()
        self._prune_skipped_slots()
        active = self.active_video or {}
        rows: list[dict] = []
        for channel in self.settings.load_channels():
            if not channel.enabled:
                continue
            label = channel_label(channel.id, channel.name)
            zone = ZoneInfo(self.settings.timezone)
            upcoming = None
            upcoming_day = None
            claimed_next = False
            for publish in board_occurrences(now, channel):
                stamp = publish.isoformat(timespec="seconds")
                assigned = self.db.video_for_publish(channel.id, stamp)
                if (channel.id, stamp) in self.skipped_slots and assigned is None:
                    state = "dilewati"
                else:
                    state = _slot_state(now, publish, assigned, active, channel.id, stamp)
                filename = ""
                if assigned is not None:
                    filename = assigned["filename"]
                elif state in {"menunggu", "sedang_upload"} or (state == "terjadwal" and not claimed_next):
                    day = publish.astimezone(zone).date()
                    if upcoming_day != day:
                        upcoming = self.db.next_diverse_queued(channel.id, day, zone)
                        upcoming_day = day
                    filename = upcoming["filename"] if upcoming else ""
                    if state in {"menunggu", "terjadwal"}:
                        claimed_next = True
                rows.append(
                    {
                        "channel_id": channel.id,
                        "label": label,
                        "publish_at": stamp,
                        "upload_at": (publish - timedelta(minutes=PREP_MINUTES)).isoformat(timespec="seconds"),
                        "state": state,
                        "filename": filename,
                    }
                )
        rows.sort(key=lambda item: item["publish_at"])
        return rows

    def _block_channel(self, channel_id: str) -> None:
        self.blocked_channels.add(channel_id)
        self.blocked_at[channel_id] = time.time()

    def _check_profile_refreshed(self, channel_id: str) -> bool:
        if channel_id not in self.blocked_channels:
            return False
        newest = _newest_credential(self.settings.profiles_dir / channel_id)
        if newest is None or newest[1] <= self.blocked_at.get(channel_id, 0):
            return False
        self._clear_pause(channel_id)
        logger.info("Detected refreshed {} for {} — resuming scheduled uploads", newest[0], channel_id)
        return True

    def refresh_blocked_profiles(self) -> None:
        resumed = False
        for channel_id in list(self.blocked_channels):
            if self._check_profile_refreshed(channel_id):
                resumed = True
        if resumed:
            self.notify_queue()

    def unpause_channel(self, channel_id: str) -> None:
        self._clear_pause(channel_id)
        logger.info("Resumed scheduled uploads for {}", channel_id)
        self.notify_queue()

    def _clear_pause(self, channel_id: str) -> None:
        self.blocked_channels.discard(channel_id)
        self.blocked_at.pop(channel_id, None)
        self.consecutive_failures[channel_id] = 0
        self._clear_channel_notices(channel_id)
        if not self.blocked_channels:
            self.last_error = ""

    def _enqueue(self, job: dict) -> None:
        if job.get("type") == "upload":
            video_id = int(job["video_id"])
            if video_id in self._queued_video_ids:
                raise VideoBusy("This video is already being uploaded")
            self._queued_video_ids.add(video_id)
        self.active_jobs += 1
        if job["type"] == "upload":
            self.worker_status = "uploading"
        elif self.worker_status == "idle":
            self.worker_status = "archiving"
        detail = f"{job.get('channel_id', '')} · {job.get('filename', '')}".strip(" ·")
        if detail:
            self.worker_detail = detail
        self._jobs.put_nowait(job)
