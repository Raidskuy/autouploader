"""One-at-a-time upload schedule and the Google Drive archive sweep."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from pathlib import Path

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from loguru import logger

from core.config import Settings, is_inside
from core.database import Database, VideoBusy, VideoNotFound
from core.drive_archiver import DriveArchiver
from core.queue_scanner import QueueScanner
from uploaders.base import SessionExpiredError, UploadStepError
from uploaders.youtube_shorts import YouTubeShortsUploader


def day_bounds(moment: datetime) -> tuple[str, str]:
    start = moment.replace(hour=0, minute=0, second=0, microsecond=0)
    end = start + timedelta(days=1)
    return start.isoformat(timespec="seconds"), end.isoformat(timespec="seconds")


def slots_passed(upload_times: list[str], moment: datetime) -> int:
    """How many of today's HH:MM slots are due (the clock has reached them)."""
    current = moment.hour * 60 + moment.minute
    count = 0
    for raw in upload_times:
        hour, minute = raw.split(":")
        if int(hour) * 60 + int(minute) <= current:
            count += 1
    return count


class UploaderScheduler:
    """Serializes browser uploads with an asyncio lock and a single worker."""

    def __init__(self, settings: Settings, db: Database) -> None:
        self.settings = settings
        self.db = db
        self.scanner = QueueScanner(settings, db)
        self.archiver = DriveArchiver(settings, db)
        self.uploader = YouTubeShortsUploader(settings)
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
        self.consecutive_failures: dict[str, int] = {}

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
        if not self.db.mark_uploading(video_id):
            raise VideoBusy("This video is already being uploaded")
        self.blocked_channels.discard(video["channel_id"])
        self.consecutive_failures[video["channel_id"]] = 0
        self._enqueue(
            {
                "type": "upload",
                "video_id": video_id,
                "channel_id": video["channel_id"],
                "filename": video["filename"],
            }
        )
        logger.info("Manual upload queued for {}", video["filename"])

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
        video = self.db.get_video(video_id)
        if video is None or video["status"] != "uploading":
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
        self.worker_status = "uploading"
        self.worker_detail = f"{channel.id} · {video['filename']}"
        if channel.platform != "youtube_shorts":
            self._fail(video, channel.id, f"Unsupported platform {channel.platform}", session=False)
            return
        try:
            url = await self.uploader.upload(video, channel, profile)
        except SessionExpiredError as exc:
            self._fail(video, channel.id, str(exc), session=True)
            return
        except UploadStepError as exc:
            self._fail(video, channel.id, str(exc), session=False)
            return
        except Exception as exc:
            logger.exception("Upload failed for {}", video["filename"])
            self._fail(video, channel.id, str(exc), session=False)
            return

        uploaded_at = self.settings.now().isoformat(timespec="seconds")
        if not self.db.mark_uploaded(video_id, url or None, uploaded_at):
            logger.error("Upload finished but the row was not marked uploaded: {}", video_id)
            return
        self.consecutive_failures[channel.id] = 0
        self.blocked_channels.discard(channel.id)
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

    def _fail(self, video: dict, channel_id: str, message: str, *, session: bool) -> None:
        self.db.mark_failed(video["id"], message)
        count = self.consecutive_failures.get(channel_id, 0) + 1
        self.consecutive_failures[channel_id] = count
        if session or count >= 3:
            self.blocked_channels.add(channel_id)
            logger.error(
                "Paused scheduled uploads for {} after {} failure(s). {}",
                channel_id,
                count,
                message,
            )
        else:
            logger.error("Upload failed for {} on {}: {}", video["filename"], channel_id, message)
        self.last_error = message

    def _enqueue_due_if_idle(self) -> None:
        if self.active_jobs > 0 or self.upload_lock.locked():
            return
        found = self._find_due()
        if found is None:
            return
        video, channel = found
        if not self.db.mark_uploading(video["id"]):
            return
        self._enqueue(
            {
                "type": "upload",
                "video_id": video["id"],
                "channel_id": channel.id,
                "filename": video["filename"],
            }
        )
        logger.info("Scheduled upload for {} ({})", video["filename"], channel.id)

    def _find_due(self) -> tuple[dict, object] | None:
        now = self.settings.now()
        start, end = day_bounds(now)
        for channel in self.settings.load_channels():
            if not channel.enabled or channel.platform != "youtube_shorts":
                continue
            if channel.id in self.blocked_channels:
                logger.debug("Skipping {}: scheduled uploads are paused", channel.id)
                continue
            passed = slots_passed(channel.upload_times, now)
            if passed <= 0:
                continue
            done = self.db.count_uploaded_between(start, end, channel.id)
            if done >= channel.max_daily_uploads or done >= passed:
                continue
            video = self.db.oldest_queued(channel.id)
            if video is not None:
                return video, channel
        return None

    def _enqueue(self, job: dict) -> None:
        self.active_jobs += 1
        if job["type"] == "upload":
            self.worker_status = "uploading"
        elif self.worker_status == "idle":
            self.worker_status = "archiving"
        detail = f"{job.get('channel_id', '')} · {job.get('filename', '')}".strip(" ·")
        if detail:
            self.worker_detail = detail
        self._jobs.put_nowait(job)
