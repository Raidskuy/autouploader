"""Dashboard API and the single-page UI."""

from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import subprocess
import threading
import uuid
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from jinja2 import Environment, FileSystemLoader, select_autoescape
from loguru import logger
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from python_multipart.multipart import MultipartParser, parse_options_header

from core.automation import automation_enabled, set_automation_enabled
from core.config import (
    CHANNEL_ID_RE,
    TIME_RE,
    WEEKDAYS,
    ChannelConfig,
    Settings,
    channel_label,
    get_settings,
    is_inside,
    setup_logging,
)
from core.database import STATUSES, Database, VideoBusy, VideoNotFound, parse_tags
from core.queue_scanner import IngestRejected
from core.scheduler import UploaderScheduler, day_bounds
from core.security import IpAllowList, IpWhitelistMiddleware, parse_ip

TEMPLATES = Path(__file__).resolve().parent / "templates"
_THUMB_LOCK = threading.Lock()
_THUMB_TASKS: set[asyncio.Task] = set()
_templates = Environment(
    loader=FileSystemLoader(TEMPLATES),
    autoescape=select_autoescape(["html"]),
)
_YOUTUBE_HOSTS = {"youtu.be", "www.youtube.com", "youtube.com", "m.youtube.com"}
_QUEUE_STATUSES = ("queued", "uploading", "failed", "blocked")
_ARCHIVE_STATUSES = ("archived", "uploaded_pending_archive")


class AutomationIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool


class ChannelIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    name: str = Field(min_length=1, max_length=80)
    platform: str = "youtube_shorts"
    enabled: bool = True
    upload_times: list[str] = Field(default_factory=list)
    upload_schedule: dict[str, list[str]] | None = None
    max_daily_uploads: int = Field(default=3, ge=0, le=100)
    default_privacy: str = "public"
    default_tags: list[str] = Field(default_factory=list)
    gdrive_folder: str = ""

    @field_validator("id")
    @classmethod
    def valid_id(cls, value: str) -> str:
        if not CHANNEL_ID_RE.fullmatch(value):
            raise ValueError("use letters, numbers, underscore, or hyphen")
        return value

    @field_validator("platform")
    @classmethod
    def valid_platform(cls, value: str) -> str:
        if value != "youtube_shorts":
            raise ValueError("only youtube_shorts is available")
        return value

    @field_validator("upload_times")
    @classmethod
    def valid_times(cls, value: list[str]) -> list[str]:
        cleaned: list[str] = []
        for item in value:
            text = item.strip()
            if not TIME_RE.fullmatch(text):
                raise ValueError(f"invalid time {item}")
            if text not in cleaned:
                cleaned.append(text)
        cleaned.sort()
        return cleaned

    @field_validator("upload_schedule")
    @classmethod
    def valid_schedule(cls, value: dict[str, list[str]] | None) -> dict[str, list[str]] | None:
        if value is None:
            return None
        if not value:
            return {}
        unknown = [key for key in value if key not in WEEKDAYS]
        if unknown:
            raise ValueError("schedule days must be mon, tue, wed, thu, fri, sat, or sun")
        missing = [day for day in WEEKDAYS if day not in value]
        if missing:
            raise ValueError("weekly schedule must include every day")
        cleaned: dict[str, list[str]] = {}
        for day in WEEKDAYS:
            times: list[str] = []
            for item in value.get(day) or []:
                text = str(item).strip()
                if not TIME_RE.fullmatch(text):
                    raise ValueError(f"invalid time {item}")
                if text not in times:
                    times.append(text)
            times.sort()
            cleaned[day] = times
        return cleaned

    @field_validator("default_privacy")
    @classmethod
    def valid_privacy(cls, value: str) -> str:
        text = value.strip().lower()
        if text not in {"public", "unlisted", "private"}:
            raise ValueError("privacy must be public, unlisted, or private")
        return text

    @field_validator("default_tags")
    @classmethod
    def valid_tags(cls, value: list[str]) -> list[str]:
        cleaned: list[str] = []
        for tag in value:
            item = str(tag).strip()
            if item and item not in cleaned:
                cleaned.append(item[:100])
        return cleaned[:30]


class ChannelsPayload(BaseModel):
    channels: list[ChannelIn]

    @model_validator(mode="after")
    def unique_ids(self) -> "ChannelsPayload":
        ids = [channel.id for channel in self.channels]
        if len(ids) != len(set(ids)):
            raise ValueError("channel ids must be unique")
        return self


class AllowListPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    allowed_ips: dict[str, str]


def _allowlist_payload(request: Request) -> dict:
    allowlist: IpAllowList = request.app.state.allowlist
    you_ip = getattr(request.state, "client_ip", "")
    you_label = getattr(request.state, "client_label", "")
    rows = []
    for entry in allowlist.entries():
        protected = entry.active and entry.ip in {you_ip, "127.0.0.1"}
        rows.append({
            "ip": entry.ip,
            "label": entry.label,
            "active": entry.active,
            "protected": protected,
        })
    return {
        "you": {"ip": you_ip, "label": you_label},
        "entries": rows,
    }


_FIELD_LIMIT = 20_000


class _IngestForm:
    """Collects small text fields and writes the video part straight to disk."""

    def __init__(self, partial: Path, budget: int) -> None:
        self.partial = partial
        self.budget = budget
        self.fields: dict[str, str] = {}
        self.filename = "video.mp4"
        self.written = 0
        self._header_name = bytearray()
        self._header_value = bytearray()
        self._headers: dict[str, str] = {}
        self._field_name = ""
        self._is_file = False
        self._field_buf = bytearray()
        self._handle = None

    def on_part_begin(self) -> None:
        self._headers.clear()
        self._header_name.clear()
        self._header_value.clear()
        self._field_name = ""
        self._is_file = False
        self._field_buf = bytearray()

    def on_header_field(self, data: bytes, start: int, end: int) -> None:
        self._header_name.extend(data[start:end])

    def on_header_value(self, data: bytes, start: int, end: int) -> None:
        self._header_value.extend(data[start:end])

    def on_header_end(self) -> None:
        name = bytes(self._header_name).decode("utf-8", "replace").lower()
        value = bytes(self._header_value).decode("utf-8", "replace")
        self._headers[name] = value
        self._header_name.clear()
        self._header_value.clear()

    def on_headers_finished(self) -> None:
        disposition = self._headers.get("content-disposition", "")
        self._field_name = _disposition_param(disposition, "name")
        filename = _disposition_param(disposition, "filename")
        self._is_file = self._field_name == "video_file"
        if self._is_file and filename:
            self.filename = filename

    def on_part_data(self, data: bytes, start: int, end: int) -> None:
        chunk = data[start:end]
        if not chunk:
            return
        if self._is_file:
            if self._handle is None:
                self._handle = self.partial.open("wb")
            self.written += len(chunk)
            if self.written > self.budget:
                raise IngestRejected(507, "Insufficient storage")
            self._handle.write(chunk)
            return
        if len(self._field_buf) + len(chunk) > _FIELD_LIMIT:
            raise IngestRejected(400, "form field is too large")
        self._field_buf.extend(chunk)

    def on_part_end(self) -> None:
        if self._handle is not None:
            self._handle.close()
            self._handle = None
        elif self._field_name:
            self.fields[self._field_name] = bytes(self._field_buf).decode("utf-8", "replace")
        self._field_buf = bytearray()

    def close(self) -> None:
        if self._handle is not None:
            self._handle.close()
            self._handle = None
        elif self._field_name and self._field_name not in self.fields:
            self.fields[self._field_name] = bytes(self._field_buf).decode("utf-8", "replace")
            self._field_name = ""


def _disposition_param(header: str, key: str) -> str:
    quoted = re.search(rf'(?:^|;)\s*{re.escape(key)}\s*=\s*"([^"]*)"', header, re.IGNORECASE)
    if quoted:
        return quoted.group(1)
    bare = re.search(rf'(?:^|;)\s*{re.escape(key)}\s*=\s*([^;]+)', header, re.IGNORECASE)
    return bare.group(1).strip() if bare else ""


async def _read_ingest_form(request: Request, partial: Path, budget: int) -> _IngestForm:
    content_type, options = parse_options_header(request.headers.get("content-type"))
    if content_type != b"multipart/form-data":
        raise IngestRejected(400, "expected multipart/form-data")
    boundary = options.get(b"boundary")
    if not boundary:
        raise IngestRejected(400, "missing multipart boundary")
    form = _IngestForm(partial, budget)
    parser = MultipartParser(
        boundary,
        {
            "on_part_begin": form.on_part_begin,
            "on_header_field": form.on_header_field,
            "on_header_value": form.on_header_value,
            "on_header_end": form.on_header_end,
            "on_headers_finished": form.on_headers_finished,
            "on_part_data": form.on_part_data,
            "on_part_end": form.on_part_end,
        },
    )
    try:
        async for chunk in request.stream():
            if chunk:
                parser.write(chunk)
        parser.finalize()
    finally:
        form.close()
    if form.written <= 0:
        raise IngestRejected(400, "empty video file")
    return form


def create_app() -> FastAPI:
    settings = get_settings()
    setup_logging(settings)
    if os.name == "posix":
        os.environ.setdefault("TMPDIR", "/tmp")
    settings.ensure_dirs()
    db = Database(settings.database_path)
    db.init()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        scheduler = UploaderScheduler(settings, db)
        app.state.settings = settings
        app.state.db = db
        app.state.scheduler = scheduler
        await scheduler.start()
        logger.info("pi-auto-uploader dashboard on http://{}:{}", settings.host, settings.port)
        yield
        await scheduler.shutdown()
        db.close()

    app = FastAPI(title="pi-auto-uploader", lifespan=lifespan)
    allowlist = IpAllowList(settings.allowed_ips_path)
    app.state.allowlist = allowlist

    @app.middleware("http")
    async def no_store_api(request: Request, call_next):
        response = await call_next(request)
        if request.url.path.startswith("/api/"):
            response.headers["Cache-Control"] = "no-store"
        return response

    app.add_middleware(IpWhitelistMiddleware, allowlist=allowlist)

    @app.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        return HTMLResponse(_templates.get_template("index.html").render())

    @app.get("/api/health")
    async def health() -> dict:
        return {"ok": True, "service": "pi-auto-uploader"}

    @app.get("/api/summary")
    async def summary(request: Request) -> dict:
        return _summary(request)

    @app.post("/api/automation")
    async def update_automation(body: AutomationIn, request: Request) -> dict:
        enabled = set_automation_enabled(request.app.state.settings, body.enabled)
        logger.info("Scheduled uploads {}", "on" if enabled else "off")
        if enabled:
            await request.app.state.scheduler.tick()
        return {"enabled": enabled}

    @app.get("/api/videos")
    async def videos(
        request: Request,
        view: str = "queue",
        channel_id: str = "",
        q: str = "",
        status: str = "",
    ) -> dict:
        chosen = status.strip()
        if chosen:
            if chosen not in STATUSES:
                raise HTTPException(400, "invalid status")
            statuses = (chosen,)
            newest = chosen == "failed"
        else:
            if view not in {"queue", "archive"}:
                raise HTTPException(400, "view must be queue or archive")
            statuses = _ARCHIVE_STATUSES if view == "archive" else _QUEUE_STATUSES
            newest = view == "archive"
        channel = channel_id.strip() or None
        if channel and not CHANNEL_ID_RE.fullmatch(channel):
            raise HTTPException(400, "invalid channel id")
        stock_view = view == "queue" and not chosen
        rows = request.app.state.db.list_videos(
            statuses,
            channel_id=channel,
            query=q.strip() or None,
            newest_first=newest,
            limit=None if stock_view or chosen in _QUEUE_STATUSES else 300,
        )
        zone = ZoneInfo(request.app.state.settings.timezone)
        today = datetime.now(zone).date()
        deferred = request.app.state.db.deferred_same_source_ids(today, zone)
        payload = []
        for row in rows:
            item = _serialize_video(row)
            item["deferred_same_source"] = int(row["id"]) in deferred
            payload.append(item)
        return {"videos": payload}

    @app.get("/api/videos/{video_id}/thumb")
    async def video_thumb(video_id: int, request: Request) -> FileResponse:
        video = request.app.state.db.get_video(video_id)
        if video is None:
            raise HTTPException(404, "Video not found")
        path = Path(video["filepath"])
        settings: Settings = request.app.state.settings
        if not path.is_file() or not is_inside(path, settings.queue_dir):
            raise HTTPException(404, "Preview is not available")
        thumb = _ensure_thumb(settings, video_id, path)
        if thumb is None:
            raise HTTPException(404, "Preview is not available")
        return FileResponse(thumb, media_type="image/jpeg")

    @app.post("/api/scan")
    async def scan(request: Request) -> dict:
        registered = await request.app.state.scheduler.scan_now()
        return {"ok": True, "registered": registered}

    @app.post("/api/queue/ingest")
    async def ingest_queue(request: Request) -> dict:
        scanner = request.app.state.scheduler.scanner
        try:
            budget = scanner.ingress_budget()
        except IngestRejected as exc:
            raise HTTPException(exc.status_code, exc.detail) from exc
        incoming = request.app.state.settings.queue_dir / ".incoming"
        incoming.mkdir(parents=True, exist_ok=True)
        partial = incoming / f"{uuid.uuid4().hex}.partial"
        try:
            parsed = await _read_ingest_form(request, partial, budget)
            tags_raw = parsed.fields.get("tags", "[]")
            try:
                parsed_tags = json.loads(tags_raw) if tags_raw.strip() else []
            except json.JSONDecodeError as exc:
                raise IngestRejected(400, "tags must be a JSON array of strings") from exc
            if not isinstance(parsed_tags, list) or any(not isinstance(item, str) for item in parsed_tags):
                raise IngestRejected(400, "tags must be a JSON array of strings")
            registered = scanner.ingest_path(
                channel_id=parsed.fields.get("channel_id", ""),
                source=partial,
                original_name=parsed.filename,
                title=parsed.fields.get("title", ""),
                description=parsed.fields.get("description", ""),
                tags=parsed_tags,
                privacy=parsed.fields.get("privacy", "public"),
                size=parsed.written,
                budget=budget,
                source_job_id=parsed.fields.get("source_job_id") or parsed.fields.get("job_id") or "",
                source_title=parsed.fields.get("source_title") or parsed.fields.get("parent_title") or "",
                source_url=parsed.fields.get("source_url") or parsed.fields.get("youtube_url") or "",
            )
            stored = Path(str(registered.pop("filepath", "")))
            if stored.is_file():
                _schedule_thumb(request.app.state.settings, int(registered["id"]), stored)
            return registered
        except IngestRejected as exc:
            raise HTTPException(exc.status_code, exc.detail) from exc
        finally:
            if partial.exists():
                partial.unlink()

    @app.post("/api/notices/{notice_id}/dismiss")
    async def dismiss_notice(notice_id: str, request: Request) -> dict:
        removed = request.app.state.scheduler.dismiss_notice(notice_id)
        return {"ok": True, "removed": removed}

    @app.post("/api/videos/{video_id}/upload")
    async def upload_now(video_id: int, request: Request) -> JSONResponse:
        _require_status(request.app.state.db, video_id, {"queued"})
        _enqueue_upload(request, video_id)
        return JSONResponse({"ok": True, "id": video_id}, status_code=202)

    @app.post("/api/videos/retry-all-failed")
    async def retry_all_failed(request: Request) -> dict:
        ids = request.app.state.db.list_ids_by_status("failed")
        messages: list[str] = []
        requeued = 0
        for video_id in ids:
            try:
                result = request.app.state.scheduler.retry_failed(video_id)
            except VideoNotFound:
                continue
            except VideoBusy as exc:
                messages.append(str(exc))
                continue
            requeued += 1
            messages.append(result["message"])
        return {"ok": True, "requeued": requeued, "messages": messages}

    @app.post("/api/videos/{video_id}/retry")
    async def retry(video_id: int, request: Request) -> JSONResponse:
        try:
            result = request.app.state.scheduler.retry_failed(video_id)
        except VideoNotFound as exc:
            raise HTTPException(404, "Video not found") from exc
        except VideoBusy as exc:
            raise HTTPException(409, str(exc)) from exc
        return JSONResponse(
            {"ok": True, "id": video_id, "status": "uploading", "message": result["message"]},
            status_code=202,
        )

    @app.post("/api/videos/{video_id}/archive")
    async def archive_now(video_id: int, request: Request) -> JSONResponse:
        try:
            request.app.state.scheduler.request_archive(video_id)
        except VideoNotFound as exc:
            raise HTTPException(404, "Video not found") from exc
        except VideoBusy as exc:
            raise HTTPException(409, str(exc)) from exc
        return JSONResponse({"ok": True, "id": video_id}, status_code=202)

    @app.delete("/api/videos/{video_id}")
    async def delete_video(video_id: int, request: Request) -> dict:
        try:
            row = request.app.state.db.delete_video(video_id)
        except VideoNotFound as exc:
            raise HTTPException(404, "Video not found") from exc
        except VideoBusy as exc:
            raise HTTPException(409, str(exc)) from exc
        _unlink_queue_files(request.app.state.settings, row["filepath"])
        return {"ok": True}

    @app.get("/api/channels")
    async def get_channels(request: Request) -> dict:
        return {"channels": _channel_payloads(request)}

    @app.post("/api/channels/{channel_id}/unpause")
    async def unpause_channel(channel_id: str, request: Request) -> dict:
        if not CHANNEL_ID_RE.fullmatch(channel_id):
            raise HTTPException(400, "Invalid channel id")
        request.app.state.scheduler.unpause_channel(channel_id)
        return {"ok": True, "channel_id": channel_id}

    @app.post("/api/channels")
    async def save_channels(payload: ChannelsPayload, request: Request) -> dict:
        settings: Settings = request.app.state.settings
        existing = {channel.id: channel for channel in settings.load_channels()}
        channels = []
        for item in payload.channels:
            data = item.model_dump()
            if data.get("upload_schedule") is None:
                previous = existing.get(item.id)
                data["upload_schedule"] = previous.upload_schedule if previous else {}
            channels.append(ChannelConfig(**data))
        try:
            saved = settings.save_channels(channels)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
        asyncio.create_task(request.app.state.scheduler.tick())
        return {"ok": True, "channels": [asdict(channel) for channel in saved]}

    @app.get("/api/allowed-ips")
    async def get_allowed_ips(request: Request) -> dict:
        return _allowlist_payload(request)

    @app.post("/api/allowed-ips")
    async def save_allowed_ips(payload: AllowListPayload, request: Request) -> dict:
        must_keep = {"127.0.0.1"}
        current = parse_ip(getattr(request.state, "client_ip", "")) or ""
        if current:
            must_keep.add(current)
        try:
            request.app.state.allowlist.replace(payload.allowed_ips, must_keep=must_keep)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
        return _allowlist_payload(request)

    return app


def _enqueue_upload(request: Request, video_id: int) -> None:
    try:
        request.app.state.scheduler.request_upload(video_id)
    except VideoNotFound as exc:
        raise HTTPException(404, "Video not found") from exc
    except VideoBusy as exc:
        raise HTTPException(409, str(exc)) from exc


def _require_status(db: Database, video_id: int, allowed: set[str]) -> dict:
    video = db.get_video(video_id)
    if video is None:
        raise HTTPException(404, "Video not found")
    if video["status"] not in allowed:
        raise HTTPException(409, f"Video is {video['status']}")
    if video["status"] not in STATUSES:
        raise HTTPException(409, "Video cannot be changed")
    return video


def _summary(request: Request) -> dict:
    settings: Settings = request.app.state.settings
    db: Database = request.app.state.db
    scheduler: UploaderScheduler = request.app.state.scheduler
    scheduler.refresh_blocked_profiles()
    status = scheduler.scanner.guard.status()
    start, end = day_bounds(settings.now())
    counts = db.counts_by_status()
    return {
        "storage": {
            "stock_gb": status.gb(status.stock_bytes),
            "stock_cap_gb": round(settings.stock_cap_gb, 1),
            "free_gb": status.gb(status.free_bytes),
            "total_gb": status.gb(status.total_bytes),
            "free_warning": not status.free_ok,
            "stock_warning": not status.stock_ok,
            "ingress_open": status.ingress_open,
            "queued_count": counts["queued"],
        },
        "uploaded_today": db.count_uploaded_between(start, end),
        "archived_count": counts["archived"],
        "archived_gb": round(db.archived_size_mb() / 1024, 2),
        "failed_count": counts["failed"],
        "pending_archive_count": counts["uploaded_pending_archive"],
        "automation_enabled": automation_enabled(settings),
        "worker_status": scheduler.worker_status,
        "worker_detail": scheduler.worker_detail or "",
        "active_video": scheduler.active_video,
        "last_error": scheduler.last_error or "",
        "blocked_channels": sorted(scheduler.blocked_channels),
        "limit_notices": scheduler.notice_payload(),
        "board": scheduler.schedule_board(),
        "notices": [
            {
                "id": row["id"],
                "channel_id": row["channel_id"],
                "label": channel_label(row["channel_id"]),
                "filename": row["filename"],
                "message": row.get("error_message") or "YouTube memblokir video ini.",
            }
            for row in db.list_videos(("blocked",), newest_first=True, limit=20)
        ],
        "channels": _channel_payloads(request),
        "timezone": settings.timezone,
    }


def _channel_payloads(request: Request) -> list[dict]:
    settings: Settings = request.app.state.settings
    db: Database = request.app.state.db
    start, end = day_bounds(settings.now())
    payloads = []
    for channel in settings.load_channels():
        item = asdict(channel)
        item["label"] = channel_label(channel.id, channel.name)
        item["uploaded_today"] = db.count_uploaded_between(start, end, channel.id)
        payloads.append(item)
    return payloads


def _serialize_video(row: dict) -> dict:
    return {
        "id": row["id"],
        "channel_id": row["channel_id"],
        "filename": row["filename"],
        "file_size_mb": row["file_size_mb"],
        "title": row["title"],
        "description": row.get("description") or "",
        "tags": parse_tags(row.get("tags_json")),
        "privacy": row.get("privacy") or "public",
        "status": row["status"],
        "platform_video_url": _safe_youtube_url(row.get("platform_video_url")),
        "gdrive_path": row.get("gdrive_path") or "",
        "retry_count": row.get("retry_count") or 0,
        "error_message": row.get("error_message") or "",
        "created_at": row.get("created_at"),
        "uploaded_at": row.get("uploaded_at"),
        "archived_at": row.get("archived_at"),
        "updated_at": row.get("updated_at") or "",
        "publish_at": row.get("publish_at") or "",
        "channel_label": channel_label(row["channel_id"]),
        "thumbnail_url": f"/api/videos/{row['id']}/thumb",
        "source_job_id": row.get("source_job_id") or "",
        "source_title": row.get("source_title") or "",
        "source_url": row.get("source_url") or "",
        "deferred_same_source": False,
    }


def _safe_youtube_url(url: str | None) -> str:
    if not url:
        return ""
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.netloc not in _YOUTUBE_HOSTS:
        return ""
    return url


def _schedule_thumb(settings: Settings, video_id: int, source: Path) -> None:
    """Extract a thumbnail after the ingest response has already been sent."""
    task = asyncio.create_task(
        asyncio.to_thread(_ensure_thumb, settings, video_id, source),
        name=f"thumb-{video_id}",
    )
    _THUMB_TASKS.add(task)
    task.add_done_callback(_THUMB_TASKS.discard)


def _ensure_thumb(settings: Settings, video_id: int, source: Path) -> Path | None:
    folder = settings.data_dir / "thumbs"
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"{video_id}.jpg"
    try:
        fresh = target.is_file() and target.stat().st_mtime >= source.stat().st_mtime
    except OSError:
        fresh = False
    if fresh:
        return target
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        return None
    with _THUMB_LOCK:
        try:
            if target.is_file() and target.stat().st_mtime >= source.stat().st_mtime:
                return target
        except OSError:
            pass
        try:
            subprocess.run(
                [
                    ffmpeg,
                    "-y",
                    "-threads",
                    "1",
                    "-ss",
                    "0.5",
                    "-i",
                    str(source),
                    "-frames:v",
                    "1",
                    "-vf",
                    "scale=480:-2",
                    str(target),
                ],
                capture_output=True,
                timeout=40,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            return None
    return target if target.is_file() else None


def _unlink_queue_files(settings: Settings, filepath: str) -> None:
    if not filepath or filepath.startswith("archived://"):
        return
    path = Path(filepath)
    if not is_inside(path, settings.queue_dir):
        logger.error("Refusing to delete a file outside the queue: {}", filepath)
        return
    for candidate in (path, path.with_suffix(".json")):
        try:
            if candidate.is_file():
                candidate.unlink()
        except OSError as exc:
            logger.error("Could not delete {}: {}", candidate, exc)
