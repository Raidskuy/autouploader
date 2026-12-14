"""Upload a Short through the YouTube Data API when a channel has an OAuth token."""

from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from loguru import logger

from core.config import ChannelConfig, Settings, get_settings, is_inside
from uploaders.base import BaseUploader, DailyLimitReachedError, SessionExpiredError, UploadStepError
from uploaders.youtube_shorts import _parse_publish_at, prepare_upload_metadata

YOUTUBE_SCOPES = (
    "https://www.googleapis.com/auth/youtube.upload",
    "https://www.googleapis.com/auth/youtube.readonly",
)
_LIMIT_REASONS = ("quotaExceeded", "uploadLimitExceeded", "rateLimitExceeded")
_CHUNK_BYTES = 4 * 1024 * 1024


class YouTubeDataApiUploader(BaseUploader):
    platform = "youtube_shorts"

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()

    async def upload(self, video: dict, channel: ChannelConfig, profile_dir: Path) -> str:
        path = Path(video["filepath"])
        self._check_video(path, channel, profile_dir)
        metadata = await prepare_upload_metadata(path, video, channel)
        credentials = await asyncio.to_thread(self._load_credentials, profile_dir, channel.id)
        body = _video_body(metadata, _parse_publish_at(video.get("publish_at")), self.settings.timezone)
        logger.info("Uploading {} with the YouTube Data API", path.name)
        try:
            video_id = await asyncio.to_thread(_insert_video, credentials, body, path)
        except DailyLimitReachedError:
            raise
        except SessionExpiredError:
            raise
        except UploadStepError:
            raise
        if not video_id:
            raise UploadStepError("api-upload", "YouTube did not return a video id")
        url = f"https://youtube.com/shorts/{video_id}"
        logger.info("YouTube URL for {}: {}", path.name, url)
        return url

    def _check_video(self, path: Path, channel: ChannelConfig, profile_dir: Path) -> None:
        if not path.is_file():
            raise UploadStepError("prepare", f"Video file does not exist: {path}")
        channel_queue = self.settings.queue_dir / channel.id
        if path.parent.name != channel.id or not is_inside(path, channel_queue):
            raise UploadStepError(
                "prepare",
                f"Refusing to upload a file that is not inside queue/{channel.id}",
            )
        expected = self.settings.profiles_dir / channel.id
        if profile_dir.resolve() != expected.resolve():
            raise UploadStepError(
                "prepare",
                f"Refusing to use a browser profile other than profiles/{channel.id}",
            )

    def _load_credentials(self, profile_dir: Path, channel_id: str):
        token_path = profile_dir / "youtube_token.json"
        if not token_path.is_file():
            raise _missing_token(channel_id)
        try:
            from google.auth.exceptions import RefreshError
            from google.auth.transport.requests import Request
            from google.oauth2.credentials import Credentials
        except ImportError as exc:
            raise UploadStepError(
                "api-upload",
                "google-api-python-client is not installed. Run: pip install -r requirements.txt",
            ) from exc
        try:
            credentials = Credentials.from_authorized_user_file(str(token_path), list(YOUTUBE_SCOPES))
        except (ValueError, OSError) as exc:
            raise _missing_token(channel_id) from exc
        _apply_client_secret(credentials, _client_secret_path(profile_dir, self.settings))
        if credentials.valid:
            return credentials
        if not credentials.refresh_token:
            raise _missing_token(channel_id)
        try:
            credentials.refresh(Request())
        except RefreshError as exc:
            raise _missing_token(channel_id) from exc
        save_youtube_token(token_path, credentials)
        return credentials


def client_secret_path(profile_dir: Path, settings: Settings) -> Path | None:
    return _client_secret_path(profile_dir, settings)


def save_youtube_token(path: Path, credentials) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(credentials.to_json(), encoding="utf-8")
    os.replace(temporary, path)


def _missing_token(channel_id: str) -> SessionExpiredError:
    return SessionExpiredError(
        f"YouTube API token is missing or revoked for channel {channel_id}. "
        f"On Windows run `python scripts/auth_youtube_api.py --channel {channel_id}`, "
        f"then copy profiles/{channel_id}/youtube_token.json to the Pi."
    )


def _client_secret_path(profile_dir: Path, settings: Settings) -> Path | None:
    candidates = (
        profile_dir / "client_secret.json",
        settings.project_root / "config" / "client_secret.json",
    )
    for path in candidates:
        if path.is_file():
            return path
    return None


def _apply_client_secret(credentials, secret_path: Path | None) -> None:
    if secret_path is None or getattr(credentials, "client_id", None):
        return
    try:
        payload = json.loads(secret_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return
    installed = payload.get("installed") or payload.get("web") or {}
    client_id = str(installed.get("client_id") or "")
    client_secret = str(installed.get("client_secret") or "")
    if client_id and client_secret:
        credentials._client_id = client_id
        credentials._client_secret = client_secret


def _video_body(metadata: dict, publish_at: datetime | None, timezone_name: str) -> dict:
    privacy = metadata.get("privacy") or "public"
    if privacy not in {"public", "unlisted", "private"}:
        privacy = "public"
    status = {
        "privacyStatus": privacy,
        "selfDeclaredMadeForKids": bool(metadata.get("made_for_kids")),
    }
    scheduled = _scheduled_time(publish_at, timezone_name)
    if scheduled is not None:
        status["privacyStatus"] = "private"
        status["publishAt"] = scheduled.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {
        "snippet": {
            "title": str(metadata.get("title") or "Untitled Short")[:100],
            "description": str(metadata.get("description") or "")[:5000],
            "tags": list(metadata.get("tags") or []),
            "categoryId": "22",
        },
        "status": status,
    }


def _scheduled_time(publish_at: datetime | None, timezone_name: str) -> datetime | None:
    if publish_at is None:
        return None
    if publish_at.tzinfo is None:
        publish_at = publish_at.replace(tzinfo=ZoneInfo(timezone_name))
    now = datetime.now(publish_at.tzinfo)
    if publish_at >= now + timedelta(minutes=5):
        return publish_at
    return None


def _insert_video(credentials, body: dict, path: Path) -> str:
    try:
        from googleapiclient.discovery import build
        from googleapiclient.errors import HttpError
        from googleapiclient.http import MediaFileUpload
    except ImportError as exc:
        raise UploadStepError(
            "api-upload",
            "google-api-python-client is not installed. Run: pip install -r requirements.txt",
        ) from exc
    youtube = build("youtube", "v3", credentials=credentials, cache_discovery=False)
    media = MediaFileUpload(str(path), mimetype="video/mp4", chunksize=_CHUNK_BYTES, resumable=True)
    request = youtube.videos().insert(part="snippet,status", body=body, media_body=media)
    response = None
    try:
        while response is None:
            _status, response = request.next_chunk()
    except HttpError as exc:
        _raise_http_error(exc)
    if not isinstance(response, dict):
        return ""
    return str(response.get("id") or "")


def _raise_http_error(exc) -> None:
    status = int(getattr(exc, "status_code", 0) or getattr(exc.resp, "status", 0) or 0)
    detail = _http_error_text(exc)
    if status in {403, 429} and any(reason in detail for reason in _LIMIT_REASONS):
        raise DailyLimitReachedError("Daily upload limit reached") from exc
    readable = " ".join(detail.split()) or f"HTTP {status}"
    raise UploadStepError("api-upload", readable[:500]) from exc


def _http_error_text(exc) -> str:
    raw = getattr(exc, "content", b"") or b""
    if isinstance(raw, bytes):
        text = raw.decode("utf-8", errors="replace")
    else:
        text = str(raw)
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        return text or str(exc)
    error = payload.get("error") if isinstance(payload, dict) else None
    if not isinstance(error, dict):
        return text
    parts = [str(error.get("message") or "")]
    for item in error.get("errors") or []:
        if isinstance(item, dict):
            parts.append(str(item.get("reason") or ""))
            parts.append(str(item.get("message") or ""))
    return " ".join(part for part in parts if part)
