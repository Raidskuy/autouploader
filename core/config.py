"""Load environment settings and channel schedules."""

from __future__ import annotations

import json
import os
import re
import sys
from dataclasses import asdict, dataclass, field, fields
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
from loguru import logger

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CHANNEL_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
TIME_RE = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")
WEEKDAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
CHANNEL_LABELS = {
    "ichikiwier_id": "Gaming ID",
    "ichikiwier_global": "Gaming Global",
    "ichikiwier_tech": "Teknologi",
    "ichikiwier_tech_global": "Teknologi Global",
    "ichikiwier_sport": "Olahraga",
    "ichikiwier_sports_en": "Olahraga Global",
    "ichikiwier_viral": "Viral",
    "ichikiwier_universe": "Viral Global",
    "ichikiwier_bijaksana": "Podcast",
    "ichikiwier_mind": "Podcast Global",
}


def channel_label(channel_id: str, fallback: str = "") -> str:
    return CHANNEL_LABELS.get(channel_id) or fallback or channel_id
PRIVACY_VALUES = {"public", "unlisted", "private"}

_logging_ready = False


def is_inside(path: Path, parent: Path) -> bool:
    """True when `path` resolves inside `parent`."""
    try:
        path.resolve().relative_to(parent.resolve())
    except (OSError, ValueError):
        return False
    return True


def atomic_write_text(path: Path, text: str) -> None:
    """Write text atomically so a crash cannot leave a half-written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding="utf-8", newline="\n")
    os.replace(tmp, path)


def _env_str(name: str, default: str) -> str:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip()


def _env_int(name: str, default: int, *, minimum: int | None = None) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        value = default
    else:
        value = int(raw.strip())
    if minimum is not None:
        value = max(minimum, value)
    return value


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return float(raw.strip())


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass
class ChannelConfig:
    id: str
    name: str
    platform: str = "youtube_shorts"
    enabled: bool = True
    upload_times: list[str] = field(default_factory=list)
    upload_schedule: dict[str, list[str]] = field(default_factory=dict)
    max_daily_uploads: int = 3
    default_privacy: str = "public"
    default_tags: list[str] = field(default_factory=list)
    gdrive_folder: str = ""
    language: str = ""

    def times_on(self, moment: datetime) -> list[str]:
        """Upload clock times for the weekday of `moment`. The same weekday repeats every week."""
        schedule = self.upload_schedule or {}
        if not schedule:
            return list(self.upload_times)
        day = WEEKDAYS[moment.weekday()]
        return list(schedule.get(day) or self.upload_times)

    def normalized(self) -> ChannelConfig:
        schedule = _clean_schedule(self.id, self.upload_schedule)
        times = _clean_times(self.id, schedule.get("mon", self.upload_times))
        privacy = (self.default_privacy or "public").strip().lower()
        if privacy not in PRIVACY_VALUES:
            raise ValueError(f"Invalid privacy for {self.id}: {self.default_privacy}")
        if not CHANNEL_ID_RE.fullmatch(self.id):
            raise ValueError(f"Invalid channel id: {self.id}")
        folder = f"Shorts_Archive/{self.id}"
        tags: list[str] = []
        for tag in self.default_tags or []:
            item = str(tag).strip()
            if item and item not in tags:
                tags.append(item[:100])
        name = self.name.strip()
        if not name:
            raise ValueError(f"Channel {self.id} needs a name")
        platform = self.platform.strip()
        if not re.fullmatch(r"[a-z0-9_]{1,40}", platform):
            raise ValueError(f"Invalid platform for {self.id}: {self.platform}")
        language = (self.language or "").strip().lower()
        if language not in {"", "en", "id"}:
            raise ValueError(f"Invalid language for {self.id}: {self.language}")
        return ChannelConfig(
            id=self.id,
            name=name[:80],
            platform=platform,
            enabled=bool(self.enabled),
            upload_times=times,
            upload_schedule=schedule,
            max_daily_uploads=max(0, min(int(self.max_daily_uploads), 100)),
            default_privacy=privacy,
            default_tags=tags[:30],
            gdrive_folder=folder,
            language=language,
        )


def _clean_times(channel_id: str, times: list[str] | None) -> list[str]:
    cleaned: list[str] = []
    for item in times or []:
        text = str(item).strip()
        if not TIME_RE.fullmatch(text):
            raise ValueError(f"Invalid upload time for {channel_id}: {item}")
        if text not in cleaned:
            cleaned.append(text)
    cleaned.sort()
    return cleaned


def _clean_schedule(channel_id: str, schedule: dict[str, list[str]] | None) -> dict[str, list[str]]:
    if not schedule:
        return {}
    if not isinstance(schedule, dict):
        raise ValueError(f"Channel {channel_id} upload_schedule must be an object")
    unknown = [key for key in schedule if key not in WEEKDAYS]
    if unknown:
        raise ValueError(f"Channel {channel_id} has unknown schedule days: {', '.join(unknown)}")
    missing = [day for day in WEEKDAYS if day not in schedule]
    if missing:
        raise ValueError(f"Channel {channel_id} schedule is missing: {', '.join(missing)}")
    return {day: _clean_times(channel_id, schedule.get(day)) for day in WEEKDAYS}


def _clean_gdrive_folder(value: str) -> str:
    text = (value or "").strip().strip("/")
    if not text:
        return ""
    if ":" in text or "\\" in text:
        raise ValueError(f"Invalid Google Drive folder: {value}")
    parts = [part for part in text.split("/") if part]
    if any(part in {".", ".."} for part in parts):
        raise ValueError(f"Invalid Google Drive folder: {value}")
    return "/".join(parts)


def default_channel(channel_id: str) -> ChannelConfig:
    return ChannelConfig(
        id=channel_id,
        name=channel_id,
        platform="youtube_shorts",
        enabled=False,
        upload_times=[],
        max_daily_uploads=0,
        default_privacy="public",
        default_tags=["shorts"],
        gdrive_folder=f"Shorts_Archive/{channel_id}",
    )


@dataclass
class Settings:
    project_root: Path
    host: str
    port: int
    headless: bool
    chromium_path: str
    queue_dir: Path
    profiles_dir: Path
    data_dir: Path
    log_dir: Path
    database_path: Path
    channels_path: Path
    allowed_ips_path: Path
    rclone_remote: str
    rclone_config: str
    timezone: str
    stock_cap_gb: float
    min_free_gb: float
    scan_interval_seconds: int
    scan_stable_passes: int
    archive_sweep_minutes: int
    upload_timeout_seconds: int
    archive_timeout_seconds: int
    log_level: str
    _channels_cache: list[ChannelConfig] | None = field(default=None, repr=False)

    @classmethod
    def load(cls) -> Settings:
        load_dotenv(PROJECT_ROOT / ".env")
        root = PROJECT_ROOT

        def resolve(value: str) -> Path:
            path = Path(value)
            if not path.is_absolute():
                path = root / path
            return path

        remote = _env_str("RCLONE_REMOTE", "gdrive").strip().rstrip(":")
        if not re.fullmatch(r"[A-Za-z0-9_-]+", remote):
            raise ValueError(f"Invalid RCLONE_REMOTE: {remote}")
        timezone_name = _env_str("TIMEZONE", "Asia/Jakarta")
        ZoneInfo(timezone_name)
        return cls(
            project_root=root,
            host=_env_str("HOST", "0.0.0.0"),
            port=_env_int("PORT", 8000, minimum=1),
            headless=_env_bool("HEADLESS", True),
            chromium_path=_env_str("CHROMIUM_PATH", ""),
            queue_dir=resolve(_env_str("QUEUE_DIR", "queue")),
            profiles_dir=resolve(_env_str("PROFILES_DIR", "profiles")),
            data_dir=resolve(_env_str("DATA_DIR", "data")),
            log_dir=resolve(_env_str("LOG_DIR", "logs")),
            database_path=resolve(_env_str("DATABASE_PATH", "data/uploader.db")),
            channels_path=resolve(_env_str("CHANNELS_PATH", "config/channels.json")),
            allowed_ips_path=resolve(_env_str("ALLOWED_IPS_PATH", "config/allowed_ips.json")),
            rclone_remote=remote,
            rclone_config=_env_str("RCLONE_CONFIG", ""),
            timezone=timezone_name,
            stock_cap_gb=_env_float("STOCK_CAP_GB", 18.0),
            min_free_gb=_env_float("MIN_FREE_GB", 4.0),
            scan_interval_seconds=_env_int("SCAN_INTERVAL_SECONDS", 60, minimum=5),
            scan_stable_passes=_env_int("SCAN_STABLE_PASSES", 2, minimum=1),
            archive_sweep_minutes=_env_int("ARCHIVE_SWEEP_MINUTES", 10, minimum=1),
            upload_timeout_seconds=_env_int("UPLOAD_TIMEOUT_SECONDS", 1800, minimum=60),
            archive_timeout_seconds=_env_int("ARCHIVE_TIMEOUT_SECONDS", 3600, minimum=60),
            log_level=_env_str("LOG_LEVEL", "INFO").upper(),
        )

    def now(self) -> datetime:
        return datetime.now(ZoneInfo(self.timezone))

    def ensure_dirs(self) -> None:
        for path in (self.queue_dir, self.profiles_dir, self.data_dir, self.log_dir):
            path.mkdir(parents=True, exist_ok=True)
        self.database_path.parent.mkdir(parents=True, exist_ok=True)

    def chromium_executable(self) -> str | None:
        raw = self.chromium_path.strip()
        if not raw:
            return None
        # A Pi .env often contains /usr/bin/chromium. On Windows that path does not
        # exist, so Playwright should use the Chromium installed in this .venv.
        if os.name == "nt" and (raw.startswith("/") or not Path(raw).exists()):
            logger.warning(
                "Ignoring CHROMIUM_PATH={} on Windows. Using the Playwright Chromium binary.",
                raw,
            )
            return None
        if Path(raw).exists():
            return raw
        if sys.platform != "linux":
            logger.warning("Ignoring CHROMIUM_PATH={} because it is not on this machine.", raw)
            return None
        raise FileNotFoundError(f"CHROMIUM_PATH does not exist: {raw}")

    def load_channels(self) -> list[ChannelConfig]:
        try:
            channels = self._read_channels()
        except Exception:
            logger.exception("channels.json is invalid; keeping the previous schedule")
            if self._channels_cache is not None:
                return list(self._channels_cache)
            raise
        self._channels_cache = channels
        return list(channels)

    def channel_by_id(self, channel_id: str) -> ChannelConfig | None:
        """Return a channel only when its id is listed in channels.json."""
        for channel in self.load_channels():
            if channel.id == channel_id:
                return channel
        return None

    def save_channels(self, channels: list[ChannelConfig]) -> list[ChannelConfig]:
        normalized: list[ChannelConfig] = []
        seen: set[str] = set()
        for channel in channels:
            item = channel.normalized()
            if item.id in seen:
                raise ValueError(f"Duplicate channel id: {item.id}")
            seen.add(item.id)
            normalized.append(item)
        payload = {"channels": [asdict(channel) for channel in normalized]}
        text = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
        atomic_write_text(self.channels_path, text)
        self._channels_cache = list(normalized)
        logger.info("Saved {} channel(s) to {}", len(normalized), self.channels_path)
        return list(normalized)

    def _read_channels(self) -> list[ChannelConfig]:
        if not self.channels_path.exists():
            return []
        raw = json.loads(self.channels_path.read_text(encoding="utf-8"))
        entries = raw.get("channels", [])
        if not isinstance(entries, list):
            raise ValueError("channels.json must contain a channels list")
        allowed = {item.name for item in fields(ChannelConfig)}
        channels = []
        for entry in entries:
            if not isinstance(entry, dict):
                raise ValueError("each channel must be an object")
            payload = {key: value for key, value in entry.items() if key in allowed}
            if "max_daily_uploads" not in payload and "daily_limit" in entry:
                payload["max_daily_uploads"] = entry["daily_limit"]
            channels.append(ChannelConfig(**payload).normalized())
        ids = [channel.id for channel in channels]
        if len(ids) != len(set(ids)):
            raise ValueError("channels.json contains duplicate channel ids")
        return channels


def setup_logging(settings: Settings) -> None:
    global _logging_ready
    if _logging_ready:
        return
    settings.log_dir.mkdir(parents=True, exist_ok=True)
    logger.remove()
    logger.add(sys.stderr, level=settings.log_level)
    logger.add(
        settings.log_dir / "uploader.log",
        rotation="10 MB",
        retention=5,
        encoding="utf-8",
        level=settings.log_level,
    )
    _logging_ready = True


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings.load()
