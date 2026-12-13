"""Register queue/<channel_id>/*.mp4 files and their JSON sidecars."""

from __future__ import annotations

import json
import os
import re
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import aiofiles
from loguru import logger

from core.config import CHANNEL_ID_RE, ChannelConfig, Settings, atomic_write_text, is_inside
from core.database import Database, DuplicateVideo
from core.storage_guard import StorageGuard

PRIVACY_VALUES = {"public", "unlisted", "private"}


class IngestRejected(Exception):
    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


_LEADING_INDEX = (
    re.compile(r"^\d{1,3}\s*[-–—_.]+\s*"),
    re.compile(r"^\d{1,3}\s+[-–—]\s+"),
    re.compile(r"^\d{1,3}\.\s+"),
)
_SC_TAIL = re.compile(
    r"(?:_|\s)+SC(?:\s*[:：]\s*|_|\s+)@?([A-Za-z0-9.]{1,60})\s*$",
    re.IGNORECASE,
)
_SC_STOP = frozenset({
    "the", "and", "for", "you", "your", "this", "that", "with", "from", "full",
    "video", "works", "how", "what", "why", "when", "yang", "dan", "untuk",
    "ini", "itu", "dengan", "dari", "tidak",
})


def _clean_stem(raw: str) -> str:
    """Same rules as Klipku: drop a leading index and a trailing SC tag, keep spaces."""
    text = Path(str(raw or "")).name
    if text.lower().endswith(".mp4"):
        text = text[:-4]
    text = text.replace("：", ":").replace("＠", "@").replace("\u00a0", " ")
    previous = None
    while previous != text:
        previous = text
        for pattern in _LEADING_INDEX:
            text = pattern.sub("", text)
    match = _SC_TAIL.search(text)
    if match:
        handle = match.group(1).replace("_", "").replace(".", "").lower()
        if handle not in _SC_STOP:
            text = text[:match.start()]
    text = text.replace("_", " ")
    text = re.sub(r"[\x00-\x1f]", "", text)
    return re.sub(r"\s+", " ", text).strip()


def _safe_upload_name(raw: str) -> str:
    stem = re.sub(r'[<>:"/\\|?*]', "", _clean_stem(raw)).strip(" .") or "video"
    if len(stem) > 170:
        stem = stem[:170].rstrip(" .") or "video"
    return f"{stem}.mp4"


def _unique_mp4_name(dest_dir: Path, filename: str) -> str:
    candidate = dest_dir / filename
    stem = Path(filename).stem
    number = 2
    while candidate.exists():
        candidate = dest_dir / f"{stem}-{number}.mp4"
        number += 1
        if number > 1000:
            raise IngestRejected(409, "too many files with that name")
    return candidate.name


def title_from_filename(filename: str) -> str:
    stem = _clean_stem(filename).replace("-", " ")
    collapsed = " ".join(stem.split())
    return (collapsed or "Untitled Short")[:100]


EN_CHANNELS = frozenset({
    "ichikiwier_global",
    "ichikiwier_universe",
    "ichikiwier_mind",
    "ichikiwier_tech_global",
    "ichikiwier_sports_en",
})
ID_CHANNELS = frozenset({
    "ichikiwier_id",
    "ichikiwier_tech",
    "ichikiwier_sport",
    "ichikiwier_bijaksana",
    "ichikiwier_viral",
})
CHANNEL_HASHTAGS = {
    "ichikiwier_global": ["shorts", "gaming", "gameplay", "highlights"],
    "ichikiwier_universe": ["shorts", "viral", "story", "trending"],
    "ichikiwier_mind": ["shorts", "podcast", "mindset", "motivation"],
    "ichikiwier_tech_global": ["shorts", "tech", "technology", "gadgets"],
    "ichikiwier_sports_en": ["shorts", "sports", "highlights", "athlete"],
    "ichikiwier_id": ["shorts", "gaming", "gameplay", "seru"],
    "ichikiwier_tech": ["shorts", "teknologi", "gadget", "review"],
    "ichikiwier_sport": ["shorts", "olahraga", "highlight", "pertandingan"],
    "ichikiwier_bijaksana": ["shorts", "podcast", "motivasi", "wawasan"],
    "ichikiwier_viral": ["shorts", "viral", "fyp", "trending"],
}


def channel_language(channel) -> str:
    """English for Global channels, Ichikiwier Mind, and an explicit language of en."""
    if isinstance(channel, str):
        channel_id = channel.strip().lower()
        language = ""
    else:
        channel_id = str(getattr(channel, "id", "") or "").strip().lower()
        language = str(getattr(channel, "language", "") or "").strip().lower()
    if language == "en" or channel_id.endswith("_global") or channel_id == "ichikiwier_mind":
        return "en"
    if channel_id in EN_CHANNELS:
        return "en"
    return "id"


_ID_STOPWORDS = frozenset({
    "yang", "dengan", "untuk", "ini", "dan", "dari", "pada", "antara",
    "cara", "kenapa", "ternyata", "adalah", "tidak", "bisa",
})
_CTA = {
    "en": "Watch the full video on YouTube.",
    "id": "Tonton video lengkapnya di YouTube.",
}
_CTA_RE = re.compile(
    r"(?:Watch the full video on YouTube\.|Tonton video lengkapnya di YouTube\.|Lihat video lengkapnya di YouTube\.)",
    re.IGNORECASE,
)
_URL_RE = re.compile(r"https?://\S+|www\.\S+", re.IGNORECASE)
_HASHTAG_RE = re.compile(r"#\S+")
_WORD_RE = re.compile(r"[A-Za-zÀ-ÿ]+")


def _prose_words(description: str) -> list[str]:
    text = _URL_RE.sub(" ", description or "")
    text = _HASHTAG_RE.sub(" ", text)
    return [word.lower() for word in _WORD_RE.findall(text)]


def _indonesian_hits(description: str) -> int:
    return sum(1 for word in _prose_words(description) if word in _ID_STOPWORDS)


def _needs_rewrite(description: str, language: str) -> bool:
    words = _prose_words(description)
    hits = sum(1 for word in words if word in _ID_STOPWORDS)
    if language == "en":
        return hits >= 2
    return len(words) >= 4 and hits == 0


def _swap_cta(text: str, language: str) -> str:
    wanted = _CTA["en"] if language == "en" else _CTA["id"]
    if _CTA_RE.search(text):
        return _CTA_RE.sub(wanted, text)
    return text


def _ensure_cta(text: str, language: str) -> str:
    swapped = _swap_cta(text, language)
    if _CTA_RE.search(swapped):
        return swapped
    wanted = _CTA["en"] if language == "en" else _CTA["id"]
    lines = swapped.split("\n")
    hash_lines: list[str] = []
    while lines and lines[-1].strip() and all(part.startswith("#") for part in lines[-1].split()):
        hash_lines.insert(0, lines.pop())
        while lines and not lines[-1].strip():
            lines.pop()
    body = "\n".join(lines).strip()
    parts = [part for part in (body, wanted, "\n".join(hash_lines).strip()) if part]
    return "\n\n".join(parts)


def _strip_indonesian(text: str) -> str:
    kept: list[str] = []
    for block in re.split(r"\n+", text):
        block = block.strip()
        if not block:
            continue
        sentences = re.split(r"(?<=[.!?])\s+", block)
        clean = [
            sentence.strip()
            for sentence in sentences
            if sentence.strip() and _indonesian_hits(sentence) == 0
        ]
        if clean:
            kept.append(" ".join(clean))
    return "\n\n".join(kept).strip()


def _api_key(*names: str) -> str:
    for name in names:
        value = os.getenv(name, "").strip()
        if value and value.lower() not in {"key_groq", "changeme"}:
            return value
    return ""


def _post_json(url: str, payload: dict[str, Any], headers: dict[str, str]) -> dict[str, Any] | None:
    body = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(url, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            raw = response.read().decode("utf-8", errors="replace")
    except (OSError, urllib.error.URLError, TimeoutError):
        return None
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _clean_translation(text: str) -> str:
    cleaned = (text or "").strip().strip("`").strip()
    if cleaned.startswith('"') and cleaned.endswith('"'):
        cleaned = cleaned[1:-1].strip()
    return cleaned[:5000]


def _translate_description(text: str, language: str) -> str | None:
    target = "English" if language == "en" else "Bahasa Indonesia"
    prompt = (
        f"Translate this YouTube Shorts description into {target}. "
        "Keep hashtags, @mentions, and URLs unchanged. "
        "Return only the translated description.\n\n"
        f"{text[:4000]}"
    )
    groq_key = _api_key("GROQ_API_KEY", "KLIPKU_GROQ_API_KEY")
    if groq_key:
        parsed = _post_json(
            "https://api.groq.com/openai/v1/chat/completions",
            {
                "model": "llama-3.3-70b-versatile",
                "temperature": 0.2,
                "messages": [{"role": "user", "content": prompt}],
            },
            {"Authorization": f"Bearer {groq_key}", "Content-Type": "application/json"},
        )
        if parsed:
            try:
                content = parsed["choices"][0]["message"]["content"]
            except (KeyError, IndexError, TypeError):
                content = ""
            cleaned = _clean_translation(str(content))
            if cleaned:
                return cleaned
    gemini_key = _api_key("GEMINI_API_KEY", "KLIPKU_GEMINI_API_KEY")
    if gemini_key:
        parsed = _post_json(
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent"
            f"?key={gemini_key}",
            {"contents": [{"parts": [{"text": prompt}]}]},
            {"Content-Type": "application/json"},
        )
        if parsed:
            try:
                content = parsed["candidates"][0]["content"]["parts"][0]["text"]
            except (KeyError, IndexError, TypeError):
                content = ""
            cleaned = _clean_translation(str(content))
            if cleaned:
                return cleaned
    return None


def align_description(description: str, title: str, channel: ChannelConfig, tags: list[str]) -> str:
    """Keep a description, or replace it when its language does not match the channel."""
    language = channel_language(channel)
    text = (description or "").strip()
    if not text:
        return generated_description(title, channel, tags)
    if not _needs_rewrite(text, language):
        return _swap_cta(text, language)[:5000]
    translated = _translate_description(text, language)
    if translated and not _needs_rewrite(translated, language):
        logger.info("Translated description to {} for {}", language, getattr(channel, "id", channel))
        return _ensure_cta(translated, language)[:5000]
    if language == "en":
        stripped = _strip_indonesian(text)
        if stripped and len(_prose_words(stripped)) >= 4 and not _needs_rewrite(stripped, "en"):
            logger.info("Removed Indonesian sentences from description for {}", getattr(channel, "id", channel))
            return _ensure_cta(stripped, "en")[:5000]
    logger.info("Replaced description with {} fallback for {}", language, getattr(channel, "id", channel))
    return generated_description(title, channel, tags)


def default_hashtags(channel: ChannelConfig) -> list[str]:
    configured = [str(tag).strip().lstrip("#") for tag in (channel.default_tags or []) if str(tag).strip()]
    if configured and configured != ["shorts"]:
        return configured[:30]
    language = channel_language(channel)
    tags = CHANNEL_HASHTAGS.get(channel.id)
    if tags:
        return list(tags)
    if language == "en":
        return ["shorts", "podcast", "viral"]
    return ["shorts", "viral", "fyp"]


def generated_description(title: str, channel: ChannelConfig, tags: list[str]) -> str:
    """CTA and hashtags follow the channel. Used only when a clip has no description yet."""
    language = channel_language(channel)
    hook = (title or "").strip() or ("Short" if language == "en" else "Video singkat")
    cta = _CTA["en"] if language == "en" else _CTA["id"]
    hashes = " ".join(f"#{tag.lstrip('#')}" for tag in tags if str(tag).strip())
    parts = [hook, cta]
    if hashes:
        parts.append(hashes)
    return "\n\n".join(parts)[:5000]


def coerce_metadata(raw: dict[str, Any] | None, *, filename: str, channel: ChannelConfig) -> dict[str, Any]:
    source = raw or {}
    title = _clean_stem(str(source.get("title") or "")) or title_from_filename(filename)
    privacy = str(source.get("privacy") or channel.default_privacy or "public").strip().lower()
    if privacy not in PRIVACY_VALUES:
        privacy = "public"
    provided = source.get("tags")
    clean_tags = []
    if isinstance(provided, list):
        for tag in provided:
            item = str(tag).strip().lstrip("#")
            if item and item not in clean_tags:
                clean_tags.append(item)
    if not clean_tags or [item.lower() for item in clean_tags] == ["shorts"]:
        clean_tags = default_hashtags(channel)
    description = align_description(
        str(source.get("description") or "").strip(),
        title,
        channel,
        clean_tags,
    )
    return {
        "title": title[:100],
        "description": description[:5000],
        "tags": clean_tags[:30],
        "privacy": privacy,
        "made_for_kids": bool(source.get("made_for_kids", False)),
        "source_job_id": _meta_text(source, "source_job_id", "job_id", limit=200),
        "source_title": _meta_text(source, "source_title", "parent_title", limit=300),
        "source_url": _meta_text(source, "source_url", "youtube_url", limit=500),
    }


def _meta_text(source: dict[str, Any], *keys: str, limit: int) -> str:
    for key in keys:
        value = source.get(key)
        if value is None:
            continue
        text = str(value).strip()
        if text:
            return text[:limit]
    return ""


def fallback_metadata(filename: str, channel: ChannelConfig) -> dict[str, Any]:
    meta = coerce_metadata(None, filename=filename, channel=channel)
    meta["generated"] = True
    return meta


async def read_sidecar(path: Path) -> tuple[str, dict[str, Any] | None]:
    """Return ('missing'|'invalid'|'ok', payload)."""
    if not path.exists():
        return "missing", None
    try:
        async with aiofiles.open(path, "r", encoding="utf-8") as handle:
            raw = await handle.read()
        payload = json.loads(raw)
    except (OSError, json.JSONDecodeError):
        return "invalid", None
    if not isinstance(payload, dict):
        return "invalid", None
    return "ok", payload


def write_json_exclusive(path: Path, payload: dict[str, Any]) -> bool:
    """Create a sidecar only when it is still missing, so rsync cannot be overwritten."""
    text = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        return False
    try:
        os.write(fd, text.encode("utf-8"))
    finally:
        os.close(fd)
    return True


class QueueScanner:
    def __init__(self, settings: Settings, db: Database) -> None:
        self.settings = settings
        self.db = db
        self.guard = StorageGuard(settings)
        self._sizes: dict[str, int] = {}
        self._hits: dict[str, int] = {}
        self._bad_sidecars: set[Path] = set()

    async def scan(self) -> int:
        """Insert videos whose size has stayed unchanged long enough to be complete."""
        self._forget_missing()
        self.guard.log_if_needed(self.guard.status())
        added = 0
        current_sizes: dict[str, int] = {}
        current_hits: dict[str, int] = {}
        channels = {channel.id: channel for channel in self.settings.load_channels()}
        for channel_dir in self._channel_dirs():
            channel = channels.get(channel_dir.name)
            if channel is None:
                logger.warning(
                    "Skipping queue/{} — that folder is not a channel in channels.json",
                    channel_dir.name,
                )
                continue
            for video_path in self._videos(channel_dir):
                if video_path.parent.name != channel.id:
                    logger.error("Skipping {} because its folder is not {}", video_path, channel.id)
                    continue
                try:
                    size = video_path.stat().st_size
                except OSError:
                    continue
                if size <= 0:
                    continue
                key = str(video_path.resolve())
                if not is_inside(video_path, self.settings.queue_dir):
                    logger.error("Skipping video outside the queue directory: {}", video_path)
                    continue
                current_sizes[key] = size
                if self._sizes.get(key) == size:
                    current_hits[key] = self._hits.get(key, 1) + 1
                else:
                    current_hits[key] = 1
                if current_hits[key] < self.settings.scan_stable_passes:
                    logger.debug("Waiting for a stable file size: {}", video_path.name)
                    continue
                renamed = self._rename_clean(video_path)
                if renamed != video_path:
                    current_sizes.pop(key, None)
                    current_hits.pop(key, None)
                    video_path = renamed
                    key = str(video_path.resolve())
                    current_sizes[key] = size
                    current_hits[key] = self.settings.scan_stable_passes
                if await self._upsert(video_path, channel, size):
                    added += 1
        self._sizes = current_sizes
        self._hits = current_hits
        return added

    def ingress_budget(self) -> int:
        """Bytes that can still be accepted without crossing the free-space or stock limits."""
        status = self.guard.status()
        self.guard.log_if_needed(status)
        if status.free_bytes < status.min_free_bytes or status.stock_bytes > status.stock_cap_bytes:
            raise IngestRejected(507, "Insufficient storage")
        budget = min(
            status.stock_cap_bytes - status.stock_bytes,
            status.free_bytes - status.min_free_bytes,
        )
        if budget <= 0:
            raise IngestRejected(507, "Insufficient storage")
        return budget

    def ingest_path(
        self,
        *,
        channel_id: str,
        source: Path,
        original_name: str,
        title: str,
        description: str,
        tags: list[str],
        privacy: str,
        size: int,
        budget: int,
        source_job_id: str = "",
        source_title: str = "",
        source_url: str = "",
    ) -> dict[str, Any]:
        """Move a finished upload into queue/<channel_id>/ and register it."""
        channel_id = channel_id.strip()
        if not CHANNEL_ID_RE.fullmatch(channel_id):
            raise IngestRejected(400, "invalid channel id")
        channel = next((item for item in self.settings.load_channels() if item.id == channel_id), None)
        if channel is None:
            raise IngestRejected(404, "channel is not configured in channels.json")
        privacy = (privacy or "public").strip().lower()
        if privacy not in PRIVACY_VALUES:
            raise IngestRejected(400, "privacy must be public, unlisted, or private")
        if size <= 0 or not source.is_file():
            raise IngestRejected(400, "empty video file")
        if size > budget:
            raise IngestRejected(507, "Insufficient storage")

        dest_dir = self.settings.queue_dir / channel.id
        dest_dir.mkdir(parents=True, exist_ok=True)
        filename = _unique_mp4_name(dest_dir, _safe_upload_name(original_name))
        final_path = dest_dir / filename
        if final_path.parent.name != channel.id or not is_inside(final_path, dest_dir):
            raise IngestRejected(400, "refusing to store a file outside its channel folder")
        os.replace(source, final_path)
        metadata = coerce_metadata(
            {
                "title": title,
                "description": description,
                "tags": tags,
                "privacy": privacy,
                "made_for_kids": False,
                "source_job_id": source_job_id,
                "job_id": source_job_id,
                "source_title": source_title,
                "parent_title": source_title,
                "source_url": source_url,
                "youtube_url": source_url,
            },
            filename=filename,
            channel=channel,
        )
        atomic_write_text(
            final_path.with_suffix(".json"),
            json.dumps(metadata, indent=2, ensure_ascii=False) + "\n",
        )
        resolved = str(final_path.resolve())
        try:
            video_id = self.db.insert_video(
                channel_id=channel.id,
                filename=filename,
                filepath=resolved,
                file_size_mb=round(size / (1024 * 1024), 3),
                title=metadata["title"],
                description=metadata["description"],
                tags=metadata["tags"],
                privacy=metadata["privacy"],
                created_at=self.settings.now().isoformat(timespec="seconds"),
                source_job_id=metadata["source_job_id"],
                source_title=metadata["source_title"],
                source_url=metadata["source_url"],
            )
        except DuplicateVideo as exc:
            final_path.unlink(missing_ok=True)
            final_path.with_suffix(".json").unlink(missing_ok=True)
            raise IngestRejected(409, "this file is already queued") from exc
        except Exception:
            final_path.unlink(missing_ok=True)
            final_path.with_suffix(".json").unlink(missing_ok=True)
            raise
        logger.info("Ingested {} into queue/{}", filename, channel.id)
        return {
            "status": "queued",
            "channel_id": channel.id,
            "filename": filename,
            "id": video_id,
            "filepath": resolved,
        }

    def _rename_clean(self, path: Path) -> Path:
        """Give a stable queue file a readable name before it is registered or uploaded."""
        clean_name = _safe_upload_name(path.name)
        if clean_name == path.name:
            return path
        resolved = str(path.resolve())
        existing = self.db.get_by_filepath(resolved)
        if existing and existing["status"] not in {"queued", "failed"}:
            return path
        dest_name = _unique_mp4_name(path.parent, clean_name)
        dest = path.parent / dest_name
        if dest.resolve() == path.resolve() or not is_inside(dest, path.parent):
            return path
        sidecar = path.with_suffix(".json")
        try:
            os.replace(path, dest)
        except OSError:
            logger.exception("Could not rename {} to a clean filename", path.name)
            return path
        if sidecar.is_file():
            try:
                os.replace(sidecar, dest.with_suffix(".json"))
            except OSError:
                logger.exception("Renamed {} but not its sidecar", path.name)
        if existing:
            self.db.relocate_file(existing["id"], filename=dest.name, filepath=str(dest.resolve()))
        logger.info("Cleaned filename {} -> {}", path.name, dest.name)
        return dest

    async def _upsert(self, video_path: Path, channel: ChannelConfig, size: int) -> bool:
        metadata = await self._metadata_for(video_path, channel)
        size_mb = round(size / (1024 * 1024), 3)
        resolved = str(video_path.resolve())
        existing = self.db.get_by_filepath(resolved)
        if existing:
            if existing["status"] == "queued":
                self.db.refresh_queued(
                    existing["id"],
                    file_size_mb=size_mb,
                    title=metadata["title"],
                    description=metadata["description"],
                    tags=metadata["tags"],
                    privacy=metadata["privacy"],
                    source_job_id=metadata["source_job_id"],
                    source_title=metadata["source_title"],
                    source_url=metadata["source_url"],
                )
            return False
        try:
            self.db.insert_video(
                channel_id=channel.id,
                filename=video_path.name,
                filepath=resolved,
                file_size_mb=size_mb,
                title=metadata["title"],
                description=metadata["description"],
                tags=metadata["tags"],
                privacy=metadata["privacy"],
                created_at=self.settings.now().isoformat(timespec="seconds"),
                source_job_id=metadata["source_job_id"],
                source_title=metadata["source_title"],
                source_url=metadata["source_url"],
            )
        except DuplicateVideo:
            return False
        logger.info("Queued {} for {}", video_path.name, channel.id)
        return True

    async def _metadata_for(self, video_path: Path, channel: ChannelConfig) -> dict[str, Any]:
        sidecar = video_path.with_suffix(".json")
        state, payload = await read_sidecar(sidecar)
        if state == "missing":
            payload = fallback_metadata(video_path.name, channel)
            if write_json_exclusive(sidecar, payload):
                logger.info("Wrote fallback metadata for {}", video_path.name)
            else:
                state, payload = await read_sidecar(sidecar)
                if state != "ok":
                    payload = fallback_metadata(video_path.name, channel)
        elif state == "invalid":
            if sidecar not in self._bad_sidecars:
                logger.warning("Invalid sidecar {}, using filename defaults", sidecar)
                self._bad_sidecars.add(sidecar)
            payload = None
        return coerce_metadata(payload, filename=video_path.name, channel=channel)

    def _forget_missing(self) -> None:
        rows = self.db.list_videos(("queued", "failed"), limit=1000)
        for row in rows:
            filepath = row["filepath"]
            if filepath.startswith("archived://"):
                continue
            if Path(filepath).exists():
                continue
            logger.warning("Dropping missing file from the database: {}", filepath)
            try:
                self.db.delete_video(row["id"])
            except Exception:
                logger.exception("Could not drop missing video {}", row["id"])

    def _channel_dirs(self) -> list[Path]:
        root = self.settings.queue_dir
        if not root.exists():
            return []
        found: list[Path] = []
        for path in sorted(root.iterdir(), key=lambda item: item.name):
            if not path.is_dir() or path.name.startswith("."):
                continue
            if not CHANNEL_ID_RE.fullmatch(path.name):
                logger.warning("Ignoring queue folder with an invalid channel id: {}", path.name)
                continue
            found.append(path)
        return found

    def _videos(self, channel_dir: Path) -> list[Path]:
        files = [
            path
            for path in channel_dir.iterdir()
            if path.is_file() and path.suffix.lower() == ".mp4" and not path.name.startswith(".")
        ]
        return sorted(files, key=lambda item: item.name)
