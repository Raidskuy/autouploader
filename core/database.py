"""SQLite storage for the upload queue, history, and Drive archive log."""

from __future__ import annotations

import json
import sqlite3
import threading
from pathlib import Path
from typing import Any, Sequence

from loguru import logger

STATUSES = (
    "queued",
    "uploading",
    "uploaded_pending_archive",
    "archived",
    "failed",
    "blocked",
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS videos (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id TEXT NOT NULL,
    filename TEXT NOT NULL,
    filepath TEXT UNIQUE NOT NULL,
    file_size_mb REAL NOT NULL,
    title TEXT NOT NULL,
    description TEXT,
    tags_json TEXT,
    privacy TEXT DEFAULT 'public',
    status TEXT NOT NULL CHECK (
        status IN (
            'queued',
            'uploading',
            'uploaded_pending_archive',
            'archived',
            'failed',
            'blocked'
        )
    ),
    platform_video_url TEXT,
    gdrive_path TEXT,
    retry_count INTEGER DEFAULT 0,
    error_message TEXT,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    uploaded_at DATETIME,
    archived_at DATETIME,
    publish_at DATETIME
);

CREATE INDEX IF NOT EXISTS idx_videos_status ON videos(status);
CREATE INDEX IF NOT EXISTS idx_videos_channel ON videos(channel_id);
CREATE INDEX IF NOT EXISTS idx_videos_uploaded_at ON videos(uploaded_at);
"""


class VideoNotFound(Exception):
    """Raised when a video id is not in the database."""


class VideoBusy(Exception):
    """Raised when a video cannot be changed in its current state."""


class DuplicateVideo(Exception):
    """Raised when a filepath is already registered."""


def parse_tags(raw: str | None) -> list[str]:
    if not raw:
        return []
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return []
    if not isinstance(data, list):
        return []
    return [str(item).strip() for item in data if str(item).strip()]


def _migrate_videos(conn: sqlite3.Connection) -> None:
    row = conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='videos'").fetchone()
    if row is None:
        return
    columns = [info[1] for info in conn.execute("PRAGMA table_info(videos)")]
    has_blocked = "blocked" in (row[0] or "")
    has_publish = "publish_at" in columns
    if has_blocked and has_publish:
        return
    if has_blocked and not has_publish:
        conn.execute("ALTER TABLE videos ADD COLUMN publish_at DATETIME")
        return
    for index in ("idx_videos_status", "idx_videos_channel", "idx_videos_uploaded_at"):
        conn.execute(f"DROP INDEX IF EXISTS {index}")
    conn.execute("ALTER TABLE videos RENAME TO videos_old")
    conn.executescript(SCHEMA)
    shared = [name for name in columns if name != "publish_at"]
    quoted = ", ".join(shared)
    conn.execute(f"INSERT INTO videos ({quoted}) SELECT {quoted} FROM videos_old")
    conn.execute("DROP TABLE videos_old")


def clip_error(message: str) -> str:
    text = " ".join(message.split())
    if len(text) > 2000:
        return text[:2000]
    return text


class Database:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None

    def init(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, check_same_thread=False, timeout=30)
        conn.row_factory = sqlite3.Row
        mode = conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.executescript(SCHEMA)
        _migrate_videos(conn)
        conn.commit()
        self._conn = conn
        logger.info("SQLite ready at {} (journal_mode={})", self.path, mode)

    @property
    def conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("Database.init() has not been called")
        return self._conn

    def reset_interrupted_uploads(self) -> int:
        with self._lock:
            cur = self.conn.execute(
                """
                UPDATE videos
                SET status='queued',
                    error_message='Upload interrupted by process restart'
                WHERE status='uploading'
                """
            )
            self.conn.commit()
            return int(cur.rowcount)

    def insert_video(
        self,
        *,
        channel_id: str,
        filename: str,
        filepath: str,
        file_size_mb: float,
        title: str,
        description: str,
        tags: list[str],
        privacy: str,
        created_at: str,
    ) -> int:
        with self._lock:
            try:
                cur = self.conn.execute(
                    """
                    INSERT INTO videos (
                        channel_id, filename, filepath, file_size_mb, title,
                        description, tags_json, privacy, status, retry_count, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', 0, ?)
                    """,
                    (
                        channel_id,
                        filename,
                        filepath,
                        file_size_mb,
                        title,
                        description,
                        json.dumps(tags, ensure_ascii=False),
                        privacy,
                        created_at,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise DuplicateVideo(filepath) from exc
            self.conn.commit()
            return int(cur.lastrowid)

    def refresh_queued(
        self,
        video_id: int,
        *,
        file_size_mb: float,
        title: str,
        description: str,
        tags: list[str],
        privacy: str,
    ) -> None:
        with self._lock:
            self.conn.execute(
                """
                UPDATE videos
                SET file_size_mb=?, title=?, description=?, tags_json=?, privacy=?
                WHERE id=? AND status='queued'
                """,
                (
                    file_size_mb,
                    title,
                    description,
                    json.dumps(tags, ensure_ascii=False),
                    privacy,
                    video_id,
                ),
            )
            self.conn.commit()

    def get_video(self, video_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM videos WHERE id=?", (video_id,)).fetchone()
            return dict(row) if row else None

    def get_by_filepath(self, filepath: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM videos WHERE filepath=?",
                (filepath,),
            ).fetchone()
            return dict(row) if row else None

    def relocate_file(self, video_id: int, *, filename: str, filepath: str) -> None:
        with self._lock:
            self.conn.execute(
                "UPDATE videos SET filename=?, filepath=? WHERE id=?",
                (filename, filepath, video_id),
            )
            self.conn.commit()

    def oldest_queued(self, channel_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                """
                SELECT * FROM videos
                WHERE channel_id=? AND status='queued'
                ORDER BY created_at ASC, id ASC
                LIMIT 1
                """,
                (channel_id,),
            ).fetchone()
            return dict(row) if row else None

    def list_videos(
        self,
        statuses: Sequence[str],
        *,
        channel_id: str | None = None,
        query: str | None = None,
        limit: int = 300,
        newest_first: bool = False,
    ) -> list[dict[str, Any]]:
        if not statuses:
            return []
        for status in statuses:
            if status not in STATUSES:
                raise ValueError(f"Unknown status: {status}")
        clauses = [f"status IN ({','.join('?' for _ in statuses)})"]
        params: list[Any] = list(statuses)
        if channel_id:
            clauses.append("channel_id=?")
            params.append(channel_id)
        if query:
            escaped = query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            like = f"%{escaped}%"
            clauses.append(
                "(title LIKE ? ESCAPE '\\' OR filename LIKE ? ESCAPE '\\' OR IFNULL(gdrive_path,'') LIKE ? ESCAPE '\\')"
            )
            params.extend([like, like, like])
        if newest_first:
            order = (
                "CASE status WHEN 'uploaded_pending_archive' THEN 0 ELSE 1 END, "
                "COALESCE(archived_at, uploaded_at, created_at) DESC, id DESC"
            )
        else:
            order = "created_at ASC, id ASC"
        params.append(max(1, min(limit, 1000)))
        sql = f"SELECT * FROM videos WHERE {' AND '.join(clauses)} ORDER BY {order} LIMIT ?"
        with self._lock:
            rows = self.conn.execute(sql, params).fetchall()
            return [dict(row) for row in rows]

    def list_ids_by_status(self, status: str) -> list[int]:
        if status not in STATUSES:
            raise ValueError(status)
        with self._lock:
            rows = self.conn.execute(
                "SELECT id FROM videos WHERE status=? ORDER BY id ASC",
                (status,),
            ).fetchall()
            return [int(row["id"]) for row in rows]

    def count_by_status(self, status: str) -> int:
        with self._lock:
            row = self.conn.execute(
                "SELECT COUNT(*) AS n FROM videos WHERE status=?",
                (status,),
            ).fetchone()
            return int(row["n"])

    def counts_by_status(self) -> dict[str, int]:
        result = {status: 0 for status in STATUSES}
        with self._lock:
            rows = self.conn.execute(
                "SELECT status, COUNT(*) AS n FROM videos GROUP BY status"
            ).fetchall()
        for row in rows:
            result[row["status"]] = int(row["n"])
        return result

    def count_uploaded_between(
        self,
        start_iso: str,
        end_iso: str,
        channel_id: str | None = None,
    ) -> int:
        clauses = [
            "status IN ('uploaded_pending_archive', 'archived')",
            "uploaded_at >= ?",
            "uploaded_at < ?",
        ]
        params: list[Any] = [start_iso, end_iso]
        if channel_id:
            clauses.append("channel_id=?")
            params.append(channel_id)
        sql = f"SELECT COUNT(*) AS n FROM videos WHERE {' AND '.join(clauses)}"
        with self._lock:
            row = self.conn.execute(sql, params).fetchone()
            return int(row["n"])

    def archived_size_mb(self) -> float:
        with self._lock:
            row = self.conn.execute(
                "SELECT COALESCE(SUM(file_size_mb), 0) AS n FROM videos WHERE status='archived'"
            ).fetchone()
            return float(row["n"])

    def mark_uploading(self, video_id: int) -> bool:
        with self._lock:
            cur = self.conn.execute(
                """
                UPDATE videos
                SET status='uploading', error_message=NULL
                WHERE id=? AND status IN ('queued', 'failed')
                """,
                (video_id,),
            )
            self.conn.commit()
            return cur.rowcount == 1

    def mark_uploaded(self, video_id: int, platform_video_url: str | None, uploaded_at: str) -> bool:
        with self._lock:
            cur = self.conn.execute(
                """
                UPDATE videos
                SET status='uploaded_pending_archive',
                    platform_video_url=?,
                    uploaded_at=?,
                    error_message=NULL
                WHERE id=? AND status='uploading'
                """,
                (platform_video_url, uploaded_at, video_id),
            )
            self.conn.commit()
            return cur.rowcount == 1

    def mark_archived(
        self,
        video_id: int,
        *,
        filename: str,
        gdrive_path: str,
        archived_at: str,
    ) -> bool:
        archived_key = f"archived://{video_id}/{filename}"
        with self._lock:
            cur = self.conn.execute(
                """
                UPDATE videos
                SET status='archived',
                    gdrive_path=?,
                    archived_at=?,
                    filepath=?,
                    error_message=NULL
                WHERE id=? AND status='uploaded_pending_archive'
                """,
                (gdrive_path, archived_at, archived_key, video_id),
            )
            self.conn.commit()
            return cur.rowcount == 1

    def set_publish_at(self, video_id: int, publish_at: str | None) -> None:
        with self._lock:
            self.conn.execute(
                "UPDATE videos SET publish_at=? WHERE id=?",
                (publish_at, video_id),
            )
            self.conn.commit()

    def video_for_publish(self, channel_id: str, publish_at: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                """
                SELECT * FROM videos
                WHERE channel_id=? AND publish_at=?
                  AND status IN ('uploading', 'uploaded_pending_archive', 'archived', 'blocked')
                ORDER BY id DESC
                LIMIT 1
                """,
                (channel_id, publish_at),
            ).fetchone()
            return dict(row) if row else None

    def mark_blocked(self, video_id: int, message: str) -> None:
        with self._lock:
            self.conn.execute(
                """
                UPDATE videos
                SET status='blocked', error_message=?
                WHERE id=? AND status='uploading'
                """,
                (clip_error(message), video_id),
            )
            self.conn.commit()

    def mark_failed(self, video_id: int, message: str) -> None:
        with self._lock:
            self.conn.execute(
                """
                UPDATE videos
                SET status='failed',
                    error_message=?,
                    retry_count=retry_count+1
                WHERE id=? AND status IN ('uploading', 'queued')
                """,
                (clip_error(message), video_id),
            )
            self.conn.commit()

    def record_archive_error(self, video_id: int, message: str) -> None:
        with self._lock:
            self.conn.execute(
                """
                UPDATE videos
                SET error_message=?
                WHERE id=? AND status='uploaded_pending_archive'
                """,
                (clip_error(message), video_id),
            )
            self.conn.commit()

    def delete_video(self, video_id: int) -> dict[str, Any]:
        with self._lock:
            row = self.conn.execute("SELECT * FROM videos WHERE id=?", (video_id,)).fetchone()
            if row is None:
                raise VideoNotFound(str(video_id))
            if row["status"] not in {"queued", "failed", "blocked"}:
                raise VideoBusy("Only queued, failed, or blocked videos can be deleted")
            self.conn.execute("DELETE FROM videos WHERE id=?", (video_id,))
            self.conn.commit()
            return dict(row)

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
