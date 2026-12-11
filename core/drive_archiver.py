"""Move an uploaded video to Google Drive, then delete the local copy."""

from __future__ import annotations

import asyncio
import os
import shutil
from pathlib import Path

from loguru import logger

from core.config import Settings, is_inside
from core.database import Database


class DriveArchiver:
    def __init__(self, settings: Settings, db: Database) -> None:
        self.settings = settings
        self.db = db

    async def archive_video(self, video_id: int) -> bool:
        video = self.db.get_video(video_id)
        if video is None:
            logger.warning("Archive skipped; video {} is gone", video_id)
            return False
        if video["status"] != "uploaded_pending_archive":
            return False

        local = Path(video["filepath"])
        if not local.is_file():
            message = "Local file is missing, so it was not archived"
            logger.error("{} ({})", message, local)
            self.db.record_archive_error(video_id, message)
            return False
        if not is_inside(local, self.settings.queue_dir):
            message = "Refusing to archive a file outside the queue directory"
            logger.error("{}: {}", message, local)
            self.db.record_archive_error(video_id, message)
            return False

        rclone = shutil.which("rclone")
        if not rclone:
            message = "rclone is not installed or not on PATH"
            logger.error(message)
            self.db.record_archive_error(video_id, message)
            return False

        channel = self.settings.channel_by_id(video["channel_id"])
        if channel is None or channel.id != video["channel_id"]:
            message = f"Refusing to archive: {video['channel_id']} is not in channels.json"
            logger.error(message)
            self.db.record_archive_error(video_id, message)
            return False
        folder = f"Shorts_Archive/{channel.id}"
        month = self.settings.now().strftime("%Y-%m")
        remote_dir = f"{self.settings.rclone_remote}:{folder}/{month}/"
        destination = f"{self.settings.rclone_remote}:{folder}/{month}/{local.name}"
        command = [
            rclone,
            "move",
            str(local),
            remote_dir,
            "--checksum",
            "--drive-chunk-size",
            "32M",
        ]
        logger.info("Archiving {} -> {}", local.name, destination)
        returncode, output = await self._run(command)
        if returncode != 0:
            message = f"rclone exited {returncode}: {output[-1500:]}"
            logger.error(message)
            self.db.record_archive_error(video_id, message)
            return False
        if local.exists():
            message = "rclone reported success but the local file is still present"
            logger.error("{}: {}", message, local)
            self.db.record_archive_error(video_id, message)
            return False

        sidecar = local.with_suffix(".json")
        if sidecar.exists() and is_inside(sidecar, self.settings.queue_dir):
            try:
                sidecar.unlink()
            except OSError as exc:
                logger.warning("Uploaded file was archived, but the sidecar remains ({}): {}", sidecar, exc)

        archived_at = self.settings.now().isoformat(timespec="seconds")
        if not self.db.mark_archived(
            video_id,
            filename=video["filename"],
            gdrive_path=destination,
            archived_at=archived_at,
        ):
            logger.warning("File moved to Drive but the database row was not updated: {}", video_id)
            return False
        logger.info("Archived {} to {}", video["filename"], destination)
        return True

    async def _run(self, command: list[str]) -> tuple[int, str]:
        env = os.environ.copy()
        if os.name == "posix":
            env.setdefault("TMPDIR", "/tmp")
        if self.settings.rclone_config:
            env["RCLONE_CONFIG"] = self.settings.rclone_config
        process = await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            env=env,
        )
        try:
            stdout, _ = await asyncio.wait_for(
                process.communicate(),
                timeout=self.settings.archive_timeout_seconds,
            )
        except asyncio.TimeoutError:
            process.kill()
            await process.wait()
            return 124, "rclone timed out"
        text = (stdout or b"").decode("utf-8", errors="replace").strip()
        return int(process.returncode or 0), text
