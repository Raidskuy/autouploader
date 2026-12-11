"""Watch microSD free space and the rolling video stock buffer."""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path

from loguru import logger

from core.config import Settings

GIB = 1024**3


@dataclass(frozen=True)
class StorageStatus:
    stock_bytes: int
    stock_files: int
    stock_cap_bytes: int
    free_bytes: int
    total_bytes: int
    used_bytes: int
    min_free_bytes: int

    @property
    def free_ok(self) -> bool:
        return self.free_bytes > self.min_free_bytes

    @property
    def stock_ok(self) -> bool:
        return self.stock_bytes <= self.stock_cap_bytes

    @property
    def ingress_open(self) -> bool:
        """Proxmox may push more files only while both limits hold."""
        return self.free_ok and self.stock_ok

    def gb(self, amount: int) -> float:
        return round(amount / GIB, 2)


class StorageGuard:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._last_signature: tuple[bool, bool] | None = None

    def status(self) -> StorageStatus:
        stock_bytes, stock_files = self._queue_stock()
        probe = self.settings.queue_dir if self.settings.queue_dir.exists() else self.settings.project_root
        usage = shutil.disk_usage(probe)
        return StorageStatus(
            stock_bytes=stock_bytes,
            stock_files=stock_files,
            stock_cap_bytes=int(self.settings.stock_cap_gb * GIB),
            free_bytes=usage.free,
            total_bytes=usage.total,
            used_bytes=usage.used,
            min_free_bytes=int(self.settings.min_free_gb * GIB),
        )

    def log_if_needed(self, status: StorageStatus) -> None:
        signature = (status.free_ok, status.stock_ok)
        if signature == self._last_signature:
            return
        self._last_signature = signature
        if status.ingress_open:
            logger.info(
                "Storage OK: stock {:.2f} GB / {:.1f} GB, free {:.2f} GB",
                status.gb(status.stock_bytes),
                self.settings.stock_cap_gb,
                status.gb(status.free_bytes),
            )
            return
        if not status.free_ok:
            logger.error(
                "Low disk: {:.2f} GB free, need more than {:.1f} GB. Block Proxmox pushes.",
                status.gb(status.free_bytes),
                self.settings.min_free_gb,
            )
        if not status.stock_ok:
            logger.error(
                "Video stock {:.2f} GB is above the {:.1f} GB buffer.",
                status.gb(status.stock_bytes),
                self.settings.stock_cap_gb,
            )

    def _queue_stock(self) -> tuple[int, int]:
        root = self.settings.queue_dir
        if not root.exists():
            return 0, 0
        total = 0
        count = 0
        for channel_dir in root.iterdir():
            if not channel_dir.is_dir() or channel_dir.name.startswith("."):
                continue
            for path in channel_dir.iterdir():
                if _is_video(path):
                    try:
                        total += path.stat().st_size
                    except OSError:
                        continue
                    count += 1
        return total, count


def _is_video(path: Path) -> bool:
    return path.is_file() and path.suffix.lower() == ".mp4"
