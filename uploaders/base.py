"""Shared uploader types and the single persistent-browser launch setup."""

from __future__ import annotations

import platform
from abc import ABC, abstractmethod
from pathlib import Path

from core.config import ChannelConfig, Settings

PROFILE_LOCKS = ("SingletonLock", "SingletonCookie", "SingletonSocket")


class SessionExpiredError(Exception):
    """YouTube redirected to the Google login page."""


class DailyLimitReachedError(Exception):
    """YouTube Studio refused the upload because the channel's daily quota is full."""


class ContentBlockedError(Exception):
    """YouTube rejected the video. Leave it in place and tell the dashboard."""


class UploadStepError(Exception):
    """A named upload step failed. The scheduler records this and keeps running."""

    def __init__(self, step: str, message: str) -> None:
        self.step = step
        super().__init__(f"{step}: {message}")


class BaseUploader(ABC):
    platform: str

    @abstractmethod
    async def upload(self, video: dict, channel: ChannelConfig, profile_dir: Path) -> str:
        """Upload one video and return its public URL (possibly empty)."""


WEBDRIVER_INIT_SCRIPT = (
    "Object.defineProperty(navigator, 'webdriver', {get: () => undefined})"
)


def browser_args() -> list[str]:
    args = [
        "--no-sandbox",
        "--disable-dev-shm-usage",
        "--disable-gpu",
        "--disable-blink-features=AutomationControlled",
    ]
    if platform.system() == "Linux":
        args.append("--disable-extensions")
    return args


def clear_profile_locks(profile_dir: Path) -> None:
    """Drop Chromium singleton files left behind by copying a profile over SSH."""
    for name in PROFILE_LOCKS:
        path = profile_dir / name
        try:
            if path.is_symlink() or path.exists():
                path.unlink()
        except OSError:
            continue


def profile_is_ready(profile_dir: Path) -> bool:
    return (profile_dir / "Local State").exists() or (profile_dir / "Default").exists()


def persistent_context_options(settings: Settings, profile_dir: Path, *, headless: bool) -> dict:
    options: dict = {
        "user_data_dir": str(profile_dir),
        "headless": headless,
        "args": browser_args(),
        "ignore_default_args": ["--enable-automation"],
        "viewport": {"width": 1400, "height": 900},
        "locale": "en-US",
        "timezone_id": settings.timezone,
        "accept_downloads": False,
    }
    executable = settings.chromium_executable()
    if executable:
        options["executable_path"] = executable
    return options
