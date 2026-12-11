"""Platform uploaders. YouTube Shorts is the built-in implementation."""

from uploaders.base import BaseUploader, SessionExpiredError, UploadStepError
from uploaders.youtube_shorts import YouTubeShortsUploader

__all__ = [
    "BaseUploader",
    "SessionExpiredError",
    "UploadStepError",
    "YouTubeShortsUploader",
    "get_uploader",
]


def get_uploader(platform: str, settings=None) -> BaseUploader:
    if platform == "youtube_shorts":
        return YouTubeShortsUploader(settings)
    raise ValueError(f"Unsupported platform: {platform}")
