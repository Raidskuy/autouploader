"""Persisted on/off switch for scheduled uploads."""

from __future__ import annotations

import json
from pathlib import Path

from core.config import Settings


def _path(settings: Settings) -> Path:
    return settings.data_dir / "automation.json"


def automation_enabled(settings: Settings) -> bool:
    path = _path(settings)
    if not path.is_file():
        return True
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return True
    if not isinstance(data, dict):
        return True
    return bool(data.get("enabled", True))


def set_automation_enabled(settings: Settings, enabled: bool) -> bool:
    path = _path(settings)
    path.parent.mkdir(parents=True, exist_ok=True)
    value = bool(enabled)
    path.write_text(json.dumps({"enabled": value}, indent=2) + "\n", encoding="utf-8")
    return value
