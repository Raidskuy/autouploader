#!/usr/bin/env python3
"""Run the upload scheduler and the dashboard in one process."""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

if os.name == "posix":
    os.environ.setdefault("TMPDIR", "/tmp")

from web.app import create_app

app = create_app()


def main() -> None:
    import uvicorn

    from core.config import get_settings

    settings = get_settings()
    level = settings.log_level.lower()
    if level not in {"critical", "error", "warning", "info", "debug", "trace"}:
        level = "info"
    uvicorn.run(app, host=settings.host, port=settings.port, log_level=level)


if __name__ == "__main__":
    main()
