#!/usr/bin/env python3
"""Open a visible browser, log in to YouTube Studio, and save the channel profile.

Example:
    python scripts/login_profile.py --channel ichikiwir_id
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.config import CHANNEL_ID_RE, get_settings, setup_logging
from uploaders.base import clear_profile_locks, persistent_context_options, profile_is_ready

PI_PROFILES = "raidskuy-pi@100.108.2.49:/home/raidskuy-pi/pi-auto-uploader/profiles/"


async def _login(channel_id: str) -> None:
    settings = get_settings()
    setup_logging(settings)
    settings.ensure_dirs()
    profile = settings.profiles_dir / channel_id
    profile.mkdir(parents=True, exist_ok=True)
    clear_profile_locks(profile)

    try:
        from playwright.async_api import async_playwright
    except ImportError as exc:
        raise SystemExit(
            "playwright is not installed. Run: pip install -r requirements.txt "
            "&& python -m playwright install chromium"
        ) from exc

    print(f"Opening YouTube Studio for channel {channel_id}.")
    print("1. Sign in to the Google account that owns this channel.")
    print("2. If the account has several channels, switch to the right one.")
    print("3. Wait until YouTube Studio finishes loading.")
    print("4. Come back to this terminal and press Enter to save the profile.")
    async with async_playwright() as playwright:
        context = await playwright.chromium.launch_persistent_context(
            **persistent_context_options(settings, profile, headless=False)
        )
        page = context.pages[0] if context.pages else await context.new_page()
        await page.goto("https://studio.youtube.com/", wait_until="domcontentloaded")
        await asyncio.get_running_loop().run_in_executor(None, sys.stdin.readline)
        await context.close()

    if not profile_is_ready(profile):
        raise SystemExit("Chromium did not write a profile. Sign in again and press Enter only after Studio loads.")
    print(f"Profile saved: {profile}")
    print("Copy it to the Pi with:")
    print(f'scp -r "{profile}" {PI_PROFILES}')


def main() -> None:
    parser = argparse.ArgumentParser(description="Save a YouTube Studio browser profile for one channel.")
    parser.add_argument("--channel", required=True, help="Channel id, for example ichikiwir_id")
    args = parser.parse_args()
    if not CHANNEL_ID_RE.fullmatch(args.channel):
        raise SystemExit("Channel id must use letters, numbers, underscore, or hyphen.")
    asyncio.run(_login(args.channel))


if __name__ == "__main__":
    main()
