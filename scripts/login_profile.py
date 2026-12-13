#!/usr/bin/env python3
"""Open a visible browser, log in to YouTube Studio, and save the channel profile.

Examples:
    python scripts/login_profile.py --channel ichikiwier_id
    python scripts/login_profile.py --all
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.config import CHANNEL_ID_RE, get_settings, setup_logging
from uploaders.base import (
    WEBDRIVER_INIT_SCRIPT,
    clear_profile_locks,
    persistent_context_options,
    profile_is_ready,
)
from uploaders.youtube_shorts import (
    channel_base_url,
    persist_storage_state,
    save_channel_studio_url,
    seed_context_from_storage,
)

PI_PROFILES = "raidskuy-pi@100.108.2.49:/home/raidskuy-pi/pi-auto-uploader/profiles/"


async def _login(channel_id: str, seed_state: Path | None = None) -> None:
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
    print("2. If the account has several channels, switch to this Brand Channel.")
    print("3. Wait until the address bar contains studio.youtube.com/channel/UC...")
    print("4. Come back to this terminal and press Enter to save the profile.")
    async with async_playwright() as playwright:
        context = await _launch_login_context(playwright, settings, profile)
        await context.add_init_script(WEBDRIVER_INIT_SCRIPT)
        if seed_state is not None and seed_state.is_file() and seed_state.resolve().parent != profile.resolve():
            try:
                seeded = await seed_context_from_storage(context, seed_state)
            except Exception as exc:
                print(f"Could not seed cookies from {seed_state.parent.name}: {exc}")
            else:
                print(
                    f"Seeded {seeded} Google cookies from {seed_state.parent.name}. "
                    "Switch to this Brand Channel, then press Enter."
                )
        page = context.pages[0] if context.pages else await context.new_page()
        await page.goto("https://studio.youtube.com/", wait_until="domcontentloaded")
        studio_url = await _wait_for_brand_channel(page)
        meta_path = profile / "channel_meta.json"
        meta_path.write_text(
            json.dumps({"studio_url": studio_url}, indent=2) + "\n",
            encoding="utf-8",
        )
        saved_state = await persist_storage_state(context, page, profile)
        await context.close()
        if not saved_state or not (profile / "storage_state.json").is_file():
            raise SystemExit("Could not export storage_state.json. Stay on the signed-in Studio page and try again.")
        saved = save_channel_studio_url(profile, studio_url)
        if not saved:
            raise SystemExit(f"Studio URL has no Brand Channel id: {studio_url}")

    if not profile_is_ready(profile):
        raise SystemExit("Chromium did not write a profile. Sign in again and press Enter only after Studio loads.")
    print(f"Profile saved: {profile}")
    print(f"Brand Channel URL saved: {profile / 'channel_meta.json'}")
    print(f"Decrypted session saved: {profile / 'storage_state.json'}")
    print("Copy the whole profile folder to the Pi. storage_state.json is what Linux can read;")
    print("the Cookies database from Windows Chrome stays encrypted with DPAPI.")
    print(f'scp -r "{profile}" {PI_PROFILES}')


def _windows_chrome_installed() -> bool:
    roots = [
        os.environ.get("PROGRAMFILES", r"C:\Program Files"),
        os.environ.get("PROGRAMFILES(X86)", r"C:\Program Files (x86)"),
        os.environ.get("LOCALAPPDATA", ""),
    ]
    for root in roots:
        if root and (Path(root) / "Google" / "Chrome" / "Application" / "chrome.exe").is_file():
            return True
    try:
        import winreg
    except ImportError:
        return False
    for hive in (winreg.HKEY_CURRENT_USER, winreg.HKEY_LOCAL_MACHINE):
        try:
            with winreg.OpenKey(hive, r"SOFTWARE\Microsoft\Windows\CurrentVersion\App Paths\chrome.exe"):
                return True
        except OSError:
            continue
    return False


async def _wait_for_brand_channel(page) -> str:
    loop = asyncio.get_running_loop()
    while True:
        await loop.run_in_executor(None, sys.stdin.readline)
        try:
            studio_url = page.url
        except Exception as exc:
            raise SystemExit(f"Studio page is gone: {exc}") from exc
        if channel_base_url(studio_url):
            print(f"Brand Channel page: {channel_base_url(studio_url)}")
            return studio_url
        print(f"Current page: {studio_url}")
        print("Switch to the Brand Channel until the address contains /channel/UC..., then press Enter again.")


async def _launch_login_context(playwright, settings, profile):
    options = persistent_context_options(settings, profile, headless=False)
    if os.name != "nt":
        return await playwright.chromium.launch_persistent_context(**options)
    options["executable_path"] = None
    if _windows_chrome_installed():
        options["channel"] = "chrome"
        print("Opening Google Chrome for this login.")
    else:
        print("Google Chrome is not installed. Opening the bundled Chromium instead.")
    return await playwright.chromium.launch_persistent_context(**options)


def _channel_ids(settings) -> list[str]:
    try:
        ids = [channel.id for channel in settings.load_channels()]
    except Exception:
        ids = []
    if ids:
        return ids
    root = settings.profiles_dir
    if not root.is_dir():
        return []
    return sorted(
        path.name
        for path in root.iterdir()
        if path.is_dir() and not path.name.startswith(".") and CHANNEL_ID_RE.fullmatch(path.name)
    )


def _seed_path(settings, channel_id: str) -> Path | None:
    if not channel_id:
        return None
    if not CHANNEL_ID_RE.fullmatch(channel_id):
        raise SystemExit("Seed channel id must use letters, numbers, underscore, or hyphen.")
    path = settings.profiles_dir / channel_id / "storage_state.json"
    if not path.is_file():
        raise SystemExit(f"No storage_state.json in profiles/{channel_id}. Log that channel in first.")
    return path


def _first_seed(settings, channel_ids: list[str]) -> Path | None:
    for channel_id in channel_ids:
        path = settings.profiles_dir / channel_id / "storage_state.json"
        if path.is_file():
            return path
    return None


async def _login_all(seed_from: str) -> None:
    settings = get_settings()
    setup_logging(settings)
    channel_ids = _channel_ids(settings)
    if not channel_ids:
        raise SystemExit("No channels in channels.json or profiles/.")
    seed = _seed_path(settings, seed_from) if seed_from else _first_seed(settings, channel_ids)
    print(f"Logging in {len(channel_ids)} channels, one at a time.")
    if seed is not None:
        print(f"Later channels reuse the Google sign-in from {seed.parent.name}.")
    for index, channel_id in enumerate(channel_ids, start=1):
        print(f"\n[{index}/{len(channel_ids)}] {channel_id}")
        await _login(channel_id, seed)
        fresh = settings.profiles_dir / channel_id / "storage_state.json"
        if fresh.is_file():
            seed = fresh


def main() -> None:
    parser = argparse.ArgumentParser(description="Save a YouTube Studio browser profile for one channel.")
    parser.add_argument("--channel", help="Channel id, for example ichikiwier_id")
    parser.add_argument("--all", action="store_true", help="Log in every channel from channels.json, one after another")
    parser.add_argument(
        "--seed-from",
        default="",
        help="Channel id whose storage_state.json signs the next profile in",
    )
    args = parser.parse_args()
    if args.all == bool(args.channel):
        raise SystemExit("Pass either --channel CHANNEL or --all.")
    if args.channel:
        if not CHANNEL_ID_RE.fullmatch(args.channel):
            raise SystemExit("Channel id must use letters, numbers, underscore, or hyphen.")
        settings = get_settings()
        seed = _seed_path(settings, args.seed_from) if args.seed_from else None
        asyncio.run(_login(args.channel, seed))
        return
    asyncio.run(_login_all(args.seed_from))


if __name__ == "__main__":
    main()
