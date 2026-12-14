#!/usr/bin/env python3
"""Authorize one Brand Channel for the YouTube Data API and save its token.

Examples:
    python scripts/auth_youtube_api.py --channel ichikiwier_id
    python scripts/auth_youtube_api.py --all
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.config import CHANNEL_ID_RE, get_settings, setup_logging
from uploaders.youtube_api import YOUTUBE_SCOPES, client_secret_path, save_youtube_token


def _secret_or_exit(settings, profile: Path, channel_id: str) -> Path:
    secret = client_secret_path(profile, settings)
    if secret is None:
        raise SystemExit(
            f"No OAuth client file for {channel_id}. "
            "Put it at config/client_secret.json or "
            f"profiles/{channel_id}/client_secret.json."
        )
    return secret


def _authorize(channel_id: str) -> None:
    settings = get_settings()
    setup_logging(settings)
    settings.ensure_dirs()
    profile = settings.profiles_dir / channel_id
    profile.mkdir(parents=True, exist_ok=True)
    secret = _secret_or_exit(settings, profile, channel_id)
    try:
        from googleapiclient.discovery import build
        from google_auth_oauthlib.flow import InstalledAppFlow
    except ImportError as exc:
        raise SystemExit(
            "google-api-python-client is not installed. Run: pip install -r requirements.txt"
        ) from exc

    print(f"Opening a browser to authorize {channel_id}.")
    print("Sign in, choose this Brand Channel, then allow the upload permission.")
    flow = InstalledAppFlow.from_client_secrets_file(str(secret), scopes=list(YOUTUBE_SCOPES))
    credentials = flow.run_local_server(port=0, prompt="select_account consent", access_type="offline")
    youtube = build("youtube", "v3", credentials=credentials, cache_discovery=False)
    response = youtube.channels().list(part="snippet", mine=True).execute()
    items = response.get("items") or []
    if items:
        snippet = items[0].get("snippet") or {}
        print(f"Authorized YouTube channel: {snippet.get('title') or '(untitled)'} ({items[0].get('id')})")
    else:
        print("Signed in, but YouTube did not return a channel for this account.")
    destination = profile / "youtube_token.json"
    save_youtube_token(destination, credentials)
    print(f"Saved {destination}")
    print(f"Copy profiles/{channel_id}/youtube_token.json to the Pi before the next scheduled upload.")


def _enabled_channel_ids(settings) -> list[str]:
    return [channel.id for channel in settings.load_channels() if channel.enabled]


def main() -> None:
    parser = argparse.ArgumentParser(description="Save a YouTube Data API token for one channel.")
    parser.add_argument("--channel", help="Channel id, for example ichikiwier_id")
    parser.add_argument("--all", action="store_true", help="Authorize every enabled channel, one after another")
    args = parser.parse_args()
    if args.all == bool(args.channel):
        raise SystemExit("Pass either --channel CHANNEL or --all.")
    if args.channel:
        if not CHANNEL_ID_RE.fullmatch(args.channel):
            raise SystemExit("Channel id must use letters, numbers, underscore, or hyphen.")
        _authorize(args.channel)
        return
    settings = get_settings()
    setup_logging(settings)
    channel_ids = _enabled_channel_ids(settings)
    if not channel_ids:
        raise SystemExit("No enabled channels in channels.json.")
    print(f"Authorizing {len(channel_ids)} enabled channels, one at a time.")
    for index, channel_id in enumerate(channel_ids, start=1):
        print(f"\n[{index}/{len(channel_ids)}] {channel_id}")
        _authorize(channel_id)


if __name__ == "__main__":
    main()
