"""Upload one Short through YouTube Studio with a persistent Chromium profile."""

from __future__ import annotations

import asyncio
import gc
import json
import os
import platform
import re
import time
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

from loguru import logger

from core.config import ChannelConfig, Settings, get_settings, is_inside
from core.database import parse_tags
from core.queue_scanner import (
    _clean_stem,
    align_description,
    coerce_metadata,
    read_sidecar,
)
from uploaders.base import (
    BaseUploader,
    ContentBlockedError,
    DailyLimitReachedError,
    SessionExpiredError,
    UploadStepError,
    clear_profile_locks,
    persistent_context_options,
    profile_is_ready,
)

VISIBILITY = {
    "public": "PUBLIC",
    "unlisted": "UNLISTED",
    "private": "PRIVATE",
}
_DISMISS_RE = re.compile(r"^(Close|Dismiss|Got it|Continue|Tutup|Mengerti|Lanjutkan)$", re.I)
_OVERLAY_DISMISS_RE = re.compile(
    r"^(Close|Dismiss|Got it|Not now|No thanks|Skip|Tutup|Mengerti|Nanti|Lain kali|Lewati)$",
    re.I,
)
_OVERLAY_ROOTS = (
    "ytcp-feature-discovery, "
    "ytcp-uploads-reuse-details-selection-dialog, "
    "ytcp-dialog, "
    "tp-yt-paper-dialog"
)
_CREATE_RE = re.compile(r"^(Create|Buat)$", re.I)
_UPLOAD_ITEM_RE = re.compile(r"Upload videos?|Unggah video", re.I)
_FILE_BUTTON_RE = re.compile(r"Select files|Pilih file", re.I)
_DESKTOP_CHROME_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
)
_FILE_INPUT = "ytcp-uploads-file-picker input[type='file'], input[type='file']"
_LIMIT_RE = re.compile(r"daily upload limit reached|batas upload harian tercapai", re.I)
_TITLE_BOX = "ytcp-uploads-dialog #title-textarea #textbox"
_DESCRIPTION_BOX = "ytcp-uploads-dialog #description-textarea #textbox"


async def prepare_upload_metadata(path: Path, video: dict, channel: ChannelConfig) -> dict:
    """Build the title, description, tags, and privacy shared by Studio and the Data API."""
    _state, sidecar = await read_sidecar(path.with_suffix(".json"))
    merged = coerce_metadata(sidecar, filename=video["filename"], channel=channel)
    merged["title"] = (
        _clean_stem(str(video.get("title") or merged["title"] or path.name)) or merged["title"]
    )[:100]
    description = str(video.get("description") or merged["description"] or "").strip()
    merged["description"] = align_description(description, merged["title"], channel, merged["tags"])
    merged["privacy"] = video.get("privacy") or merged["privacy"]
    tags = parse_tags(video.get("tags_json"))
    bare = [item.lstrip("#").strip() for item in tags if item.strip()]
    if bare and [item.lower() for item in bare] != ["shorts"]:
        merged["tags"] = bare
    merged["tags"] = _limit_tags(merged["tags"])
    if merged["privacy"] not in VISIBILITY:
        merged["privacy"] = "public"
    return merged


class YouTubeShortsUploader(BaseUploader):
    platform = "youtube_shorts"

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()

    async def upload(self, video: dict, channel: ChannelConfig, profile_dir: Path) -> str:
        path = Path(video["filepath"])
        self._check_inputs(path, channel, profile_dir)
        metadata = await self._metadata(path, video, channel)
        clear_profile_locks(profile_dir)
        try:
            from playwright.async_api import async_playwright
        except ImportError as exc:
            raise UploadStepError(
                "browser",
                "playwright is not installed. Run: python -m playwright install chromium",
            ) from exc

        step = "launch"
        async with async_playwright() as playwright:
            launch_options = persistent_context_options(
                self.settings,
                profile_dir,
                headless=self.settings.headless,
            )
            launch_options["user_agent"] = _DESKTOP_CHROME_UA
            launch_options["ignore_default_args"] = ["--enable-automation"]
            launch_options["args"] = [
                "--no-sandbox",
                "--disable-dev-shm-usage",
                "--disable-gpu",
                "--disable-software-rasterizer",
                "--disable-extensions",
                "--disable-background-networking",
                "--disable-sync",
                "--metrics-recording-only",
                "--no-first-run",
                "--renderer-process-limit=2",
                "--disable-blink-features=AutomationControlled",
            ]
            launch_options["viewport"] = {"width": 1280, "height": 800}
            context = await playwright.chromium.launch_persistent_context(**launch_options)
            context.set_default_timeout(60_000)
            await context.add_init_script(
                "Object.defineProperty(navigator, 'webdriver', {get: () => undefined})"
            )
            await _apply_portable_session(context, profile_dir)
            page = context.pages[0] if context.pages else await context.new_page()
            for extra in list(context.pages)[1:]:
                await _safe_close(extra, "page")
            try:
                step = "open-studio"
                upload_url = brand_upload_url(profile_dir)
                logger.info("Opening Brand Channel upload page {}", upload_url)
                await self._open_studio_page(page, upload_url)
                await self._wait_studio_ready(page)
                await self._raise_if_login(page, channel)
                await self._dismiss_studio_overlays(page)

                step = "open-upload"
                if not await self._ensure_upload_dialog(page):
                    raise UploadStepError("open-upload", "YouTube Studio upload dialog did not open")

                step = "choose-file"
                await self._choose_file(page, path)
                logger.info("Uploading {} to YouTube Studio", path.name)

                step = "metadata"
                await self._fill_metadata(page, metadata)

                step = "wizard"
                await self._advance_to_visibility(page)

                step = "visibility"
                publish_at = _parse_publish_at(video.get("publish_at"))
                if publish_at is not None:
                    await self._apply_schedule(page, publish_at)
                else:
                    await self._choose_visibility(page, metadata["privacy"])

                step = "processing"
                await self._wait_until_publishable(page)

                step = "publish"
                video_id = await self._capture_video_id(page)
                await self._publish(page)
                self._raise_if_blocked(await self._body_text(page))
                video_id = await self._capture_video_id(page) or video_id
                url = await self._verify_not_draft(page, profile_dir, metadata["title"], video_id)
                logger.info("YouTube URL for {}: {}", path.name, url)
                return url
            except DailyLimitReachedError:
                raise
            except ContentBlockedError:
                await self._screenshot(page, channel.id, step)
                raise
            except SessionExpiredError:
                await self._screenshot(page, channel.id, step)
                raise
            except UploadStepError:
                await self._screenshot(page, channel.id, step)
                raise
            except Exception as exc:
                await self._screenshot(page, channel.id, step)
                raise UploadStepError(step, str(exc)) from exc
            finally:
                try:
                    await persist_storage_state(context, page, profile_dir)
                except Exception as exc:
                    logger.debug("Ignored storage persist error: {}", exc)
                await _safe_close(context, "context")
                gc.collect()

    def _check_inputs(self, path: Path, channel: ChannelConfig, profile_dir: Path) -> None:
        if not path.is_file():
            raise UploadStepError("prepare", f"Video file does not exist: {path}")
        channel_queue = self.settings.queue_dir / channel.id
        if path.parent.name != channel.id or not is_inside(path, channel_queue):
            raise UploadStepError(
                "prepare",
                f"Refusing to upload a file that is not inside queue/{channel.id}",
            )
        expected_profile = self.settings.profiles_dir / channel.id
        if profile_dir.resolve() != expected_profile.resolve():
            raise UploadStepError(
                "prepare",
                f"Refusing to use a browser profile other than profiles/{channel.id}",
            )
        if not profile_dir.exists() or not profile_is_ready(profile_dir):
            raise UploadStepError(
                "prepare",
                f"Browser profile is missing for {channel.id}. "
                f"Run: python scripts/login_profile.py --channel {channel.id}",
            )

    async def _metadata(self, path: Path, video: dict, channel: ChannelConfig) -> dict:
        return await prepare_upload_metadata(path, video, channel)

    async def _raise_if_login(self, page, channel: ChannelConfig) -> None:
        """Wait out Google's passive SSO redirect. Pause only for a real sign-in screen."""
        if _on_studio(page) and not _looks_like_login(page):
            return
        logger.info("Waiting for Studio to finish signing in for {}", channel.id)
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            if _on_studio(page) and not _looks_like_login(page):
                logger.info("Studio session is ready for {}", channel.id)
                return
            if await _interactive_login_visible(page):
                raise _session_expired(channel)
            await page.wait_for_timeout(1000)
        if _on_studio(page) and not _looks_like_login(page):
            logger.info("Studio session is ready for {}", channel.id)
            return
        if await _interactive_login_visible(page) or _looks_like_login(page):
            raise _session_expired(channel)
        raise UploadStepError(
            "open-studio",
            f"YouTube Studio did not finish loading for {channel.id}. The channel was not paused.",
        )

    async def _open_studio_page(self, page, upload_url: str) -> None:
        await page.goto(upload_url, wait_until="domcontentloaded", timeout=90_000)
        await self._bypass_browser_warning(page)
        if "/videos/upload" in upload_url and "/videos/upload" not in page.url.split("?", 1)[0]:
            logger.info("Studio left the upload URL after the browser warning; opening it again")
            await page.goto(upload_url, wait_until="domcontentloaded", timeout=90_000)
            await self._bypass_browser_warning(page)

    async def _bypass_browser_warning(self, page) -> None:
        """Leave YouTube's unsupported-browser wall if headless Chromium was detected."""
        candidates = (
            page.get_by_text("SKIP TO YOUTUBE STUDIO", exact=False),
            page.get_by_text("LEWATI KE YOUTUBE STUDIO", exact=False),
            page.locator(
                "a:has-text('SKIP TO YOUTUBE STUDIO'), button:has-text('SKIP TO YOUTUBE STUDIO'), "
                "a:has-text('LEWATI KE YOUTUBE STUDIO'), button:has-text('LEWATI KE YOUTUBE STUDIO')"
            ),
        )
        target = None
        for locator in candidates:
            try:
                node = locator.first
                if await node.count() and await node.is_visible():
                    target = node
                    break
            except Exception:
                continue
        if target is None:
            return
        logger.warning("Skipped the unsupported-browser interstitial (Improve your experience)")
        try:
            await target.click(timeout=5_000)
        except Exception as exc:
            logger.warning("Could not click SKIP TO YOUTUBE STUDIO: {}", exc)
            return
        try:
            await page.wait_for_load_state("domcontentloaded", timeout=30_000)
        except Exception:
            pass
        try:
            await page.locator("ytcp-app").first.wait_for(state="attached", timeout=45_000)
        except Exception:
            logger.info("ytcp-app was not attached after skipping the browser warning")

    async def _wait_studio_ready(self, page) -> None:
        app_seen = False
        try:
            await page.locator("ytcp-app").first.wait_for(state="attached", timeout=45_000)
            app_seen = True
        except Exception:
            logger.info("ytcp-app was not attached; waiting for network idle")
        if not app_seen:
            try:
                await page.wait_for_load_state("networkidle", timeout=20_000)
            except Exception:
                logger.warning("Studio did not finish loading")
        await page.wait_for_timeout(1500)

    async def _dismiss_studio_overlays(self, page) -> None:
        """Close welcome dialogs without closing the upload dialog."""
        buttons = page.get_by_role("button", name=_DISMISS_RE)
        for _ in range(4):
            clicked = False
            try:
                button_count = await buttons.count()
            except Exception:
                return
            for index in range(min(button_count, 6)):
                button = buttons.nth(index)
                try:
                    if not await button.is_visible():
                        continue
                    inside_upload = await button.evaluate(
                        "(el) => !!el.closest('ytcp-uploads-dialog, ytcp-uploads-file-picker')"
                    )
                    if inside_upload:
                        continue
                    await button.click(timeout=2_000)
                    clicked = True
                    await page.wait_for_timeout(400)
                    break
                except Exception:
                    continue
            if clicked:
                continue
            try:
                upload = page.locator("ytcp-uploads-dialog").first
                if await upload.count():
                    return
            except Exception:
                return
            try:
                backdrop = page.locator("tp-yt-iron-overlay-backdrop.opened").first
                if not await backdrop.count() or not await backdrop.is_visible():
                    return
                await page.keyboard.press("Escape")
                await page.wait_for_timeout(400)
            except Exception:
                return

    async def _ensure_upload_dialog(self, page) -> bool:
        try:
            await page.locator(
                "ytcp-uploads-dialog, ytcp-uploads-file-picker, input[type='file']"
            ).first.wait_for(state="attached", timeout=15_000)
        except Exception:
            logger.info("Upload surface was not attached within 15s of the direct URL")
        if await self._upload_dialog_open(page):
            return True
        for attempt in range(1, 4):
            await self._dismiss_studio_overlays(page)
            if await self._upload_dialog_open(page) or await self._upload_surface_present(page):
                return True
            logger.info("Upload dialog missing at {} (attempt {}/3)", page.url, attempt)
            if await self._click_create_upload(page):
                return True
        return await self._upload_dialog_open(page) or await self._upload_surface_present(page)

    async def _upload_dialog_open(self, page) -> bool:
        try:
            return await page.locator("ytcp-uploads-dialog").count() > 0
        except Exception:
            return False

    async def _upload_surface_present(self, page) -> bool:
        try:
            await page.locator(_FILE_INPUT).first.wait_for(state="attached", timeout=2_000)
            return True
        except Exception:
            return False

    async def _click_create_upload(self, page) -> bool:
        try:
            if await page.locator("ytcp-uploads-dialog").count():
                logger.info("Upload dialog is already open; not clicking Create")
                return True
            backdrop = page.locator("tp-yt-iron-overlay-backdrop.opened").first
            if await backdrop.count() and await backdrop.is_visible():
                logger.info("An overlay backdrop is open; not clicking Create behind it")
                return False
        except Exception:
            pass
        try:
            create = page.locator("#upload-icon").first
            try:
                await create.wait_for(state="visible", timeout=4_000)
            except Exception:
                create = page.locator("#create-icon").first
                try:
                    await create.wait_for(state="visible", timeout=8_000)
                except Exception:
                    create = page.get_by_role("button", name=_CREATE_RE).first
                    await create.wait_for(state="visible", timeout=8_000)
            await create.click()
            await page.wait_for_timeout(1500)
            named = page.locator("tp-yt-paper-item, ytcp-text-menu-item").filter(
                has_text=_UPLOAD_ITEM_RE
            ).first
            item = page.locator("#text-item-0").first
            try:
                await named.wait_for(state="visible", timeout=8_000)
                await named.click()
            except Exception:
                await item.wait_for(state="visible", timeout=8_000)
                await item.click()
            try:
                await page.locator("ytcp-uploads-dialog, ytcp-uploads-file-picker").first.wait_for(
                    state="attached",
                    timeout=12_000,
                )
            except Exception:
                return False
            return True
        except Exception as exc:
            logger.warning("Create → Upload videos was not clickable: {}", exc)
            return False

    async def _choose_file(self, page, video_path: Path) -> None:
        file_input = page.locator(_FILE_INPUT).first
        try:
            await file_input.wait_for(state="attached", timeout=10_000)
            await file_input.set_input_files(str(video_path))
            await _check_upload_blockers(page)
            return
        except DailyLimitReachedError:
            raise
        except Exception as exc:
            logger.warning("Hidden file input was not attached ({}); opening Select files", exc)
        button = page.locator("#select-files-button").first
        if not await button.count():
            button = page.locator("ytcp-uploads-file-picker").get_by_role("button", name=_FILE_BUTTON_RE).first
        if not await button.count():
            raise UploadStepError("choose-file", "Could not attach the video file: Select files button was not found")
        try:
            async with page.expect_file_chooser(timeout=15_000) as fc_info:
                await button.click(timeout=5_000)
            await (await fc_info.value).set_files(str(video_path))
            await _check_upload_blockers(page)
        except DailyLimitReachedError:
            raise
        except Exception as exc:
            raise UploadStepError("choose-file", f"Could not attach the video file: {exc}") from exc

    async def _fill_metadata(self, page, metadata: dict) -> None:
        await _check_upload_blockers(page)
        await _clear_all_scrims(page)
        await _assert_upload_dialog_open(page, "metadata")
        title = await self._wait_dialog_field(page, _TITLE_BOX, "Title field did not appear")
        await _replace_text(page, title, metadata["title"])
        await _assert_upload_dialog_open(page, "metadata")
        description = await self._wait_dialog_field(page, _DESCRIPTION_BOX, "Description field did not appear")
        await _replace_text(page, description, metadata["description"])
        await _check_upload_blockers(page)
        await self._set_audience(page, made_for_kids=bool(metadata["made_for_kids"]))
        await self._set_tags(page, metadata["tags"])

    async def _wait_dialog_field(self, page, selector: str, missing: str):
        """Poll the upload dialog so a daily-limit banner fails in about a second."""
        box = page.locator(selector).first
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            await _check_upload_blockers(page)
            try:
                if await box.count() and await box.is_visible():
                    return box
            except DailyLimitReachedError:
                raise
            except Exception:
                pass
            await page.wait_for_timeout(1200)
        await _check_upload_blockers(page)
        raise UploadStepError("metadata", missing)

    async def _set_audience(self, page, *, made_for_kids: bool) -> None:
        name = "VIDEO_MADE_FOR_KIDS_MFK" if made_for_kids else "VIDEO_MADE_FOR_KIDS_NOT_MFK"
        radio = page.locator(f"tp-yt-paper-radio-button[name='{name}']").first
        try:
            await radio.wait_for(state="attached", timeout=8_000)
            await _safe_click(page, radio, timeout=8_000)
        except DailyLimitReachedError:
            raise
        except Exception:
            logger.warning("Audience radio {} was not clickable; trying the label", name)
        if not await _is_checked(radio):
            pattern = _FOR_KIDS_RE if made_for_kids else _NOT_FOR_KIDS_RE
            label = page.get_by_text(pattern).first
            await _safe_click(page, label, timeout=8_000)
        if not await _is_checked(radio):
            raise UploadStepError("metadata", "Audience was not selected")

    async def _set_tags(self, page, tags: list[str]) -> None:
        if not tags:
            return
        try:
            box = page.locator("#tags-container input, #tags-container #text-input").first
            if not await box.count() or not await box.is_visible():
                toggle = page.locator("ytcp-video-metadata-editor #toggle-button, #toggle-button").first
                if await toggle.count():
                    await _safe_click(page, toggle, timeout=5_000)
            await box.wait_for(state="visible", timeout=8_000)
            for tag in tags:
                await _safe_click(page, box)
                await box.fill(tag)
                await box.press("Enter")
        except DailyLimitReachedError:
            raise
        except Exception as exc:
            logger.warning("Could not set optional tags ({}); continuing upload", exc)

    async def _advance_to_visibility(self, page) -> None:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            await _check_upload_blockers(page)
            if await self._visibility_visible(page):
                return
            button = page.locator("ytcp-uploads-dialog #next-button").locator("visible=true").first
            ready = False
            try:
                if await button.count() and await button.is_visible():
                    ready = bool(await button.evaluate(
                        """(el) => !el.hasAttribute('hidden')
                            && el.getAttribute('aria-disabled') !== 'true'
                            && !el.hasAttribute('disabled')""",
                        timeout=2_000,
                    ))
            except Exception:
                ready = False
            if ready:
                await _safe_click(page, button, timeout=4_000)
                await page.wait_for_timeout(800)
                continue
            await page.wait_for_timeout(1200)
        await _check_upload_blockers(page)
        if not await self._visibility_visible(page):
            raise UploadStepError("wizard", "Visibility step did not appear")

    async def _visibility_visible(self, page) -> bool:
        try:
            panel = page.locator("ytcp-video-visibility-select").first
            return bool(await panel.count()) and await panel.is_visible()
        except Exception:
            return False

    async def _apply_schedule(self, page, publish_at: datetime) -> None:
        publish_at = _schedule_ahead(publish_at)
        await self._expand_schedule(page)
        await self._pick_schedule_date(page, publish_at)
        await self._pick_schedule_time(page, publish_at)
        logger.info("Scheduled YouTube publish for {}", publish_at.isoformat(timespec="minutes"))

    async def _expand_schedule(self, page) -> None:
        panel = page.locator("ytcp-video-visibility-select")
        radio = panel.locator("tp-yt-paper-radio-button[name='SCHEDULE']").first
        if not await _has_locator(radio):
            radio = page.locator("#schedule-radio-button").first
        label = panel.get_by_text(_SCHEDULE_RE).first
        target = radio if await _has_locator(radio) else label
        await _click_locator(target)
        await page.wait_for_timeout(500)
        if not await _schedule_section_ready(page, radio):
            for extra in (
                radio.locator("#radioContainer").first,
                radio.locator("#offRadio").first,
                panel.locator("#second-container").first,
                label,
            ):
                if await _schedule_section_ready(page, radio):
                    break
                if await _has_locator(extra):
                    await _click_locator(extra)
                    await page.wait_for_timeout(500)
        if not await self._datepicker_trigger_visible(page):
            try:
                await _visible_datepicker(page).wait_for(state="visible", timeout=8_000)
            except Exception as exc:
                raise UploadStepError("schedule", "Schedule section did not show the date field") from exc
        if await _has_locator(radio) and not await _is_checked(radio):
            raise UploadStepError("schedule", "Schedule was not selected")

    async def _datepicker_trigger_visible(self, page) -> bool:
        try:
            trigger = _visible_datepicker(page)
            return bool(await trigger.count()) and await trigger.is_visible()
        except Exception:
            return False

    async def _pick_schedule_date(self, page, publish_at: datetime) -> None:
        trigger = _visible_datepicker(page)
        await trigger.wait_for(state="visible", timeout=8_000)
        await _click_locator(trigger)
        popup = page.locator(_DATE_POPUP_SELECTOR).first
        try:
            await popup.wait_for(state="visible", timeout=8_000)
        except Exception as exc:
            raise UploadStepError("schedule", "Date dropdown did not open") from exc
        field = page.locator(
            "ytcp-date-picker input:visible, "
            "tp-yt-iron-dropdown:visible input, "
            "#second-container #datepicker-trigger input:visible"
        ).first
        if await _has_locator(field):
            await _fill_date_field(page, field, publish_at)
            return
        day = str(publish_at.day)
        cells = page.locator(
            "tp-yt-iron-dropdown:visible .calendar .day, "
            "tp-yt-iron-dropdown:visible .day, "
            "ytcp-date-picker .calendar .day"
        ).locator("visible=true")
        count = await cells.count()
        for index in range(count):
            cell = cells.nth(index)
            text = " ".join((await cell.inner_text()).split())
            if text == day:
                await _safe_click(page, cell)
                await page.keyboard.press("Enter")
                await _close_datepicker_backdrop(page)
                return
        await _close_datepicker_backdrop(page)
        raise UploadStepError("schedule", f"Could not select {publish_at.date()} on the YouTube calendar")

    async def _pick_schedule_time(self, page, publish_at: datetime) -> None:
        await _close_datepicker_backdrop(page)
        field = page.locator(
            "#second-container #time-of-day-container input, #time-of-day-container input"
        ).locator("visible=true").first
        if not await _has_locator(field):
            field = page.locator(
                "#second-container ytcp-time-of-day-picker input, #second-container #time-of-day-trigger input"
            ).locator("visible=true").first
        if not await _has_locator(field):
            raise UploadStepError("schedule", "Could not find the YouTube publish time field")
        await _commit_schedule_time(page, field, publish_at)
        if not await _wait_done_enabled(page, 5_000):
            logger.warning("Schedule time was set but #done-button was still disabled")

    async def _confirm_publish_anyway(self, page) -> bool:
        """Accept Checks-still-running. Closing that dialog saves the video as a draft."""
        dialog = page.locator("ytcp-confirmation-dialog, tp-yt-paper-dialog, ytcp-dialog")
        selectors = (
            "ytcp-confirmation-dialog #confirm-button",
            "tp-yt-paper-dialog #confirm-button",
            "ytcp-dialog #confirm-button",
            "#confirm-button",
        )
        for selector in selectors:
            button = page.locator(selector).locator("visible=true").first
            try:
                if not await button.count() or not await button.is_visible():
                    continue
                label = " ".join((await button.inner_text()).split())
                if _CANCEL_RE.search(label):
                    continue
                await _safe_click(page, button, timeout=5_000)
                logger.info("Confirmed Schedule anyway on the content-check dialog")
                return True
            except Exception:
                continue
        label = dialog.get_by_role("button", name=_ANYWAY_RE).locator("visible=true").first
        try:
            if await label.count() and await label.is_visible():
                await _safe_click(page, label, timeout=5_000)
                logger.info("Confirmed Schedule anyway on the content-check dialog")
                return True
        except Exception:
            return False
        text = dialog.get_by_text(_ANYWAY_RE).locator("visible=true").first
        try:
            if await text.count() and await text.is_visible():
                await _safe_click(page, text, timeout=5_000)
                logger.info("Confirmed Schedule anyway on the content-check dialog")
                return True
        except Exception:
            return False
        return False

    async def _body_text(self, page) -> str:
        try:
            text = await page.evaluate("() => document.body ? document.body.innerText : ''")
        except Exception:
            return ""
        return text if isinstance(text, str) else ""

    def _raise_if_blocked(self, text: str) -> None:
        if _REVIEW_RE.search(text) and not _BLOCK_RE.search(text):
            return
        match = _BLOCK_RE.search(text)
        if match:
            raise ContentBlockedError(f"YouTube blocked this video: {match.group(0)}")

    async def _choose_visibility(self, page, privacy: str) -> None:
        name = VISIBILITY[privacy]
        radio = page.locator(f"tp-yt-paper-radio-button[name='{name}']").first
        try:
            await radio.wait_for(state="attached", timeout=20_000)
            await _safe_click(page, radio, timeout=8_000)
        except Exception:
            logger.warning("Visibility radio {} was not clickable; trying the label", name)
        if not await _is_checked(radio):
            label = page.locator("ytcp-video-visibility-select").get_by_text(_VISIBILITY_RE[name]).first
            await _safe_click(page, label, timeout=8_000)
        if not await _is_checked(radio):
            raise UploadStepError("visibility", f"{privacy} was not selected")

    async def _wait_until_publishable(self, page) -> None:
        deadline = time.monotonic() + self.settings.upload_timeout_seconds
        last_log = 0.0
        phase_started: float | None = None
        while time.monotonic() < deadline:
            state = await page.evaluate(_PROGRESS_JS)
            if not isinstance(state, dict):
                await asyncio.sleep(2)
                continue
            now = time.monotonic()
            if now - last_log > 30:
                logger.info("YouTube progress: {}", (state.get("text") or "")[:240].replace("\n", " "))
                last_log = now
            if state.get("uploading") or not state.get("ready"):
                await asyncio.sleep(2)
                continue
            if phase_started is None:
                phase_started = now
            text = (state.get("text") or "").lower()
            background = any(word in text for word in ("continue", "dilanjutkan", "background", "latar"))
            settled = bool(state.get("settled")) or background
            if not settled and now < phase_started + 180:
                await asyncio.sleep(2)
                continue
            if state.get("publishable"):
                if not settled:
                    logger.info("Publishing while YouTube finishes processing in the background")
                return
            await asyncio.sleep(2)
        raise UploadStepError("processing", "Timed out waiting for YouTube upload processing")

    async def _wait_for_upload_transfer(self, page) -> None:
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            state = await page.evaluate(_PROGRESS_JS)
            if not isinstance(state, dict):
                await asyncio.sleep(2)
                continue
            text = (state.get("text") or "").lower()
            if state.get("uploading") or re.search(r"uploading|mengupload|mengunggah", text):
                await asyncio.sleep(2)
                continue
            return
        raise UploadStepError("publish", "Timed out waiting for the video file to finish uploading")

    async def _publish(self, page) -> None:
        """Click Schedule/Publish and confirm checks. Dialog closure is not success."""
        await self._wait_for_upload_transfer(page)
        button = page.locator("#done-button").locator("visible=true").first
        try:
            await button.wait_for(state="visible", timeout=15_000)
            await self._wait_enabled(page, "#done-button")
        except Exception as exc:
            await self._save_publish_debug(page)
            raise UploadStepError("publish", "Done button was not enabled") from exc
        if not await page.evaluate(_ENABLED_JS, "#done-button"):
            await self._save_publish_debug(page)
            raise UploadStepError("publish", "Done button was not enabled")
        await _safe_click(page, button, timeout=8_000)
        await self._accept_check_dialogs(page)
        await self._close_upload_dialogs(page)

    async def _accept_check_dialogs(self, page) -> None:
        """Confirm up to two 'checks still running' dialogs. Never dismiss them."""
        for _ in range(2):
            found = False
            deadline = time.monotonic() + 6
            while time.monotonic() < deadline:
                if await self._confirm_publish_anyway(page):
                    found = True
                    break
                await asyncio.sleep(0.4)
            if not found:
                return
            await page.wait_for_timeout(500)

    async def _close_upload_dialogs(self, page) -> None:
        dialog = page.locator("ytcp-uploads-dialog").first
        try:
            if await dialog.count():
                await dialog.wait_for(state="hidden", timeout=20_000)
        except Exception:
            logger.info("Upload dialog was still open after Schedule")
        share = page.locator("ytcp-video-share-dialog").locator("visible=true").first
        try:
            if await share.count() and await share.is_visible():
                close = page.locator("ytcp-video-share-dialog #close-button").locator("visible=true").first
                if await close.count():
                    await _safe_click(page, close, timeout=5_000)
        except Exception:
            logger.info("Share dialog stayed open")

    async def _capture_video_id(self, page) -> str:
        found = _youtube_id(await self._extract_url(page))
        if found:
            return found
        links = page.locator("a[href*='/video/'], a[href*='youtu.be/'], a[href*='youtube.com/shorts/']")
        try:
            count = min(await links.count(), 8)
        except Exception:
            return ""
        for index in range(count):
            try:
                href = await links.nth(index).get_attribute("href") or ""
            except Exception:
                continue
            found = _youtube_id(href)
            if found:
                return found
        return _youtube_id(page.url)

    async def _verify_not_draft(self, page, profile_dir: Path, title: str, video_id: str) -> str:
        """Read this video's own visibility. A missing Shorts row is not a Draft."""
        if video_id:
            verdict = await self._visibility_on_edit_page(page, video_id)
            if verdict == "live":
                return f"https://youtube.com/shorts/{video_id}"
            if verdict == "draft":
                await self._save_draft_debug(page, video_id)
                raise UploadStepError("publish", _DRAFT_FAIL)
        return await self._visibility_on_shorts_tab(page, profile_dir, title, video_id)

    async def _visibility_on_edit_page(self, page, video_id: str) -> str:
        url = f"https://studio.youtube.com/video/{video_id}/edit"
        try:
            await page.goto(url, wait_until="domcontentloaded", timeout=45_000)
        except Exception:
            logger.info("Could not open the video edit page for {}", video_id)
            return ""
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            text = await page.evaluate(_EDIT_VISIBILITY_JS)
            verdict = _visibility_verdict(text if isinstance(text, str) else "")
            if verdict:
                logger.info("Studio visibility for {} is {}", video_id, text)
                return verdict
            await asyncio.sleep(1)
        logger.info("Video edit page did not show a visibility summary for {}", video_id)
        return ""

    async def _visibility_on_shorts_tab(self, page, profile_dir: Path, title: str, video_id: str) -> str:
        base = _read_channel_base(profile_dir)
        if not base:
            await self._save_draft_debug(page, video_id)
            raise UploadStepError("publish", _VISIBILITY_TIMEOUT)
        try:
            await page.goto(f"{base}/videos/short", wait_until="domcontentloaded", timeout=45_000)
            await page.locator("ytcp-app, ytcp-video-section-content").first.wait_for(state="attached", timeout=20_000)
        except Exception:
            logger.info("Shorts list did not attach")
        await self._open_shorts_tab(page)
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            info = await page.evaluate(_ROW_VISIBILITY_JS, {"videoId": video_id, "title": title})
            if isinstance(info, dict) and (info.get("visibility") or ""):
                visibility = str(info.get("visibility") or "")
                verdict = _visibility_verdict(visibility)
                if verdict == "draft":
                    await self._save_draft_debug(page, video_id)
                    raise UploadStepError("publish", _DRAFT_FAIL)
                if verdict == "live":
                    found = _youtube_id(str(info.get("href") or "")) or video_id
                    if found:
                        return f"https://youtube.com/shorts/{found}"
                    return f"{base}/videos/short"
            await asyncio.sleep(1)
        await self._save_draft_debug(page, video_id)
        raise UploadStepError("publish", _VISIBILITY_TIMEOUT)

    async def _open_shorts_tab(self, page) -> None:
        tab = page.locator("tp-yt-paper-tab:has-text('Shorts'), #shorts-tab").first
        try:
            if not await tab.count():
                return
            selected = await tab.get_attribute("aria-selected")
            if selected == "true":
                return
            await tab.click(timeout=5_000)
        except Exception:
            logger.info("Shorts tab was not clicked")

    async def _save_draft_debug(self, page, video_id: str) -> None:
        safe = re.sub(r"[^A-Za-z0-9_-]+", "_", video_id or "unknown")
        target = self.settings.data_dir / f"debug_draft_{safe}.png"
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            await page.screenshot(path=str(target), full_page=False)
            logger.error("Saved draft verification screenshot to {}", target)
        except Exception:
            logger.exception("Could not save {}", target)

    async def _save_publish_debug(self, page) -> None:
        target = self.settings.data_dir / "debug_publish_fail.png"
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            await page.screenshot(path=str(target), full_page=False)
            logger.error("Saved publish failure screenshot to {}", target)
        except Exception:
            logger.exception("Could not save {}", target)

    async def _extract_url(self, page) -> str:
        href = ""
        link = page.locator(
            "a[href*='youtu.be/'], a[href*='youtube.com/watch'], a[href*='youtube.com/shorts/']"
        ).first
        if await link.count():
            href = await link.get_attribute("href") or ""
        if href.startswith("http"):
            return href
        match = re.search(r"studio\.youtube\.com/video/([A-Za-z0-9_-]{11})", page.url)
        if match:
            return f"https://youtu.be/{match.group(1)}"
        return ""

    async def _wait_enabled(self, page, selector: str, timeout: int = 60_000) -> None:
        await page.wait_for_function(_ENABLED_JS, arg=selector, timeout=timeout)

    async def _screenshot(self, page, channel_id: str, step: str) -> None:
        safe_channel = re.sub(r"[^A-Za-z0-9._-]+", "_", channel_id or "channel")
        safe_step = re.sub(r"[^A-Za-z0-9._-]+", "_", step or "error")
        target = self.settings.log_dir / f"fail_{safe_channel}_{safe_step}.png"
        saved = target
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            await page.screenshot(path=str(target), full_page=False)
        except Exception:
            saved = None
        url = ""
        title = ""
        try:
            url = page.url
        except Exception:
            pass
        try:
            title = await page.title()
        except Exception:
            pass
        logger.error(
            "Upload failed at step {} for {} (url={} title={} screenshot={})",
            step,
            channel_id,
            url,
            title,
            saved or "unavailable",
        )


async def persist_storage_state(context, page, profile_dir: Path) -> bool:
    """Write rotated Google cookies back to storage_state.json when Studio is still signed in."""
    if not _session_authenticated(page):
        logger.info("Left storage_state.json unchanged because the Google session is signed out")
        return False
    state_path = profile_dir / "storage_state.json"
    tmp = profile_dir / "storage_state.json.tmp"
    try:
        await context.storage_state(path=str(tmp))
        _preserve_studio_url(state_path, tmp)
        os.replace(tmp, state_path)
    except Exception:
        logger.exception("Could not save storage_state.json for {}", profile_dir.name)
        tmp.unlink(missing_ok=True)
        return False
    logger.info("Saved rotated session cookies to {}", state_path)
    return True


def _session_authenticated(page) -> bool:
    try:
        url = page.url or ""
    except Exception:
        return False
    host = urlparse(url).netloc.lower()
    if not host or host.endswith("accounts.google.com") or "servicelogin" in url.lower():
        return False
    return host.endswith("youtube.com") or host.endswith("google.com")


def _preserve_studio_url(previous: Path, fresh: Path) -> None:
    studio = ""
    if previous.is_file():
        try:
            old = json.loads(previous.read_text(encoding="utf-8"))
            if isinstance(old, dict):
                studio = str(old.get("studio_url") or "")
        except (OSError, json.JSONDecodeError):
            studio = ""
    if not channel_base_url(studio):
        return
    try:
        state = json.loads(fresh.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return
    if isinstance(state, dict) and not state.get("studio_url"):
        state["studio_url"] = channel_base_url(studio)
        fresh.write_text(json.dumps(state), encoding="utf-8")


async def seed_context_from_storage(context, state_path: Path) -> int:
    """Copy a saved Google session into a browser context."""
    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Could not read {}: {}", state_path, exc)
        return 0
    if not isinstance(state, dict):
        return 0
    cookies = [_playwright_cookie(item) for item in state.get("cookies") or [] if isinstance(item, dict)]
    cookies = [item for item in cookies if item]
    if cookies:
        await context.add_cookies(cookies)
    origins = [item for item in state.get("origins") or [] if isinstance(item, dict)]
    script = _local_storage_script(origins)
    if script:
        await context.add_init_script(script)
    return len(cookies)


async def _apply_portable_session(context, profile_dir: Path) -> None:
    """Load cookies exported on Windows. Linux cannot decrypt Chrome's DPAPI cookie DB."""
    if platform.system() != "Linux":
        return
    state_path = profile_dir / "storage_state.json"
    if not state_path.is_file():
        logger.warning("No storage_state.json in {}. A Windows Chrome profile will look signed out.", profile_dir)
        return
    try:
        count = await seed_context_from_storage(context, state_path)
    except Exception as exc:
        logger.warning("Could not inject cookies from {}: {}", state_path.name, exc)
        return
    if count:
        logger.info("Injected {} decrypted cookies from {}", count, state_path.name)


def _playwright_cookie(raw: dict) -> dict | None:
    name = str(raw.get("name") or "").strip()
    if not name:
        return None
    cookie: dict = {"name": name, "value": str(raw.get("value") or "")}
    domain = str(raw.get("domain") or "").strip()
    url = str(raw.get("url") or "").strip()
    if domain:
        cookie["domain"] = domain
        cookie["path"] = str(raw.get("path") or "/")
    elif url:
        cookie["url"] = url
    else:
        return None
    expires = raw.get("expires")
    if expires not in (None, -1):
        try:
            cookie["expires"] = float(expires)
        except (TypeError, ValueError):
            pass
    if "httpOnly" in raw:
        cookie["httpOnly"] = bool(raw["httpOnly"])
    if "secure" in raw:
        cookie["secure"] = bool(raw["secure"])
    same = raw.get("sameSite")
    if same in {"Strict", "Lax", "None"}:
        cookie["sameSite"] = same
        if same == "None":
            cookie["secure"] = True
    return cookie


def _local_storage_script(origins: list) -> str:
    payload = []
    for origin in origins:
        items = origin.get("localStorage")
        if not isinstance(items, list) or not origin.get("origin"):
            continue
        clean = []
        for item in items:
            if isinstance(item, dict) and item.get("name") is not None:
                clean.append({"name": str(item["name"]), "value": str(item.get("value") or "")})
        if clean:
            payload.append({"origin": str(origin["origin"]), "localStorage": clean})
    if not payload:
        return ""
    return (
        "(() => {"
        f"const origins = {json.dumps(payload)};"
        "const match = origins.find((item) => item.origin === location.origin);"
        "if (!match) return;"
        "for (const item of match.localStorage) {"
        "try { localStorage.setItem(item.name, item.value); } catch (e) {}"
        "}"
        "})();"
    )


_DATE_POPUP_SELECTOR = (
    "ytcp-date-picker tp-yt-iron-dropdown:visible, "
    "ytcp-date-picker input:visible, "
    "tp-yt-iron-dropdown:visible input, "
    "tp-yt-iron-dropdown:visible .calendar"
)


def _visible_datepicker(page):
    return page.locator("#second-container #datepicker-trigger, #datepicker-trigger").locator("visible=true").first


async def _has_locator(locator) -> bool:
    try:
        return bool(await locator.count())
    except Exception:
        return False


async def _schedule_section_ready(page, radio) -> bool:
    trigger = _visible_datepicker(page)
    try:
        visible = bool(await trigger.count()) and await trigger.is_visible()
    except Exception:
        visible = False
    if not visible:
        return False
    if await _has_locator(radio):
        return await _is_checked(radio)
    return True


async def _click_locator(locator) -> bool:
    try:
        await _safe_click(locator.page, locator, timeout=5_000)
        return True
    except Exception:
        return False


async def _fill_date_field(page, field, publish_at: datetime) -> None:
    placeholder = await field.get_attribute("placeholder") or ""
    current = ""
    try:
        current = await field.input_value()
    except Exception:
        current = ""
    text = _format_studio_date(publish_at, f"{placeholder} {current}")
    await _safe_click(page, field)
    await field.fill(text)
    await field.press("Enter")
    await _close_datepicker_backdrop(page)


async def _close_datepicker_backdrop(page) -> None:
    """Close the date dropdown backdrop without dismissing the upload dialog."""
    backdrops = page.locator("tp-yt-iron-overlay-backdrop.opened")
    date_open = page.locator("ytcp-date-picker tp-yt-iron-dropdown").locator("visible=true").first
    try:
        count = await backdrops.count()
        picker_open = bool(await date_open.count()) and await date_open.is_visible()
        if count < 1 or (count == 1 and not picker_open):
            return
        await page.keyboard.press("Escape")
        await backdrops.last.wait_for(state="hidden", timeout=3_000)
    except Exception:
        logger.info("Datepicker backdrop was still open after Escape")


async def _commit_schedule_time(page, field, publish_at: datetime) -> None:
    """Type the time from the keyboard so paper-item rows cannot block the click."""
    await _close_datepicker_backdrop(page)
    try:
        await _safe_click(page, field, timeout=5_000)
    except Exception:
        await field.focus()
    sample = await _time_format_sample(page, field)
    formatted = _format_studio_time(publish_at, sample)
    modifier = "Meta" if platform.system() == "Darwin" else "Control"
    await page.keyboard.press(f"{modifier}+A")
    await page.keyboard.press("Backspace")
    await page.keyboard.type(formatted, delay=30)
    await page.keyboard.press("Enter")
    current = ""
    try:
        current = await field.input_value()
    except Exception:
        current = ""
    expected = publish_at.hour * 60 + publish_at.minute
    if _clock_minutes(current) != expected:
        raise UploadStepError("schedule", f"Time field shows {current!r} instead of {formatted}")


async def _time_format_sample(page, field) -> str:
    chunks = []
    try:
        current = await field.input_value()
        if current:
            chunks.append(current)
    except Exception:
        pass
    try:
        placeholder = await field.get_attribute("placeholder")
        if placeholder:
            chunks.append(placeholder)
    except Exception:
        pass
    options = page.locator(
        "#time-of-day-container tp-yt-paper-item:visible, "
        "ytcp-time-of-day-picker tp-yt-paper-item:visible, "
        "tp-yt-paper-listbox:visible tp-yt-paper-item"
    ).locator("visible=true")
    try:
        count = min(await options.count(), 16)
    except Exception:
        count = 0
    for index in range(count):
        try:
            chunks.append(" ".join((await options.nth(index).inner_text()).split()))
        except Exception:
            continue
    return " ".join(chunks)


async def _wait_done_enabled(page, timeout_ms: int) -> bool:
    deadline = time.monotonic() + (timeout_ms / 1000)
    while time.monotonic() < deadline:
        try:
            if await page.evaluate(_ENABLED_JS, "#done-button"):
                return True
        except Exception:
            return False
        await asyncio.sleep(0.25)
    return False


def _format_studio_time(moment: datetime, sample: str) -> str:
    """Match Studio's clock text. Indonesian Studio uses 19.00, not 19:00."""
    text = sample or ""
    dot_hits = len(re.findall(r"\d{1,2}\.\d{2}", text))
    colon_hits = len(re.findall(r"\d{1,2}:\d{2}", text))
    if dot_hits or colon_hits:
        separator = "." if dot_hits >= colon_hits else ":"
    else:
        separator = "."
    minute = f"{moment.minute:02d}"
    if re.search(r"\b(am|pm)\b", text, re.I):
        suffix = "PM" if moment.hour >= 12 else "AM"
        if re.search(r"\b(am|pm)\b", text) and not re.search(r"\b(AM|PM)\b", text):
            suffix = suffix.lower()
        hour12 = moment.hour % 12 or 12
        return f"{hour12}{separator}{minute} {suffix}"
    return f"{moment.hour:02d}{separator}{minute}"


def _clock_minutes(text: str) -> int | None:
    match = re.search(r"(\d{1,2})[.:](\d{2})\s*(am|pm)?", text or "", re.I)
    if not match:
        return None
    hour = int(match.group(1))
    minute = int(match.group(2))
    suffix = (match.group(3) or "").lower()
    if suffix == "pm" and hour < 12:
        hour += 12
    elif suffix == "am" and hour == 12:
        hour = 0
    elif not suffix and hour > 23:
        return None
    if minute > 59 or hour > 23:
        return None
    return hour * 60 + minute


_ID_MONTHS = ("Jan", "Feb", "Mar", "Apr", "Mei", "Jun", "Jul", "Agu", "Sep", "Okt", "Nov", "Des")
_EN_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


def _format_studio_date(moment: datetime, sample: str) -> str:
    """Match Studio's own date text, defaulting to Indonesian like '14 Des 2026'."""
    token = ""
    found = re.search(r"[A-Za-z]{3,}", sample or "")
    if found:
        token = found.group(0)[:3].lower()
    english = token in {"may", "aug", "oct", "dec"} or "," in (sample or "")
    if english:
        return f"{_EN_MONTHS[moment.month - 1]} {moment.day}, {moment.year}"
    return f"{moment.day} {_ID_MONTHS[moment.month - 1]} {moment.year}"


async def _is_upload_main_close(button) -> bool:
    """The upload wizard's own close control. Nested popup closes are safe to click."""
    try:
        return bool(await button.evaluate(
            """(el) => {
                const close = el.id === 'close-button' ? el : el.closest('#close-button');
                if (!close) return false;
                const upload = close.closest('ytcp-uploads-dialog');
                if (!upload) return false;
                if (close.closest('ytcp-uploads-reuse-details-selection-dialog, ytcp-feature-discovery')) {
                    return false;
                }
                const paper = close.closest('tp-yt-paper-dialog');
                if (paper && paper.parentElement && paper.parentElement.closest('tp-yt-paper-dialog')) {
                    return false;
                }
                return true;
            }"""
        ))
    except Exception:
        return False


_CHALLENGE_RE = re.compile(
    r"verify it.?s you|verifikasi|captcha|i.?m not a robot|bukan robot",
    re.I,
)
_LOGIN_PROMPT = (
    "input[type='email']",
    "input[type='password']",
    "#identifierId",
    "[data-identifier]",
    "#profileIdentifier",
)


def _session_expired(channel: ChannelConfig) -> SessionExpiredError:
    return SessionExpiredError(
        f"YouTube session expired for channel {channel.id}. "
        f"On Windows run `python scripts/login_profile.py --channel {channel.id}`, "
        f"then copy profiles/{channel.id}, including storage_state.json, to the Pi. "
        f"The scheduler will keep running."
    )


def _looks_like_login(page) -> bool:
    url = (page.url or "").lower()
    parsed = urlparse(url)
    host = parsed.netloc
    if host.endswith("accounts.google.com") or "servicelogin" in url:
        return True
    return host.endswith("youtube.com") and parsed.path.startswith("/signin")


def _on_studio(page) -> bool:
    host = urlparse(page.url or "").netloc.lower()
    return host == "studio.youtube.com" or host.endswith(".studio.youtube.com")


async def _interactive_login_visible(page) -> bool:
    for selector in _LOGIN_PROMPT:
        try:
            node = page.locator(selector).first
            if await node.count() and await node.is_visible():
                return True
        except Exception:
            continue
    try:
        challenge = page.get_by_text(_CHALLENGE_RE).first
        return bool(await challenge.count()) and await challenge.is_visible()
    except Exception:
        return False


async def _check_upload_blockers(page) -> None:
    """Raise immediately when Studio shows the daily limit or another fatal upload alert."""
    try:
        text = await page.evaluate(
            """() => {
                const dialog = document.querySelector('ytcp-uploads-dialog');
                const root = dialog || document.body;
                return root && root.innerText ? root.innerText.slice(0, 4000) : '';
            }""",
            timeout=2_000,
        )
    except Exception:
        text = ""
    if isinstance(text, str) and _LIMIT_RE.search(text):
        raise DailyLimitReachedError("Daily upload limit reached")
    alert = page.locator("ytcp-uploads-dialog .error-short").locator("visible=true").first
    try:
        if not await alert.count() or not await alert.is_visible():
            return
        message = " ".join((await alert.inner_text(timeout=1_500)).split())
    except Exception:
        return
    if not message:
        return
    if _LIMIT_RE.search(message):
        raise DailyLimitReachedError("Daily upload limit reached")
    raise UploadStepError("upload", message[:300])


async def _safe_close(resource, label: str = "") -> None:
    if resource is None:
        return
    try:
        await resource.close()
    except Exception as close_err:
        logger.debug("Ignored benign close error ({}): {}", label, close_err)


def _pointer_intercepted(exc: Exception) -> bool:
    message = str(exc).lower()
    return "intercepts pointer events" in message or "dialog-scrim" in message or "iron-overlay-backdrop" in message


async def _uploads_dialog_attached(page) -> bool:
    try:
        return await page.locator("ytcp-uploads-dialog").count() > 0
    except Exception:
        return False


async def _assert_upload_dialog_open(page, step: str) -> None:
    if not await _uploads_dialog_attached(page):
        raise UploadStepError(step, "YouTube Studio upload dialog closed unexpectedly")


async def _confirm_dialog_open(page) -> bool:
    """The checks-still-running dialog must be confirmed, never dismissed."""
    buttons = page.locator("#confirm-button").locator("visible=true")
    try:
        count = await buttons.count()
    except Exception:
        count = 0
    for index in range(min(count, 3)):
        button = buttons.nth(index)
        try:
            if not await button.is_visible():
                continue
            label = " ".join((await button.inner_text()).split())
            if _CANCEL_RE.search(label):
                continue
            return True
        except Exception:
            continue
    try:
        label = page.get_by_text(_ANYWAY_RE).locator("visible=true").first
        return bool(await label.count()) and await label.is_visible()
    except Exception:
        return False


async def _dialog_scrim_intercepting(page) -> bool:
    scrim = page.locator("ytcp-uploads-dialog .dialog-scrim")
    try:
        count = await scrim.count()
    except Exception:
        return False
    for index in range(min(count, 4)):
        try:
            blocking = await scrim.nth(index).evaluate(
                """(el) => {
                    const style = getComputedStyle(el);
                    if (style.display === 'none' || style.visibility === 'hidden') return false;
                    if (style.pointerEvents === 'none') return false;
                    const opacity = parseFloat(style.opacity || '1');
                    if (Number.isNaN(opacity) || opacity < 0.05) return false;
                    const rect = el.getBoundingClientRect();
                    return rect.width > 20 && rect.height > 20;
                }"""
            )
        except Exception:
            continue
        if blocking:
            return True
    return False


async def _confirmation_modal_open(page) -> bool:
    if await _confirm_dialog_open(page):
        return True
    for selector in ("ytcp-confirmation-dialog", "ytcp-uploads-still-processing-dialog"):
        node = page.locator(selector).first
        try:
            if await node.count() and await node.is_visible():
                return True
        except Exception:
            continue
    return False


async def _overlay_is_protected(root) -> bool:
    try:
        return bool(await root.evaluate(
            """(el) => {
                if (el.closest('ytcp-date-picker, ytcp-time-of-day-picker')) return true;
                if (el.querySelector('#confirm-button, #done-button, #next-button, #title-textarea')) return true;
                const text = (el.innerText || '').slice(0, 2500);
                if (/schedule anyway|tetap jadwalkan|publish anyway|tetap publikasikan/i.test(text)) return true;
                const upload = el.closest('ytcp-uploads-dialog');
                if (!upload) return false;
                const dialogs = upload.querySelectorAll('tp-yt-paper-dialog, ytcp-dialog');
                return dialogs.length > 0 && dialogs[0] === el;
            }"""
        ))
    except Exception:
        return True


async def _click_overlay_dismiss(page, root) -> bool:
    buttons = root.get_by_role("button", name=_OVERLAY_DISMISS_RE)
    try:
        count = await buttons.count()
    except Exception:
        count = 0
    if count == 0:
        buttons = root.locator("ytcp-button, tp-yt-paper-button, button").filter(has_text=_OVERLAY_DISMISS_RE)
        try:
            count = await buttons.count()
        except Exception:
            count = 0
    for index in range(min(count, 4)):
        button = buttons.nth(index)
        try:
            if not await button.is_visible():
                continue
            if await _is_upload_chrome_button(button):
                continue
            await button.click(timeout=2_000)
            await page.wait_for_timeout(250)
            return True
        except Exception:
            continue
    return False


async def _is_upload_chrome_button(button) -> bool:
    """Skip the upload wizard's own close, header, footer, and confirmation actions."""
    if await _is_upload_main_close(button):
        return True
    try:
        return bool(await button.evaluate(
            """(el) => {
                if (el.closest('#done-button, #next-button, #confirm-button, #header, .footer')) return true;
                if (el.closest('ytcp-confirmation-dialog, ytcp-uploads-still-processing-dialog')) return true;
                const upload = el.closest('ytcp-uploads-dialog');
                if (!upload) return false;
                const child = el.closest(
                    'ytcp-feature-discovery, ytcp-uploads-reuse-details-selection-dialog, tp-yt-paper-tooltip, ytcp-tooltip'
                );
                return !child;
            }"""
        ))
    except Exception:
        return True


async def _clear_all_scrims(page) -> None:
    """Dismiss child callouts. Never press Escape while the upload dialog is open."""
    if await _confirmation_modal_open(page):
        return
    roots = page.locator(_OVERLAY_ROOTS)
    try:
        count = await roots.count()
    except Exception:
        count = 0
    for index in range(min(count, 8)):
        root = roots.nth(index)
        try:
            if not await root.is_visible():
                continue
        except Exception:
            continue
        if await _overlay_is_protected(root):
            continue
        await _click_overlay_dismiss(page, root)
    if await _confirmation_modal_open(page):
        return
    if await _dialog_scrim_intercepting(page):
        logger.info("Neutralized upload dialog scrim so the editor stays clickable")
        await _neutralize_upload_scrim(page)


async def _neutralize_upload_scrim(page) -> None:
    await page.evaluate(
        """() => {
            document.querySelectorAll('ytcp-uploads-dialog .dialog-scrim').forEach((el) => {
                el.style.pointerEvents = 'none';
            });
        }"""
    )


async def _safe_click(page, locator, timeout: int = 8_000) -> None:
    """Click after clearing overlays. A stuck upload scrim is ignored, then force-clicked."""
    await _check_upload_blockers(page)
    await _clear_all_scrims(page)
    try:
        await locator.scroll_into_view_if_needed(timeout=2_000)
    except Exception:
        pass
    short = min(int(timeout), 4_000)
    try:
        await locator.click(timeout=short)
        return
    except Exception as exc:
        if not _pointer_intercepted(exc):
            raise
        logger.info("Click was blocked by an overlay; clearing it and retrying")
    await _clear_all_scrims(page)
    if await _dialog_scrim_intercepting(page) and not await _confirm_dialog_open(page):
        logger.warning("Upload dialog scrim was still intercepting clicks; ignoring it")
        await _neutralize_upload_scrim(page)
    await locator.click(force=True, timeout=4_000)


async def _is_checked(radio) -> bool:
    try:
        return bool(
            await radio.evaluate(
                """(el) => el.getAttribute('aria-checked') === 'true'
                    || el.hasAttribute('checked')
                    || el.checked === true"""
            )
        )
    except Exception:
        return False


async def _replace_text(page, locator, text: str) -> None:
    await _check_upload_blockers(page)
    await _assert_upload_dialog_open(page, "metadata")
    await _clear_all_scrims(page)
    await _assert_upload_dialog_open(page, "metadata")
    try:
        await locator.evaluate(
            "(el) => { el.scrollIntoView({block: 'center'}); el.focus(); }",
            timeout=10_000,
        )
    except Exception:
        await _safe_click(page, locator, timeout=10_000)
    modifier = "Meta" if platform.system() == "Darwin" else "Control"
    await page.keyboard.press(f"{modifier}+A")
    await page.keyboard.press("Backspace")
    if text:
        await page.keyboard.insert_text(text)


_CHANNEL_URL_RE = re.compile(r"https://studio\.youtube\.com/channel/(UC[\w-]{10,})")


def channel_base_url(page_url: str) -> str | None:
    match = _CHANNEL_URL_RE.search(page_url or "")
    if not match:
        return None
    return f"https://studio.youtube.com/channel/{match.group(1)}"


def save_channel_studio_url(profile_dir: Path, page_url: str) -> str | None:
    """Remember the Brand Channel Studio URL captured after login."""
    base = channel_base_url(page_url)
    if not base:
        return None
    profile_dir.mkdir(parents=True, exist_ok=True)
    meta_path = profile_dir / "channel_meta.json"
    meta_path.write_text(json.dumps({"studio_url": base}, indent=2) + "\n", encoding="utf-8")
    state_path = profile_dir / "storage_state.json"
    if state_path.is_file():
        try:
            state = json.loads(state_path.read_text(encoding="utf-8"))
            if isinstance(state, dict):
                state["studio_url"] = base
                state_path.write_text(json.dumps(state), encoding="utf-8")
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("Could not store studio_url in {}: {}", state_path.name, exc)
    return base


def brand_upload_url(profile_dir: Path) -> str:
    base = _read_channel_base(profile_dir)
    if base:
        return f"{base}/videos/upload?d=ud"
    logger.warning(
        "No Brand Channel URL in {}. Uploads open the Studio home until you log in again.",
        profile_dir.name,
    )
    return "https://studio.youtube.com/"


def _read_channel_base(profile_dir: Path) -> str | None:
    meta_path = profile_dir / "channel_meta.json"
    if meta_path.is_file():
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            if isinstance(meta, dict):
                found = channel_base_url(str(meta.get("studio_url") or ""))
                if found:
                    return found
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("Could not read {}: {}", meta_path.name, exc)
    state_path = profile_dir / "storage_state.json"
    if not state_path.is_file():
        return None
    try:
        raw = state_path.read_text(encoding="utf-8")
    except OSError as exc:
        logger.warning("Could not read {}: {}", state_path.name, exc)
        return None
    try:
        state = json.loads(raw)
    except json.JSONDecodeError:
        state = None
    if isinstance(state, dict):
        found = channel_base_url(str(state.get("studio_url") or ""))
        if found:
            return found
    return channel_base_url(raw)


def _parse_publish_at(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed


_NOT_FOR_KIDS_RE = re.compile(
    r"No, it.?s not made for kids|Tidak, video ini tidak dibuat untuk anak-anak",
    re.I,
)
_FOR_KIDS_RE = re.compile(
    r"Yes, it.?s made for kids|Ya, video ini dibuat untuk anak-anak",
    re.I,
)
_SCHEDULE_RE = re.compile(r"^(Schedule|Jadwalkan)$", re.I)
_YOUTUBE_ID_RE = re.compile(
    r"(?:youtu\.be/|youtube\.com/(?:watch\?v=|shorts/|embed/)|/video/)([A-Za-z0-9_-]{11})"
)
_DRAFT_WORD = re.compile(r"\bdraft\b|\bdraf\b", re.I)
_LIVE_VISIBILITY = re.compile(
    r"scheduled|dijadwalkan|\bpublic\b|\bpublik\b|unlisted|tidak publik|tidak tercantum",
    re.I,
)
_DRAFT_FAIL = (
    "Upload landed in Draft instead of Scheduled/Public. "
    "A Draft was left in YouTube Studio. The local file was kept so you can retry."
)
_VISIBILITY_TIMEOUT = "Could not confirm video visibility in YouTube Studio Shorts list within timeout"
_ANYWAY_RE = re.compile(
    r"Publish anyway|Schedule anyway|Tetap publikasikan|Tetap jadwalkan",
    re.I,
)
_CANCEL_RE = re.compile(r"^(cancel|batal|tutup|close|dismiss|oke|ok)$", re.I)
_VISIBILITY_RE = {
    "PUBLIC": re.compile(r"^(Public|Publik)$", re.I),
    "UNLISTED": re.compile(r"^(Unlisted|Tidak tercantum|Tidak publik)$", re.I),
    "PRIVATE": re.compile(r"^(Private|Pribadi)$", re.I),
}
_REVIEW_RE = re.compile(r"masih memeriksa|still checking your content|periksa lagi konten", re.I)
_BLOCK_RE = re.compile(
    r"video (?:has been |was )?blocked|upload blocked|diblokir|video ditolak|"
    r"melanggar pedoman komunitas|violates our community guidelines|copyright takedown",
    re.I,
)


def _limit_tags(tags: list[str]) -> list[str]:
    cleaned: list[str] = []
    total = 0
    for tag in tags:
        item = tag.strip().lstrip("#")
        if not item or item in cleaned:
            continue
        if total + len(item) > 480 or len(cleaned) >= 15:
            break
        cleaned.append(item[:100])
        total += len(item) + 1
    return cleaned


def _schedule_ahead(publish_at: datetime) -> datetime:
    """If processing ate the slot, move it ten minutes ahead. A missing time publishes now."""
    now = datetime.now(publish_at.tzinfo)
    if publish_at >= now + timedelta(minutes=5):
        return publish_at
    bumped = now + timedelta(minutes=10)
    if bumped.second or bumped.microsecond:
        bumped = bumped.replace(second=0, microsecond=0) + timedelta(minutes=1)
    else:
        bumped = bumped.replace(microsecond=0)
    logger.info("Moved publish time from {} to {}", publish_at.isoformat(timespec="minutes"), bumped.isoformat(timespec="minutes"))
    return bumped


def _visibility_verdict(text: str) -> str:
    if not text or not str(text).strip():
        return ""
    if _DRAFT_WORD.search(text):
        return "draft"
    if _LIVE_VISIBILITY.search(text):
        return "live"
    return ""


def _youtube_id(value: str) -> str:
    match = _YOUTUBE_ID_RE.search(value or "")
    return match.group(1) if match else ""


_EDIT_VISIBILITY_JS = r"""() => {
    const norm = (value) => (value || '').replace(/\s+/g, ' ').trim();
    const deepText = (node) => {
        const chunks = [];
        const visit = (current) => {
            if (!current) return;
            if (current.shadowRoot) visit(current.shadowRoot);
            for (const child of current.childNodes || []) {
                if (child.nodeType === 3) chunks.push(child.textContent || '');
                else visit(child);
            }
        };
        visit(node);
        return norm(chunks.join(' '));
    };
    const deepQuery = (node, selector) => {
        if (!node || !node.querySelector) return null;
        const found = node.querySelector(selector);
        if (found) return found;
        for (const el of node.querySelectorAll('*')) {
            if (el.shadowRoot) {
                const inner = deepQuery(el.shadowRoot, selector);
                if (inner) return inner;
            }
        }
        return null;
    };
    const summary = deepQuery(document, '#visibility-text')
        || deepQuery(document, '#visibility-container')
        || deepQuery(document, 'ytcp-video-metadata-visibility');
    return summary ? deepText(summary) : '';
}"""


_ROW_VISIBILITY_JS = r"""({ videoId, title }) => {
    const norm = (value) => (value || '').replace(/\s+/g, ' ').trim();
    const wanted = norm(title).toLowerCase();
    const deepText = (node) => {
        const chunks = [];
        const visit = (current) => {
            if (!current) return;
            if (current.shadowRoot) visit(current.shadowRoot);
            for (const child of current.childNodes || []) {
                if (child.nodeType === 3) chunks.push(child.textContent || '');
                else visit(child);
            }
        };
        visit(node);
        return norm(chunks.join(' '));
    };
    const rows = [];
    const walk = (node) => {
        if (!node || !node.querySelectorAll) return;
        node.querySelectorAll('ytcp-video-row').forEach((row) => rows.push(row));
        node.querySelectorAll('*').forEach((el) => {
            if (el.shadowRoot) walk(el.shadowRoot);
        });
    };
    walk(document);
    for (const row of rows) {
        const links = [];
        const collect = (node) => {
            if (!node || !node.querySelectorAll) return;
            node.querySelectorAll('a').forEach((link) => links.push(link.href || link.getAttribute('href') || ''));
            node.querySelectorAll('*').forEach((el) => {
                if (el.shadowRoot) collect(el.shadowRoot);
            });
        };
        collect(row);
        const href = links.find((item) => item && item.includes('/video/')) || links[0] || '';
        const text = deepText(row);
        const deepQuery = (node, selector) => {
            if (!node || !node.querySelector) return null;
            const found = node.querySelector(selector);
            if (found) return found;
            for (const el of node.querySelectorAll('*')) {
                if (el.shadowRoot) {
                    const inner = deepQuery(el.shadowRoot, selector);
                    if (inner) return inner;
                }
            }
            return null;
        };
        const titleNode = deepQuery(row, '#video-title, a#video-title, .video-title');
        const titleText = titleNode ? norm(titleNode.innerText || titleNode.textContent).toLowerCase() : '';
        const idHit = !!(videoId && (href.includes(videoId) || text.includes(videoId)));
        const titleHit = !!(wanted && titleText === wanted);
        if (!idHit && !titleHit) continue;
        const visibilityNode = deepQuery(row, '#visibility, .tablecell-visibility, ytcp-video-visibility-cell');
        return { visibility: deepText(visibilityNode || row), href };
    }
    return null;
}"""


_ENABLED_JS = r"""(selector) => {
    const visit = (node) => {
        if (!node || !node.querySelector) return null;
        const found = node.querySelector(selector);
        if (found) return found;
        for (const el of node.querySelectorAll('*')) {
            if (el.shadowRoot) {
                const inner = visit(el.shadowRoot);
                if (inner) return inner;
            }
        }
        return null;
    };
    const el = visit(document);
    if (!el) return false;
    return el.getAttribute('aria-disabled') !== 'true' && !el.hasAttribute('disabled');
}"""


_PROGRESS_JS = r"""() => {
    function deepText(node) {
        const chunks = [];
        const visit = (current) => {
            if (!current) return;
            if (current.shadowRoot) visit(current.shadowRoot);
            for (const child of current.childNodes || []) {
                if (child.nodeType === 3) chunks.push(child.textContent || '');
                else visit(child);
            }
        };
        visit(node);
        return chunks.join(' ').replace(/\s+/g, ' ').trim();
    }
    function deepOne(selector) {
        const visit = (node) => {
            if (!node || !node.querySelector) return null;
            const found = node.querySelector(selector);
            if (found) return found;
            for (const el of node.querySelectorAll('*')) {
                if (el.shadowRoot) {
                    const inner = visit(el.shadowRoot);
                    if (inner) return inner;
                }
            }
            return null;
        };
        return visit(document);
    }
    const progress = deepOne('ytcp-video-upload-progress');
    let text = deepText(progress);
    if (!text) text = deepText(deepOne('ytcp-uploads-dialog'));
    text = text.slice(0, 500);
    const lower = text.toLowerCase();
    const match = lower.match(/(\d{1,3})\s*%/);
    const pct = match ? Number(match[1]) : null;
    const uploading = pct !== null && pct < 100 && /(upload|unggah)/.test(lower);
    const uploadDone = (pct !== null && pct >= 100) || /upload complete|upload selesai|unggahan selesai/.test(lower);
    const settled = /checks complete|pemeriksaan selesai|processing complete|pemrosesan selesai/.test(lower);
    const processing = /processing|memproses/.test(lower) && !settled;
    const ready = !uploading && (uploadDone || processing || settled);
    const done = deepOne('#done-button');
    const publishable = !!done && done.getAttribute('aria-disabled') !== 'true' && !done.hasAttribute('disabled');
    return { text, uploading, ready, processing, settled, publishable };
}"""
