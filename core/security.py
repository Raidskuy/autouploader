"""IP whitelist for the dashboard and the ingest endpoint."""

from __future__ import annotations

import ipaddress
import json
from dataclasses import dataclass
from pathlib import Path

from loguru import logger

from core.config import atomic_write_text

LOCALHOST_V4 = "127.0.0.1"
_MUTATING = {"POST", "PUT", "PATCH", "DELETE"}


@dataclass(frozen=True)
class AllowEntry:
    ip: str
    label: str
    active: bool


def parse_ip(value: str) -> str | None:
    """Return the canonical address, or None when the text is not an IP."""
    text = (value or "").strip()
    if not text or "%" in text:
        return None
    try:
        return ipaddress.ip_address(text).compressed
    except ValueError:
        return None


def client_ip(host: str | None, forwarded_for: str | None) -> str:
    """Use X-Forwarded-For only when the socket peer is localhost IPv4."""
    peer = (host or "").strip()
    if peer == LOCALHOST_V4 and forwarded_for:
        first = forwarded_for.split(",", 1)[0].strip()
        parsed = parse_ip(first)
        if parsed:
            return parsed
    return parse_ip(peer) or peer or "unknown"


class IpAllowList:
    """Reload config/allowed_ips.json when its modification time changes."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._seen_mtime_ns: int | None = None
        self._entries: list[AllowEntry] = []
        self._active: dict[str, str] = {}
        self._loaded = False

    def refresh(self) -> None:
        try:
            mtime_ns = self.path.stat().st_mtime_ns
        except OSError:
            if self._seen_mtime_ns != -1:
                logger.error("IP whitelist file is missing: {}", self.path)
                self._seen_mtime_ns = -1
                if not self._loaded:
                    self._entries = []
                    self._active = {}
            return
        if self._seen_mtime_ns == mtime_ns:
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            block = raw.get("allowed_ips") if isinstance(raw, dict) else None
            if not isinstance(block, dict):
                raise ValueError("allowed_ips must be an object")
            entries, active = _compile(block)
        except Exception:
            logger.exception("allowed_ips.json could not be read; keeping the previous whitelist")
            self._seen_mtime_ns = mtime_ns
            if not self._loaded:
                self._entries = []
                self._active = {}
            return
        self._entries = entries
        self._active = active
        self._seen_mtime_ns = mtime_ns
        self._loaded = True
        ignored = [entry.ip for entry in entries if not entry.active]
        if ignored:
            logger.warning("Ignoring invalid whitelist entries: {}", ", ".join(ignored))

    def label_for(self, ip: str) -> str | None:
        self.refresh()
        canonical = parse_ip(ip)
        if canonical is None:
            return None
        return self._active.get(canonical)

    def entries(self) -> list[AllowEntry]:
        self.refresh()
        return list(self._entries)

    def replace(self, mapping: dict[str, str], *, must_keep: set[str]) -> list[AllowEntry]:
        """Write a new whitelist. Refuses a save that would lock out localhost or the caller."""
        self.refresh()
        existing_invalid = {entry.ip for entry in self._entries if not entry.active}
        compiled, stored = _prepare_save(mapping, existing_invalid=existing_invalid)
        active = {entry.ip for entry in compiled if entry.active}
        missing = [ip for ip in sorted(must_keep) if (parse_ip(ip) or ip) not in active]
        if missing:
            raise ValueError(
                "Refusing to remove "
                + ", ".join(missing)
                + ". That address is required so this session cannot lock itself out."
            )
        text = json.dumps({"allowed_ips": stored}, indent=2, ensure_ascii=False) + "\n"
        atomic_write_text(self.path, text)
        self._seen_mtime_ns = None
        self.refresh()
        logger.info("Updated IP whitelist ({} active)", len(self._active))
        return self.entries()


def _compile(block: dict) -> tuple[list[AllowEntry], dict[str, str]]:
    entries: list[AllowEntry] = []
    active: dict[str, str] = {}
    for raw_ip, raw_label in block.items():
        ip_text = str(raw_ip).strip()
        label = str(raw_label).strip() or ip_text
        canonical = parse_ip(ip_text)
        if canonical is None:
            entries.append(AllowEntry(ip_text, label[:80], False))
            continue
        if canonical in active:
            logger.warning("Duplicate whitelist IP {}, keeping the first label", canonical)
            continue
        active[canonical] = label[:80]
        entries.append(AllowEntry(canonical, label[:80], True))
    return entries, active


def _prepare_save(mapping: dict[str, str], *, existing_invalid: set[str]) -> tuple[list[AllowEntry], dict[str, str]]:
    if not isinstance(mapping, dict) or not mapping:
        raise ValueError("allowed_ips must contain at least one address")
    entries: list[AllowEntry] = []
    stored: dict[str, str] = {}
    seen: set[str] = set()
    for raw_ip, raw_label in mapping.items():
        ip_text = str(raw_ip).strip()
        label = str(raw_label or "").strip()
        if not ip_text:
            raise ValueError("IP address is empty")
        if not label:
            raise ValueError(f"{ip_text} needs a name")
        if len(label) > 80:
            raise ValueError(f"Name for {ip_text} is too long")
        canonical = parse_ip(ip_text)
        if canonical is None:
            if ip_text not in existing_invalid:
                raise ValueError(f"Invalid IP address: {ip_text}")
            if ip_text in stored:
                raise ValueError(f"Duplicate IP address: {ip_text}")
            stored[ip_text] = label
            entries.append(AllowEntry(ip_text, label, False))
            continue
        if canonical in seen:
            raise ValueError(f"Duplicate IP address: {ip_text}")
        seen.add(canonical)
        stored[canonical] = label
        entries.append(AllowEntry(canonical, label, True))
    return entries, stored


def is_mutating(method: str) -> bool:
    return method.upper() in _MUTATING


class IpWhitelistMiddleware:
    """Reject unknown IPs before the body is read, so large uploads stay on disk."""

    def __init__(self, app, allowlist: IpAllowList) -> None:
        self.app = app
        self.allowlist = allowlist

    async def __call__(self, scope, receive, send) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        peer = ""
        client = scope.get("client")
        if client:
            peer = str(client[0])
        ip = client_ip(peer, _scope_header(scope, "x-forwarded-for"))
        label = self.allowlist.label_for(ip)
        path = scope.get("path") or "/"
        if label is None:
            logger.warning("BLOCKED unauthorized access attempt from IP: {} -> {}", ip, path)
            body = json.dumps(
                {"detail": "Access denied: IP not registered in whitelist", "your_ip": ip}
            ).encode("utf-8")
            await send({
                "type": "http.response.start",
                "status": 403,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode("ascii")),
                ],
            })
            await send({"type": "http.response.body", "body": body})
            return
        state = scope.setdefault("state", {})
        state["client_ip"] = ip
        state["client_label"] = label
        method = scope.get("method") or "GET"
        if is_mutating(method):
            logger.info("AUDIT {} ({}) {} {}", label, ip, method, path)
        header = label.encode("latin-1", "ignore") or ip.encode("ascii", "ignore")

        async def send_with_user(message):
            if message["type"] == "http.response.start":
                headers = list(message.get("headers") or [])
                headers.append((b"x-authenticated-user", header))
                message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, send_with_user)


def _scope_header(scope, name: str) -> str:
    target = name.encode("latin-1")
    for key, value in scope.get("headers") or []:
        if key.lower() == target:
            return value.decode("latin-1")
    return ""
