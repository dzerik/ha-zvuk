"""Private, bounded MP3 staging and expiring Home Assistant playback URLs."""

from __future__ import annotations

import asyncio
import ipaddress
import mmap
import re
import secrets
import socket
import tempfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic

import aiohttp
from aiohttp import web
from aiohttp.resolver import ThreadedResolver
from homeassistant.components.http import HomeAssistantView
from homeassistant.core import Context
from homeassistant.helpers.network import get_url
from yarl import URL
from zvuk_client import DeviceLimitExceeded, ZvukError
from zvuk_client.audio import AudioInfo
from zvuk_client.zvuk_catalogue import USER_AGENT

from .access import Target, target
from .debug import trace
from .music_account import AccountError

_MAX_BYTES = 64 * 1024 * 1024
_MAX_TICKETS = 8
_PRELOAD_SECONDS = 45
_SourceKey = tuple[str, str, str]
_PATH = "/api/zvuk/stream.mp3"


def _public(address: str) -> bool:
    ip = ipaddress.ip_address(address)
    return ip.is_global and not ip.is_multicast and not ip.is_reserved


class PublicResolver(ThreadedResolver):
    """Validate the actual addresses the connector will use, avoiding a second DNS lookup."""

    async def resolve(self, host, port=0, family=socket.AF_INET):
        """Reject private and mixed answers, including IPv6."""
        records = await super().resolve(host, port, family)
        if not records or not all(_public(row["host"]) for row in records):
            raise OSError("Недопустимый адрес потока.")
        return records


def _check_url(url: URL) -> None:
    # aiohttp skips resolvers for literals. Require ordinary DNS names only.
    host = url.raw_host or ""
    if (
        url.scheme != "https"
        or url.port != 443
        or url.user is not None
        or url.password is not None
        or url.fragment
        or len(str(url)) > 8192
        or not re.fullmatch(r"[a-z0-9.-]+\.[a-z]{2,63}", host)
    ):
        raise AccountError("invalid_stream")


async def _download(source: str, path: Path) -> None:
    """Fetch one MP3 without forwarding cookies, credentials or response headers."""
    url = URL(source, encoded=True)
    timeout = aiohttp.ClientTimeout(total=45, sock_connect=8, sock_read=12)
    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(resolver=PublicResolver()),
        cookie_jar=aiohttp.DummyCookieJar(),
        headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity"},
        timeout=timeout,
        auto_decompress=False,
        trust_env=False,
    ) as client:
        for _ in range(4):
            _check_url(url)
            async with client.get(url, allow_redirects=False) as response:
                if response.status in (301, 302, 303, 307, 308):
                    url = url.join(URL(response.headers["Location"], encoded=True))
                    continue
                if (
                    response.status != 200
                    or (response.content_length or 0) > _MAX_BYTES
                    or response.content_type
                    not in ("audio/mpeg", "audio/mp3", "application/octet-stream")
                ):
                    raise AccountError("invalid_stream")
                head = await response.content.readexactly(3)
                if head != b"ID3" and not (head[0] == 255 and head[1] & 224 == 224):
                    raise AccountError("invalid_stream")
                size = len(head)
                file = await asyncio.to_thread(path.open, "xb")
                try:
                    await asyncio.to_thread(file.write, head)
                    async for chunk in response.content.iter_chunked(256 * 1024):
                        size += len(chunk)
                        if size > _MAX_BYTES:
                            raise AccountError("invalid_stream")
                        await asyncio.to_thread(file.write, chunk)
                finally:
                    await asyncio.to_thread(file.close)
                if size <= 3:
                    raise AccountError("invalid_stream")
                return
    raise AccountError("invalid_stream")


def _verify_duration(path: Path, expected: float | None) -> None:
    """Reject MP3 previews and truncated downloads, even with a full-length ID3/Xing tag.

    Count complete MPEG Layer III frames. MPEG-1 has 1152 samples per frame,
    MPEG-2 and MPEG-2.5 have 576. Recompute sizes per frame to support VBR.
    """
    if not expected or expected <= 0:
        raise AccountError("invalid_stream")
    mpeg1 = (0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, 0)
    mpeg2 = (0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160, 0)
    elapsed = 0.0
    with path.open("rb") as file, mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as audio:
        offset = 0
        if audio[:3] == b"ID3" and len(audio) >= 10:
            size = 0
            for byte in audio[6:10]:
                if byte > 127:
                    raise AccountError("invalid_stream")
                size = (size << 7) + byte
            offset = 10 + size
            if audio[3] == 4 and audio[5] & 16:
                offset += 10
        # Skip even large embedded artwork before probing the first complete frame.
        info = AudioInfo.from_bytes(audio[offset : offset + 2048])
        if (info.container, info.codec) != ("mp3", "mp3"):
            raise AccountError("invalid_stream")
        while offset + 4 <= len(audio):
            sync, mode, rate = audio[offset : offset + 3]
            version = (mode >> 3) & 3
            frequency = (rate >> 2) & 3
            if sync != 255 or mode & 230 != 226 or version == 1 or frequency == 3:
                break
            bitrate = (mpeg1 if version == 3 else mpeg2)[rate >> 4] * 1000
            if not bitrate:
                break
            hz = (44100, 48000, 32000)[frequency] // (
                1 if version == 3 else 2 if version == 2 else 4
            )
            samples = 1152 if version == 3 else 576
            offset += samples * bitrate // (8 * hz) + ((rate >> 1) & 1)
            if offset <= len(audio):
                elapsed += samples / hz
    if elapsed < max(expected * 0.9, expected - 3):
        raise AccountError("short_stream")


async def _transcode(path: Path) -> Path:
    """Optionally convert an MP3 to stereo CBR for players with limited decoders."""
    output = path.with_name("stereo.mp3")
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg",
        "-nostdin",
        "-v",
        "error",
        "-protocol_whitelist",
        "file",
        "-f",
        "mp3",
        "-i",
        str(path),
        "-vn",
        "-map_metadata",
        "-1",
        "-ac",
        "2",
        "-ar",
        "44100",
        "-b:a",
        "192k",
        "-fs",
        str(_MAX_BYTES),
        str(output),
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        if await proc.wait() or not 0 < (await asyncio.to_thread(output.stat)).st_size < _MAX_BYTES:
            raise AccountError("transcode_failed")
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    await asyncio.to_thread(path.unlink)
    return output


@dataclass(slots=True)
class Ticket:
    """A single anonymous capability to play only one already validated file."""

    owner: str
    revision: str
    destination: Target | None
    track: dict
    directory: tempfile.TemporaryDirectory = field(repr=False)
    path: Path = field(repr=False)
    url: str = field(repr=False)
    key: str = field(repr=False)
    expires: float
    timer: asyncio.TimerHandle = field(repr=False)


@dataclass(slots=True)
class _Source:
    url: str = field(repr=False)
    track: dict = field(repr=False)
    expires: float
    timer: asyncio.TimerHandle = field(repr=False)


def _preload_ttl(url: URL, track: dict) -> float:
    """Reserve time to start downloading before a known signed-link expiry."""
    ttl = float(_PRELOAD_SECONDS)
    now = datetime.now(UTC)
    try:
        if expires := track.get("expires_at"):
            ttl = min(ttl, (datetime.fromisoformat(expires) - now).total_seconds() - 5)
        if epoch := url.query.get("Expires") or url.query.get("expires"):
            ttl = min(ttl, int(epoch) - now.timestamp() - 5)
    except (ValueError, TypeError, OverflowError):
        return 0
    return ttl


class Streams:
    """Keep local playback independent of the lifetime of the upstream signed URL."""

    def __init__(self, hass, accounts):
        self.hass = hass
        self.accounts = accounts
        self.tickets: dict[str, Ticket] = {}
        self._sources: dict[_SourceKey, _Source] = {}
        self._pending: dict[_SourceKey, asyncio.Future[bool]] = {}
        self._closed = False
        self._loading = 0
        self.on_discard = None

    def can_prefetch(self):
        """Leave capacity for explicit playback and transfer requests."""
        return not self._closed and not self._loading and len(self.tickets) < _MAX_TICKETS - 2

    async def _resolve(self, key: _SourceKey, kind: str):
        owner, revision, track_id = key
        url, track = await self.accounts.request(
            owner,
            {"action": "_stream", "revision": revision, "content_id": track_id, "kind": kind},
        )
        return url, dict(track)

    def _take(self, key: _SourceKey) -> _Source | None:
        if source := self._sources.pop(key, None):
            source.timer.cancel()
            if source.expires > monotonic():
                return source
        return None

    async def preload(self, owner: str, revision: str, track_id: str) -> None:
        """Resolve only a short-lived source. No media or playback ticket is created."""
        key = owner, revision, track_id
        if not self.can_prefetch() or key in self._pending or len(self._pending) >= 3:
            return
        if cached := self._sources.get(key):
            if cached.expires > monotonic():
                return
            self._take(key)
        done = self._pending[key] = self.hass.loop.create_future()
        try:
            async with asyncio.timeout(8):
                await self._validate(owner, revision, None)
                url, track = await self._resolve(key, "track")
                await self._validate(owner, revision, None)
                if not done.done():
                    self._remember(key, url, track)
        except (AccountError, ZvukError, OSError, ValueError):
            # The foreground request will resolve normally and report any failure.
            return
        finally:
            if not done.done():
                del self._pending[key]
                done.set_result(True)

    def _remember(self, key: _SourceKey, url: str, track: dict) -> None:
        address = URL(url, encoded=True)
        _check_url(address)
        ttl = _preload_ttl(address, track)
        if ttl <= 0:
            return
        if len(self._sources) >= _MAX_TICKETS:
            self._take(next(iter(self._sources)))
        timer = self.hass.loop.call_later(ttl, self._take, key)
        self._sources[key] = _Source(url, track, monotonic() + ttl, timer)

    async def prepare(
        self, owner, revision, destination, track_id, *, transcode=False, kind="track"
    ):
        with trace(
            self.hass,
            owner,
            "stream.prepare",
            {
                "player": destination.entity_id if destination else "",
                "content_id": track_id,
                "kind": kind,
                "transcode": transcode,
            },
        ) as span:
            ticket = await self._prepare(
                owner, revision, destination, track_id, transcode=transcode, kind=kind
            )
            span["response"] = ticket.track
            return ticket

    async def _prepare(self, owner, revision, destination, track_id, *, transcode, kind):
        """Issue a bounded one-track URL after a fresh owner and target check."""
        if self._closed or self._loading >= 3 or len(self.tickets) + self._loading >= _MAX_TICKETS:
            raise AccountError("stream_busy")
        self._loading += 1
        directory = None
        try:
            async with asyncio.timeout(90):
                base = get_url(self.hass, allow_external=False, allow_cloud=False)
                source_key = owner, revision, track_id
                if kind == "track" and (pending := self._pending.get(source_key)):
                    if not await asyncio.shield(pending):
                        raise AccountError("account_changed")
                if kind == "track" and source_key in self._sources:
                    await self._validate(owner, revision, destination)
                if kind == "track" and (cached := self._take(source_key)):
                    source, track = cached.url, cached.track
                else:
                    source, track = await self._resolve(source_key, kind)
                track.pop("expires_at", None)
                directory = await asyncio.to_thread(tempfile.TemporaryDirectory, prefix="zvuk-")
                path = Path(directory.name) / "track.mp3"
                await _download(source, path)
                await asyncio.to_thread(_verify_duration, path, track.get("duration"))
                if transcode:
                    path = await _transcode(path)
                    await asyncio.to_thread(_verify_duration, path, track.get("duration"))
                suffix = ""
                if (
                    destination
                    and destination.platform == "yandex_station"
                    and await self.accounts.station_delivery(owner, destination) == "direct"
                ):
                    # YandexStation recognises this filename suffix as an already
                    # local MP3. Keep the opaque HA ticket and all range checks.
                    suffix = f"&filename=/{destination.entity_id}.mp3"
                await self._validate(owner, revision, destination)
                key = secrets.token_urlsafe(32)
                ttl = min(7200, max(900, (track.get("duration") or 180) + 600))
                timer = self.hass.loop.call_later(ttl, self.discard, key)
                ticket = Ticket(
                    owner,
                    revision,
                    destination,
                    track,
                    directory,
                    path,
                    f"{base}{_PATH}?ticket={key}{suffix}",
                    key,
                    monotonic() + ttl,
                    timer,
                )
                self.tickets[key] = ticket
                directory = None
                return ticket
        except (AccountError, DeviceLimitExceeded):
            raise
        except Exception:
            raise AccountError("stream_failed") from None
        finally:
            self._loading -= 1
            if directory is not None:
                await asyncio.to_thread(directory.cleanup)

    async def _validate(self, owner, revision, destination):
        user = await self.hass.auth.async_get_user(owner)
        if not user or not user.is_active or user.system_generated:
            raise AccountError("unauthorized")
        if destination and destination != await target(
            self.hass, Context(user_id=owner), destination.entity_id
        ):
            raise AccountError("invalid_player")
        state = await self.accounts.status(owner)
        if (
            self._closed
            or not state["connected"]
            or state.get("expired")
            or state["revision"] != revision
        ):
            raise AccountError("account_changed")

    async def file(self, key: str) -> Path:
        """Check rights and expiry for HEAD, GET and every seek request."""
        if not (ticket := self.tickets.get(key)):
            raise AccountError("expired")
        await self._validate(ticket.owner, ticket.revision, ticket.destination)
        if self.tickets.get(key) is not ticket or monotonic() >= ticket.expires:
            self.discard(key)
            raise AccountError("expired")
        return ticket.path

    def discard(self, key: str) -> None:
        """Invalidate a capability synchronously, then release its file off-loop."""
        if ticket := self.tickets.pop(key, None):
            ticket.timer.cancel()
            if self.on_discard:
                self.on_discard(ticket)
            self.hass.async_add_executor_job(ticket.directory.cleanup)

    def _forget_sources(self, owner: str | None = None) -> None:
        for key in list(self._pending):
            if owner is None or key[0] == owner:
                self._pending.pop(key).set_result(False)
        for key in list(self._sources):
            if owner is None or key[0] == owner:
                self._take(key)

    def revoke(self, owner: str) -> None:
        """Revoke all capabilities of a replaced or disconnected profile."""
        self._forget_sources(owner)
        for key, ticket in list(self.tickets.items()):
            if ticket.owner == owner:
                self.discard(key)

    async def close(self):
        """Clean up outstanding tickets at unload and shutdown."""
        self._closed = True
        self._forget_sources()
        for key in list(self.tickets):
            self.discard(key)


class StreamView(HomeAssistantView):
    """Players have a random expiring ticket instead of HA or Zvuk credentials."""

    url = _PATH
    name = "api:zvuk:stream"
    requires_auth = False

    async def get(self, request: web.Request) -> web.StreamResponse:
        """Serve a fixed file with aiohttp's byte range and HEAD support."""
        from homeassistant.components.http import KEY_HASS

        from .runtime import runtime

        try:
            path = await runtime(request.app[KEY_HASS]).streams.file(
                request.query.get("ticket", "")
            )
        except Exception:
            raise web.HTTPNotFound() from None
        return web.FileResponse(
            path,
            headers={
                "Content-Type": "audio/mpeg",
                "Cache-Control": "private, no-store",
                "X-Content-Type-Options": "nosniff",
                "Referrer-Policy": "no-referrer",
            },
        )

    head = get
