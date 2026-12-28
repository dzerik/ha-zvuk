"""Optional, private Zvuk sessions. Guest clients never receive a personal token."""

from __future__ import annotations

import asyncio
import hashlib
import re
from collections import OrderedDict, defaultdict
from dataclasses import asdict
from datetime import UTC, datetime
from time import monotonic
from uuid import uuid4

from homeassistant.helpers.storage import Store
from homeassistant.util.ssl import get_default_context
from zvuk_client import PersonalAuthError, TrackUnavailable
from zvuk_client.lyrics import Lyrics, parse_lrc
from zvuk_client.lyrics_fallback import LyricsFallback, karaoke_lines

from . import zvuk_features as features
from .const import DOMAIN
from .debug import Personal as PersonalZvuk
from .music_library import _validate, library_page

_KEY = f"{DOMAIN}.zvuk_accounts"


class AccountError(Exception):
    """Fixed error code safe to send to a UI."""


def get_accounts(hass):
    """Return only the current config entry's live profile manager."""
    from .runtime import runtime

    return runtime(hass).accounts


class MusicAccounts:
    """Serialize actions per HA owner and commit changes to a single private store."""

    def __init__(self, hass, *, device_id=None, factory=None, on_change=None):
        self.hass = hass
        self.store = Store(hass, 1, _KEY, private=True, atomic_writes=True)
        self._factory = factory or (
            lambda token: PersonalZvuk(token, device_id=device_id, language=hass.config.language)
        )
        self.fallback = LyricsFallback(ssl_context=get_default_context())
        self._on_change = on_change
        self.legacy = Store(hass, 1, "sboom_ha.zvuk_accounts", private=True)
        self._write = asyncio.Lock()
        self._locks = defaultdict(asyncio.Lock)
        self._clients = {}
        # Separate from HA storage. Never persist lyrics or share them between profiles.
        self._lyrics = OrderedDict()
        self._users = None
        self._closed = False

    async def _load(self):
        if self._closed:
            raise AccountError("unauthorized")
        if self._users is None:
            async with self._write:
                if self._users is None:
                    self._users = await self.store.async_load() or {}

    async def _read(self, owner):
        if not isinstance(owner, str) or not owner:
            raise AccountError("unauthorized")
        await self._load()
        return self._users.get(owner, {})

    async def _legacy_record(self, owner):
        """Read one existing grant on behalf of the authenticated HA user."""
        users = await self.legacy.async_load()
        old = users.get(owner) if isinstance(users, dict) else None
        if not isinstance(old, dict) or not old.get("profile") or not old.get("token"):
            return None
        return old

    async def import_sboom(self, owner, revision):
        """Validate an explicit import, preserving the old Store unchanged."""
        current = await self._read(owner)
        if current.get("token") or current.get("revision", "") != revision:
            raise AccountError("account_changed")
        legacy = await self._legacy_record(owner)
        if not legacy:
            raise AccountError("not_connected")
        return await self.connect(owner, legacy["token"], revision, legacy=legacy)

    async def public_status(self, owner):
        """Report import availability without exposing another user's presence."""
        state = await self.status(owner)
        state["can_import"] = not state["connected"] and bool(await self._legacy_record(owner))
        return state

    async def station_delivery(self, owner, destination, mode=None):
        """Keep local routing separate per authenticated owner and registered station."""
        if destination.platform != "yandex_station":
            raise AccountError("invalid_player")
        async with self._locks[owner]:
            record = await self._read(owner)
            if not record.get("token"):
                raise AccountError("not_connected")
            direct = set(record.get("direct_stations", []))
            key = destination.registry_id
            if mode is not None:
                if mode == "direct":
                    direct.add(key)
                elif mode == "proxy":
                    direct.discard(key)
                else:
                    raise AccountError("invalid_args")
                await self._save(owner, {**record, "direct_stations": sorted(direct)})
            return "direct" if key in direct else "proxy"

    async def automation_player(self, owner):
        """Show only the owner's explicitly configured automation target."""
        data = await self._read(owner)
        return (data.get("automation") or {}).get("entity_id")

    async def authorize(self, owner, revision, destination):
        """Allow a single stable player for userless play_track calls, or revoke it."""
        async with self._locks[owner]:
            record = await self._read(owner)
            if revision != record.get("revision") or not record.get("token"):
                raise AccountError("account_changed")
            user = await self.hass.auth.async_get_user(owner)
            if not user or not user.is_active or not user.is_admin:
                raise AccountError("unauthorized")
            await self._save(
                owner,
                {
                    **record,
                    "revision": uuid4().hex,
                    "automation": asdict(destination) if destination else None,
                },
            )

    async def automation_owner(self, destination):
        """Never guess an owner or use this grant for a logged-in user's requests."""
        await self._load()
        for owner, record in self._users.items():
            if record.get("automation") == asdict(destination) and record.get("token"):
                user = await self.hass.auth.async_get_user(owner)
                if user and user.is_active and user.is_admin:
                    return owner, record["revision"]
        raise AccountError("not_connected")

    async def _save(self, owner, record, *, begin_save=None):
        async with self._write:
            users = self._users.copy()
            previous_revision = users.get(owner, {}).get("revision")
            grant = (record or {}).get("automation")
            if grant and any(
                other != owner and data.get("automation") == grant for other, data in users.items()
            ):
                raise AccountError("entry_in_use")
            if record:
                users[owner] = record
            else:
                users.pop(owner, None)
            if begin_save:
                begin_save()
            await self.store.async_save(users)
            self._users = users
        if not record or record.get("revision") != previous_revision:
            for key in list(self._lyrics):
                if key[0] == owner:
                    del self._lyrics[key]
            if self._on_change:
                self._on_change(owner)

    async def status(self, owner):
        data = await self._read(owner)
        return {
            "connected": bool(data.get("token")),
            "expired": bool(data.get("expired")),
            "revision": data.get("revision", ""),
        }

    async def _drop(self, owner):
        if cached := self._clients.pop(owner, None):
            await cached[0].aclose()

    async def close(self):
        """Release clients and notify optional integrations about invalidated grants."""
        self._closed = True
        if self._on_change:
            for owner in list(self._users or {}):
                self._on_change(owner)
        for owner in list(self._locks):
            async with self._locks[owner]:
                await self._drop(owner)
        self._lyrics.clear()
        await self.fallback.aclose()

    async def connect(self, owner, token, revision, *, legacy=None, begin_save=None):
        if not isinstance(token, str) or not re.fullmatch(r"[!-~]{12,4096}", token):
            raise AccountError("invalid_token")
        async with self._locks[owner]:
            old = await self._read(owner)
            if revision != old.get("revision", ""):
                raise AccountError("account_changed")
            # HTTPX loads the system CA bundle when creating its SSL context.
            client = await asyncio.to_thread(self._factory, token)
            try:
                profile = await client.validate()
                if not profile or (legacy and profile != legacy["profile"]):
                    raise AccountError("invalid_token")
                data = {"token": token, "profile": profile, "revision": uuid4().hex}
                if legacy and "library" in legacy:
                    data["library"] = _validate(legacy["library"])
                    data["synced_at"] = legacy.get("synced_at")
                elif profile == old.get("profile") and "library" in old:
                    data["library"] = old["library"]
                    data["synced_at"] = old.get("synced_at")
                await self._save(owner, data, begin_save=begin_save)
            except BaseException:
                await client.aclose()
                raise
            await self._drop(owner)
            self._clients[owner] = (client, monotonic())
        return await self.status(owner)

    async def request(self, owner, msg):
        """Run one action with the stored account revision and verified identity."""
        async with self._locks[owner]:
            record = await self._read(owner)
            if not record or msg.get("revision") != record.get("revision"):
                raise AccountError("account_changed")
            if msg["action"] == "disconnect":
                await self._save(owner, None)
                await self._drop(owner)
                return await self.status(owner)
            if not record.get("token"):
                raise AccountError("not_connected")
            try:
                return await self._execute(owner, record, msg)
            except TrackUnavailable:
                raise AccountError("track_unavailable") from None
            except PersonalAuthError:
                await self._save(owner, {"expired": True, "revision": uuid4().hex})
                await self._drop(owner)
                raise AccountError("expired") from None

    async def _external_lyrics(self, owner, revision, tid, duration, native):
        """Only send metadata from the verified account's exact track to LRCLIB."""
        try:
            async with asyncio.timeout(4), self._locks[owner]:
                record = await self._read(owner)
                if not record.get("token") or record.get("revision") != revision:
                    return native
                client = await self._client(owner, record)
                cards = await client.get_tracks([tid])
            if len(cards) != 1 or str(cards[0]["id"]) != tid:
                return native
            card = cards[0]
            seconds = card["duration"]
            if duration is not None and not abs(duration - seconds) <= 2:
                return native
            # Revision namespaces the in-memory cache. The key stays local.
            return await self.fallback.resolve(
                native,
                track_id=f"{revision}:{tid}",
                artist=", ".join(a["title"] for a in card["artists"]),
                title=card["title"],
                album=(card.get("album") or {}).get("title") or "",
                duration=seconds,
                enabled=True,
            )
        except Exception:
            return native

    async def karaoke(self, owner, fallback, duration, *, use_fallback=False, estimated=False):
        """Prefer exact-ID lyrics, preserving word timing. Never share them via the HA cache."""
        tid = fallback.get("track_id")
        if (
            fallback.get("source") in {"disabled", "instrumental", "unsupported"}
            or not isinstance(tid, str)
            or not re.fullmatch("[0-9]{1,20}", tid)
        ):
            return fallback
        try:
            async with asyncio.timeout(4):
                status = await self.status(owner)
                revision = status["revision"]
                if not status["connected"] or fallback.get("revision", revision) != revision:
                    return fallback
                data = await self.request(
                    owner, {"action": "lyrics", "content_id": tid, "revision": status["revision"]}
                )
            text = (data.get("lyrics") or "")[:65536]
            timed = parse_lrc(text) if text.count("[") <= 1000 else None
            yrc = text if re.search(r"(?m)^\[\d+,\d+\]\(\d+,\d+,\d+\)", text) else None
            native = Lyrics(text, text if timed else None, False, "Zvuk", timed, yrc)
            old = fallback.get("lines") or []
            lyrics = native
            if (
                use_fallback is True
                and not timed
                and not yrc
                and data.get("type") != "instrumental"
                and not any(row.get("words") or row.get("start") is not None for row in old)
            ):
                lyrics = await self._external_lyrics(owner, revision, tid, duration, native)
            if status != await self.status(owner):
                return fallback
            lines = karaoke_lines(lyrics, duration, estimated=estimated)
            if not lines:
                return fallback
            result = dict(fallback)
            if any(row.get("words") for row in old) or (
                old and old[0].get("start") is not None and not (timed or yrc)
            ):
                result["original"] = "\n".join(line["text"] for line in lines)
            elif lyrics.source == "lrclib":
                result.update(source="LRCLIB", lines=lines)
                if text:
                    result["original"] = text
            else:
                result.update(source="Zvuk", lines=lines)
            if translation := data.get("translation"):
                result["translation"] = translation[:65536]
            return result
        except Exception:
            return fallback

    async def _client(self, owner, record):
        cached = self._clients.get(owner)
        if cached and monotonic() - cached[1] < 300:
            return cached[0]
        await self._drop(owner)
        client = await asyncio.to_thread(self._factory, record["token"])
        try:
            if await client.validate() != record["profile"]:
                raise PersonalAuthError("profile_changed")
        except BaseException:
            await client.aclose()
            raise
        self._clients[owner] = (client, monotonic())
        return client

    async def _execute(self, owner, record, msg):
        action = msg["action"]
        kind = msg.get("kind")
        cid = msg.get("content_id", "")
        enabled = msg.get("enabled")
        if action in {"favorite", "hide", "visibility"} and type(enabled) is not bool:
            raise AccountError("invalid_args")
        if action in {"membership", "favorite", "hide", "visibility"}:
            if not re.fullmatch(r"[1-9][0-9]{0,19}", cid):
                raise AccountError("invalid_args")
            if action != "visibility" and kind not in {*features.COLLECTIONS, "podcast"}:
                raise AccountError("invalid_args")
            if action == "hide" and kind not in {"track", "artist"}:
                raise AccountError("invalid_args")
        client = await self._client(owner, record)
        if action == "_stream":
            if kind in ("episode", "chapter"):
                return await client.spoken_stream(cid, kind)
            return await client.stream(cid)
        if action in ("sync", "library", "profile", "membership"):
            data = record.get("library")
            if action == "sync" or data is None:
                data = _validate(await client.collection())
                record = {**record, "library": data, "synced_at": datetime.now(UTC).isoformat()}
                await self._save(owner, record)
            if action == "sync":
                return await self.status(owner)
            if action == "profile":
                return await features.profile(client, record)
            if action == "membership":
                return await features.membership(client, record, kind, cid)
            return await library_page(client, data, msg)
        if action == "statistics":
            return await features.statistics(client)
        if action == "hidden":
            return await features.hidden_page(client, msg.get("offset", 0))
        if action == "episodes":
            return await client.listened_episodes()
        if action == "podcasts":
            return await client.podcasts()
        if action == "favorite":
            await client.set_collection(kind, cid, enabled)
            if key := features.COLLECTIONS.get(kind):
                await self._update_snapshot(owner, record, key, cid, enabled)
            return {"enabled": enabled}
        if action == "hide":
            await client.set_hidden(kind, cid, enabled)
            return {"enabled": enabled}
        if action == "visibility":
            await client.set_playlist_public(cid, enabled)
            return {"enabled": enabled}
        if action == "gigamix":
            return await client.gigamix(
                msg.get("prompt"),
                cursor=msg.get("cursor"),
                remake=msg.get("remake", False),
                confirm=msg.get("confirm", False),
            )
        if action == "atlas":
            return await client.atlas(
                msg.get("island"),
                wave=msg.get("wave", False),
                cursor=msg.get("cursor"),
                confirm=msg.get("confirm", False),
            )
        if action == "flow":
            return await client.flow(
                **{key: msg[key] for key in ("options", "feedback") if key in msg}
            )
        if action == "recommendations":
            return await client.recommendations()
        if action == "playlists":
            return await client.playlists()
        if action == "lyrics":
            # _client revalidates the session even for cache hits. The caller holds
            # the owner lock, so concurrent karaoke views share the same request.
            key = (owner, record["revision"], cid)
            cached = self._lyrics.get(key)
            if cached and monotonic() - cached[0] < 3600:
                self._lyrics.move_to_end(key)
                return cached[1].copy()
            data = await client.lyrics(cid)
            if (
                data.get("lyrics")
                and sum(len(data.get(k) or "") for k in ("lyrics", "translation")) <= 131072
            ):
                self._lyrics[key] = (monotonic(), data.copy())
                self._lyrics.move_to_end(key)
                if len(self._lyrics) > 64:
                    self._lyrics.popitem(last=False)
            return data
        result = await playlist_request(client, msg)
        if action in {"create", "delete"}:
            await self._update_snapshot(
                owner, record, "playlists", str(result["id"]), action == "create"
            )
        return result

    async def _update_snapshot(self, owner, record, key, cid, enabled):
        """Reflect confirmed writes locally without replaying the remote operation."""
        if "library" not in record:
            return
        data = record["library"]
        ids = [item for item in data[key] if item != cid]
        if enabled:
            ids.insert(0, cid)
        await self._save(owner, {**record, "library": {**data, key: ids[:2000]}})


def _edit_revision(page):
    ids = page.get("edit_ids")
    if page.get("owned") is not True or not isinstance(ids, list):
        return None
    return hashlib.sha256(",".join(ids).encode()).hexdigest()


async def playlist_request(client, msg):
    action = msg["action"]
    title = msg.get("title", "").strip()
    ids = msg.get("track_ids")
    pid = msg.get("content_id", "")
    if action in ("create", "rename") and not 1 <= len(title) <= 100:
        raise AccountError("invalid_args")
    if action == "create":
        return await client.create_playlist(title, ids or [])
    if not re.fullmatch(r"[0-9]{1,20}", pid):
        raise AccountError("invalid_args")
    if action == "playlist":
        data = await client.playlist(pid, msg.get("offset", 0))
        return {**data, "edit_revision": _edit_revision(data)}
    if action == "rename":
        await client.rename_playlist(pid, title)
    elif action == "delete":
        await client.delete_playlist(pid)
    elif action == "add" and ids:
        await client.add_tracks(pid, ids)
    elif action == "update" and ids is not None:
        page = await client.playlist(pid)
        current = _edit_revision(page)
        if not current or current != msg.get("edit_revision"):
            raise AccountError("playlist_changed")
        await client.update_playlist(pid, ids, expected_ids=page["edit_ids"])
    else:
        raise AccountError("invalid_args")
    return {"id": pid}
