"""Short-lived, administrator-scoped snapshots of Zvuk operations."""

from __future__ import annotations

import asyncio
import math
import re
from collections import deque
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field
from itertools import count, islice
from time import monotonic, time

from zvuk_client import PersonalZvuk, ZvukClient, ZvukError

from .sdk_errors import sdk_error_key

TTL = 900
LIMIT = 100
_PARENT = ContextVar("zvuk_trace_parent", default=None)
# Only documented music data crosses this boundary. In particular do not record
# headers, session/account identity, URLs, signed tickets, text or error messages.
_FIELDS = frozenset(
    """
type action source sources kind media_kind playlist_type content_id content_ids chapter_id
counts unique followers following synced_at allow_explicit is_active subscription_until
track_id track_ids playlist_id release_id artist_id id ids player destination entity_id
media_content_type platform query limit offset next_offset index to_index count total
title subtitle artists artist album release tracks track albums releases playlists playlist
books book chapters podcasts podcast episodes stations items data results search best
getBooks getTracks getArtists getReleases getPlaylists getEpisodes getPodcasts getChapters
mediaContents __typename duration position seconds next_page page pageSize pageNumber
available explicit isExplicit childParam recording enabled ready connected expired
can_import restorable transcode active confirmed accepted success state playing buffering
shuffle repeat options genres genre energy mood popular language vocal content_filter
section seed quick minutes mode format status features resume_chapter resume
lyrics fallback estimated has_lyrics has_flac liked hidden favorite favorites history
recommendations collections labels waves radio grid grids rows bookmark queue
revision_changed stream high mid preview quality is_available __truncated__
""".split()
)
_UNSAFE = re.compile(
    r"(?i)(?://|^[/\\]|@|bearer\s|(?:signature|auth|token|key|cookie|secret|password|ticket|sig)\s*[:=]|[a-z0-9_+-]{32,})"
)
_CODE = re.compile(r"[a-z][a-z0-9_]{0,47}")
_OPERATION = re.compile(r"\b(?:query|mutation)\s+([A-Za-z0-9_]{1,70})")


def snapshot(value):
    """Bound work as well as output size. Never stringify an unknown object."""
    left = 240
    chars = 6000
    truncated = False

    def safe(obj, key="", depth=0):
        nonlocal left, chars, truncated
        if depth > 8 or left <= 0 or chars <= 0:
            truncated = True
            return None
        left -= 1
        if isinstance(obj, dict):
            result = {}
            for k, item in islice(obj.items(), 128):
                if left <= 0 or chars <= 0:
                    truncated = True
                    break
                if k not in _FIELDS:
                    continue
                if k in ("stream", "high", "mid", "preview", "lyrics") and not isinstance(
                    item, dict
                ):
                    result[k] = bool(item)
                else:
                    result[k] = safe(item, k, depth + 1)
            return result
        if isinstance(obj, (tuple, list)):
            result = []
            for item in obj[:40]:
                if left <= 0 or chars <= 0:
                    break
                result.append(safe(item, key, depth + 1))
            if len(result) != len(obj):
                truncated = True
            return result
        if isinstance(obj, str):
            if key == "type" and re.fullmatch(r"zvuk/[a-z_]+", obj):
                return obj
            if key in ("entity_id", "player", "destination") and re.fullmatch(
                r"media_player\.[a-z0-9_]{1,240}", obj
            ):
                return obj
            if len(obj) > 200 or _UNSAFE.search(obj):
                return "…"
            chars -= len(obj)
            return obj
        if isinstance(obj, (bool, int)) or (isinstance(obj, float) and math.isfinite(obj)):
            return obj
        return None

    try:
        cleaned = safe(value)
        if truncated and isinstance(cleaned, dict):
            cleaned["__truncated__"] = True
        return cleaned
    except Exception:
        return {"__truncated__": True}


@dataclass
class Session:
    timer: asyncio.TimerHandle
    until: int
    rows: deque = field(default_factory=lambda: deque(maxlen=LIMIT))
    active: bool = True
    generation: int = 0


def error_code(exc):
    if isinstance(exc, ZvukError):
        return sdk_error_key(exc)
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, asyncio.CancelledError):
        return "cancelled"
    for key in (getattr(exc, "translation_key", None), getattr(exc, "code", None)):
        if isinstance(key, str) and _CODE.fullmatch(key):
            return key
    if type(exc).__name__ == "AccountError" and _CODE.fullmatch(str(exc)):
        return str(exc)
    return "zvuk_error"


class Journal:
    def __init__(self):
        self.sessions = {}
        self.sequence = count(1)

    def expire(self, owner):
        if session := self.sessions.pop(owner, None):
            session.timer.cancel()
            session.rows.clear()

    def close(self):
        for owner in list(self.sessions):
            self.expire(owner)

    def control(self, owner, action):
        session = self.sessions.get(owner)
        if action == "start" and not (session and session.active):
            if session:
                session.timer.cancel()
            timer = asyncio.get_running_loop().call_later(TTL, self.expire, owner)
            self.sessions[owner] = session = Session(
                timer, int(time()) + TTL, **({"rows": session.rows} if session else {})
            )
        elif action == "stop" and session:
            session.active = False
            session.generation += 1
        elif action == "clear" and session:
            session.rows.clear()
            session.generation += 1
        return {
            "active": bool(session and session.active),
            "until": session.until if session else None,
            "limit": LIMIT,
            "rows": [
                {k: v for k, v in row.items() if k not in ("request", "response")}
                for row in session.rows
            ]
            if session
            else [],
        }

    def detail(self, owner, row_id):
        if session := self.sessions.get(owner):
            return next((row for row in session.rows if row["id"] == row_id), None)
        return None

    @contextmanager
    def trace(self, owner, operation, request, *, probe=False):
        """Group nested SDK and player calls without sharing them between HA users."""
        recipients = [
            (uid, session, session.generation)
            for uid, session in self.sessions.items()
            if session.active and (owner == uid or owner is None)
        ]
        if not recipients and not probe:
            yield {}
            return
        parent = _PARENT.get()
        row_id = next(self.sequence)
        group = parent[2] if parent and parent[:2] == (self, owner) else row_id
        token = _PARENT.set((self, owner, group))
        started = monotonic()
        clean = snapshot(request)
        row = {
            "id": row_id,
            "group": group,
            "time": int(time() * 1000),
            "operation": operation,
            "request": clean,
            "ok": True,
            "error": None,
            "player": clean.get("player") or clean.get("entity_id") or "",
            "action": next(
                (
                    clean[k]
                    for k in ("action", "source", "kind", "section")
                    if isinstance(clean.get(k), str)
                ),
                "",
            ),
            "content_id": clean.get("content_id")
            or clean.get("track_id")
            or clean.get("playlist_id")
            or "",
        }
        try:
            yield row
        except BaseException as exc:
            row.update(ok=False, error=error_code(exc))
            raise
        finally:
            _PARENT.reset(token)
            row["ms"] = round((monotonic() - started) * 1000, 1)
            row["response"] = snapshot(row.get("response"))
            for uid, session, generation in recipients:
                if (
                    session is self.sessions.get(uid)
                    and session.active
                    and generation == session.generation
                ):
                    session.rows.appendleft(row)


def trace(hass, owner, operation, request):
    journal = hass.data.get("zvuk.journal")
    if journal is None or not journal.sessions:
        return nullcontext({})
    return journal.trace(owner, operation, request)


def _cloud(name, data):
    if parent := _PARENT.get():
        journal, owner, _ = parent
        return journal.trace(owner, name, data)
    return nullcontext({})


def _name(document):
    match = _OPERATION.search(document)
    return "GraphQL · " + (match[1] if match else "Zvuk")


class Catalogue(ZvukClient):
    """Observe parsed GraphQL, preserving the SDK's own transport, cache and retries."""

    async def _graphql(self, query, variables, *, strict=False):
        with _cloud(_name(query), variables) as span:
            result = await super()._graphql(query, variables, strict=strict)
            span["response"] = result
            return result


class Personal(PersonalZvuk):
    async def _request(self, path, *, payload=None, raw=False, **params):
        doc = (payload or {}).get("query") if isinstance(payload, dict) else None
        operation = _name(doc) if isinstance(doc, str) else "REST · Zvuk"
        data = payload.get("variables", {}) if doc else params
        with _cloud(operation, data) as span:
            result = await super()._request(path, payload=payload, raw=raw, **params)
            span["response"] = result
            return result
