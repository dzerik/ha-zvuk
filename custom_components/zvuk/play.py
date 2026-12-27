"""Validate and dispatch one music automation to a single registered player."""

from __future__ import annotations

import asyncio
import re

import voluptuous as vol
from homeassistant.core import Context
from homeassistant.helpers import config_validation as cv
from zvuk_client.spoken_catalogue import spoken_request

from .access import target
from .music_account import AccountError
from .play_sources import MAX_PARTS, MAX_TRACKS, resolve_tracks
from .queue_store import OPTIONS
from .radio import play_station
from .runtime import runtime

MULTI = {
    "artist",
    "release",
    "playlist",
    "personal_playlist",
    "track",
    "related",
    "radio_track",
    "radio_release",
    "radio_artist",
    "radio_playlist",
    "named_wave",
}
SPOKEN = {"book", "chapter", "podcast", "episode"}
SINGLE = SPOKEN | {"station"}
KINDS = (
    MULTI
    | SINGLE
    | {"tracks", "search", "favorites", "history", "wave", "kids", "personal", "recommendations"}
)
NATIVE = {
    "track": "track",
    "release": "release",
    "playlist": "playlist",
    "artist": "artist",
    "book": "abook",
    "chapter": "chapter",
    "podcast": "podcast",
}


def _positive(v):
    if not isinstance(v, (int, str)) or not re.fullmatch(r"[1-9][0-9]{0,19}", str(v)):
        raise vol.Invalid("Invalid Zvuk ID")
    return str(v)


def _limit(v):
    if type(v) is not int or not 1 <= v <= MAX_TRACKS:
        raise vol.Invalid("Invalid track limit")
    return v


def _query(value):
    if not isinstance(value, str) or not 1 <= len(value.strip()) <= 200:
        raise vol.Invalid("Invalid query")
    return value.strip()


_PART = {
    vol.Required("source"): vol.In(sorted(KINDS)),
    vol.Optional("content_id"): _positive,
    vol.Optional("content_ids"): vol.All([_positive], vol.Length(min=1, max=MAX_PARTS)),
    vol.Optional("query"): _query,
    vol.Optional("track_ids"): vol.All([_positive], vol.Length(min=1, max=MAX_TRACKS)),
    vol.Optional("options"): OPTIONS,
    vol.Optional("resume"): bool,
}


def _validate_part(data):
    kind = data["source"]
    fields = set(data) - {"source"}
    valid = False
    if kind in MULTI:
        valid = fields in ({"content_id"}, {"content_ids"})
    elif kind in SINGLE:
        valid = fields == {"content_id"} or (kind == "book" and fields == {"content_id", "resume"})
    elif kind == "recommendations":
        valid = fields <= {"content_id"}
    elif kind in {"tracks", "search"}:
        valid = fields == ({"track_ids"} if kind == "tracks" else {"query"})
    elif kind in {"wave", "personal"}:
        valid = fields <= {"options"}
        opts = data.get("options", {})
        if kind == "wave" and (
            set(opts) - {"energy", "mood", "popular"} or opts.get("popular", 0) not in (0, 1)
        ):
            valid = False
        if kind == "wave" and "popular" in opts:
            opts["popular"] = int(opts["popular"])
    else:
        valid = not fields
    if not valid:
        raise vol.Invalid("Incompatible fields for source")
    return data


def _validate(data):
    if "sources" in data:
        if set(data) & {
            "source",
            "content_id",
            "content_ids",
            "track_ids",
            "query",
            "options",
            "resume",
        }:
            raise vol.Invalid("Supply either a source or a list of sources")
        if any(s["source"] in SINGLE for s in data["sources"]):
            raise vol.Invalid("A spoken item or station needs a dedicated output")
        if sum(len(s.get("content_ids", [None])) for s in data["sources"]) > MAX_PARTS:
            raise vol.Invalid("Too many sources")
    else:
        if "source" not in data:
            raise vol.Invalid("Source is required")
        _validate_part({k: v for k, v in data.items() if k in _PART})
        if data["source"] in SINGLE:
            if (
                "limit" in data
                or data.get("shuffle")
                or data.get("content_filter", "default") != "default"
            ):
                raise vol.Invalid("Cannot filter, shuffle or limit this source")
            if data["source"] == "station" and data.get("transcode"):
                raise vol.Invalid("Cannot transcode a live station")
    return data


PLAY_SCHEMA = vol.All(
    vol.Schema(
        {
            **{vol.Optional(str(k)): v for k, v in _PART.items()},
            vol.Required("player"): cv.entity_domain("media_player"),
            vol.Optional("sources"): vol.All(
                [vol.All(vol.Schema(_PART), _validate_part)], vol.Length(min=1, max=MAX_PARTS)
            ),
            vol.Optional("limit"): _limit,
            vol.Optional("transcode"): bool,
            vol.Optional("shuffle"): bool,
            vol.Optional("content_filter"): vol.In(["default", "clean", "kids"]),
        }
    ),
    _validate,
)


async def _native(hass, context, destination, data):
    kind = data.get("source")
    if (
        kind not in NATIVE
        and kind != "search"
        or not destination.device_id
        or "content_ids" in data
        or "limit" in data
        or data.get("shuffle")
        or data.get("content_filter", "default") != "default"
        or data.get("transcode")
        or data.get("resume")
    ):
        raise AccountError("invalid_player")
    if not hass.services.has_service("sboom_ha", "play_music"):
        raise AccountError("sboom_missing")
    if kind == "search":
        async with asyncio.timeout(90):
            page = await runtime(hass).catalogue.search(data["query"], limit=1)
        if await target(hass, context, destination.entity_id) != destination:
            raise AccountError("invalid_player")
        best = page.get("best") or {}
        types = ("artist", "release", "track", "playlist")
        if best.get("type") in types and best.get("id"):
            kind, content_id = best["type"], best["id"]
        else:
            for candidate in types:
                if rows := page.get(candidate + "s"):
                    kind, content_id = candidate, rows[0]["id"]
                    break
            else:
                raise AccountError("empty_selection")
    else:
        content_id = data["content_id"]
    params = {"id": _positive(content_id), "kind": NATIVE[kind]}
    await hass.services.async_call(
        "sboom_ha",
        "play_music",
        {"device_id": destination.device_id, **params},
        blocking=True,
        context=context,
    )


async def _speech(service, owner, data):
    kind = data["source"]
    cid = data["content_id"]
    message = {"spoken_kind": "chapter" if kind in {"book", "chapter"} else "episode"}
    if kind in {"book", "podcast"}:
        mark = await service.queues.bookmark(owner, cid) if data.get("resume") else None
        if mark:
            cid = mark["chapter_id"]
            message["resume_chapter"] = True
        else:
            offset = 0
            for _ in range(64):
                page = await spoken_request(
                    service.catalogue, {"action": kind, "content_id": cid, "offset": offset}
                )
                if page.get("items"):
                    cid = str(page["items"][0]["id"])
                    break
                after = page.get("next_offset")
                if type(after) is not int or after <= offset:
                    raise AccountError("empty_selection")
                offset = after
            else:
                raise AccountError("section_unavailable")
    return {**message, "track_ids": [_positive(cid)]}


def _modified(data):
    return (
        "limit" in data or data.get("shuffle") or data.get("content_filter", "default") != "default"
    )


async def _native_profile(service, data, owner, revision, verify):
    """Feed SBoom IDs in small pages. Only personal radio can request new recommendations."""
    hass = service.hass
    start = hass.data.get("sboom_ha.play_personal")
    if not callable(start):
        raise AccountError("sboom_missing")
    user = await hass.auth.async_get_user(owner)
    options = data.get("options", {})
    ids = None
    if data.get("source") != "personal" or _modified(data):
        ids = await resolve_tracks(service, owner, revision, data)

    async def flow():
        await verify()
        if ids is None:
            request = {"action": "flow", "revision": revision}
            if options:
                request["options"] = options
            page = await service.accounts.request(owner, request)
        else:
            batch = ids[:40]
            cards = await service.catalogue.get_tracks(batch) if batch else []
            by_id = {str(card["id"]): card for card in cards}
            rows = [by_id.get(tid, {"id": tid}) for tid in batch]
            del ids[: len(batch)]
            source = "favorites" if data.get("source") == "favorites" else "selection"
            page = {"tracks": rows, "source": source, "last": not ids}
        await verify()
        return page

    await verify()
    try:
        await start(data["player"], user, flow, verify)
    except (ValueError, PermissionError):
        raise AccountError("invalid_player") from None


async def play(call):
    """Resolve the current account afresh, then pin it through queue dispatch."""
    hass, context, data = call.hass, call.context, call.data
    player = data["player"]
    destination = await target(hass, context, player)
    if destination.native:
        kind = data.get("source")
        if data.get("transcode") or kind in {"station", "episode"}:
            raise AccountError("invalid_player")
        if kind in {"book", "chapter", "podcast"} or (
            (kind in NATIVE or kind == "search")
            and "content_ids" not in data
            and not _modified(data)
        ):
            return await _native(hass, context, destination, data)
    service = runtime(hass)
    delegated = context.user_id is None
    if delegated:
        owner, revision = await service.accounts.automation_owner(destination)
        context = Context(user_id=owner, parent_id=context.id)
        if await target(hass, context, player) != destination:
            raise AccountError("invalid_player")
    else:
        owner = context.user_id
        state = await service.accounts.status(owner)
        revision = state["revision"]
        if not state["connected"] and data.get("source") != "station":
            raise AccountError("not_connected")

    async def verify():
        if service.closed or await target(hass, context, player) != destination:
            raise AccountError("invalid_player")
        if delegated and await service.accounts.automation_owner(destination) != (owner, revision):
            raise AccountError("account_changed")
        if (await service.accounts.status(owner))["revision"] != revision:
            raise AccountError("account_changed")

    if destination.native:
        async with asyncio.timeout(90):
            await _native_profile(service, data, owner, revision, verify)
        return

    kind = data.get("source", "mix")
    if kind == "station":
        await play_station(hass, service, context, player, data["content_id"], verify=verify)
        return
    source = {"kind": kind}
    if "content_id" in data:
        source["id"] = data["content_id"]
    msg = {
        "action": "start",
        "player": player,
        "source": source,
        "transcode": data.get("transcode", False),
    }
    async with asyncio.timeout(90):
        if kind in SPOKEN:
            msg.update(await _speech(service, owner, data))
        elif kind == "personal" and not _modified(data):
            msg.update(action="personal", options=data.get("options", {}))
        else:
            msg["track_ids"] = await resolve_tracks(service, owner, revision, data)
    await verify()
    await service.queues.request(context, msg, grant=(destination, revision), verify=verify)
