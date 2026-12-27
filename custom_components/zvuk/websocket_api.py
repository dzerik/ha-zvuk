"""Authenticated SberStack APIs, also usable independently of the panel."""

from __future__ import annotations

import asyncio

import voluptuous as vol
from homeassistant.components import websocket_api
from homeassistant.exceptions import Unauthorized
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.translation import async_get_translations
from zvuk_client import ZvukError
from zvuk_client.spoken_catalogue import spoken_request

from .access import target
from .const import DOMAIN
from .debug import trace
from .debug_requests import debug_command
from .music_account import AccountError, get_accounts
from .music_library import library_request
from .play_sources import automation_catalogue
from .queue_store import OPTIONS, SOURCE
from .runtime import runtime
from .sdk_errors import sdk_error_key
from .zvuk_export import export_status, export_track

_ID = vol.All(str, vol.Match(r"^[1-9][0-9]{0,19}\Z"))
_OFFSET = vol.All(int, vol.Range(min=0, max=100000))
_QUERY = vol.All(str, vol.Length(min=1, max=200))
_REVISION = vol.All(str, vol.Length(max=32))
_INDEX = vol.All(int, vol.Range(min=0, max=1999))
_TYPES = {
    "debug": {
        vol.Required("action"): vol.In(("list", "start", "stop", "clear", "detail", "run")),
        vol.Optional("row_id"): vol.All(int, vol.Range(min=1)),
        vol.Optional("request"): dict,
    },
    "discover": {
        vol.Required("section"): vol.All(
            str, vol.Match(r"^(?:main|new|genres|editorial|radio|related|[a-z0-9_]{1,48}_grid)\Z")
        ),
        vol.Optional("content_id"): _ID,
        vol.Optional("offset"): _OFFSET,
    },
    "station": {
        vol.Required("player"): cv.entity_domain("media_player"),
        vol.Required("content_id"): _ID,
    },
    "mix": {
        vol.Required("action"): vol.In(("gigamix", "atlas")),
        vol.Required("revision"): _REVISION,
        vol.Optional("prompt"): vol.All(str, vol.Length(min=1, max=500)),
        vol.Optional("cursor"): vol.All(str, vol.Length(min=1, max=2048)),
        vol.Optional("island"): vol.All(str, vol.Length(min=36, max=36)),
        vol.Optional("wave"): bool,
        vol.Optional("remake"): bool,
        vol.Optional("confirm"): bool,
    },
    "capabilities": {},
    "automation_catalogue": {},
    "search": {
        vol.Required("query"): _QUERY,
        vol.Optional("quick"): bool,
        vol.Optional("limit"): vol.All(int, vol.Range(min=1, max=100)),
    },
    "artist": {vol.Required("content_id"): _ID},
    "release": {vol.Required("content_id"): _ID},
    "track_meta": {vol.Required("ids"): vol.All([_ID], vol.Length(min=1, max=200))},
    "music": {
        vol.Required("action"): vol.In(
            (
                "discover",
                "playlist",
                "discography",
                "resolve",
                "library",
                "disconnect_library",
                "sync_library",
                "spoken_search",
                "book",
                "podcast",
                "radio",
            )
        ),
        vol.Optional("query"): _QUERY,
        vol.Optional("content_id"): _ID,
        vol.Optional("offset"): _OFFSET,
        vol.Optional("cursor"): vol.Any(None, vol.All(str, vol.Length(max=2048))),
        vol.Optional("url"): vol.All(str, vol.Length(max=2048)),
        vol.Optional("section"): vol.In(("favorites", "history", "playlists")),
        vol.Optional("collection"): dict,
        vol.Optional("revision"): _REVISION,
        vol.Optional("kind"): vol.In(("artist", "track", "wave")),
        vol.Optional("seed"): _ID,
        vol.Optional("energy"): vol.Any(int, float),
        vol.Optional("mood"): vol.Any(int, float),
        vol.Optional("popular"): vol.Any(int, None),
    },
    "account": {
        vol.Required("action"): vol.In(
            (
                "status",
                "import_sboom",
                "sync",
                "disconnect",
                "recommendations",
                "playlists",
                "playlist",
                "create",
                "rename",
                "add",
                "update",
                "delete",
                "profile",
                "statistics",
                "membership",
                "favorite",
                "hide",
                "hidden",
                "episodes",
                "podcasts",
                "visibility",
                "export",
                "flow",
                "lyrics",
            )
        ),
        vol.Optional("kind"): vol.In(("track", "artist", "release", "playlist", "podcast")),
        vol.Optional("enabled"): bool,
        vol.Optional("revision"): _REVISION,
        vol.Optional("content_id"): _ID,
        vol.Optional("title"): vol.All(str, vol.Length(min=1, max=100)),
        vol.Optional("track_ids"): vol.All(vol.Length(max=2000), [_ID]),
        vol.Optional("offset"): _OFFSET,
        vol.Optional("edit_revision"): vol.All(str, vol.Length(min=64, max=64)),
    },
    "spoken_play": {
        vol.Optional("source"): SOURCE,
        vol.Optional("resume_chapter"): bool,
        vol.Required("player"): cv.entity_domain("media_player"),
        vol.Required("content_id"): _ID,
        vol.Required("kind"): vol.In(("chapter", "episode")),
        vol.Optional("transcode"): bool,
    },
    "current": {
        vol.Optional("estimated"): bool,
        vol.Optional("fallback"): bool,
        vol.Required("player"): cv.entity_domain("media_player"),
        vol.Optional("lyrics"): bool,
    },
    "delivery": {
        vol.Required("player"): cv.entity_domain("media_player"),
        vol.Optional("mode"): vol.In(("direct", "proxy")),
    },
    "sleep": {
        vol.Required("player"): cv.entity_domain("media_player"),
        vol.Optional("minutes"): vol.In((0, 15, 30, 45, 60, 90)),
    },
    "recovery": {vol.Required("player"): cv.entity_domain("media_player")},
    "queue": {
        vol.Required("player"): cv.entity_domain("media_player"),
        vol.Required("action"): vol.In(
            (
                "status",
                "start",
                "personal",
                "enqueue",
                "move",
                "remove",
                "clear",
                "next",
                "previous",
                "resume",
                "select",
                "transfer",
                "restore",
                "configure",
            )
        ),
        vol.Optional("source"): SOURCE,
        vol.Optional("options"): OPTIONS,
        vol.Optional("destination"): cv.entity_domain("media_player"),
        vol.Optional("track_id"): _ID,
        vol.Optional("index"): _INDEX,
        vol.Optional("to_index"): _INDEX,
        vol.Optional("track_ids"): vol.All(vol.Length(min=1, max=2000), [_ID]),
        vol.Optional("revision"): _REVISION,
        vol.Optional("transcode"): bool,
    },
}


async def _music(hass, client, owner, msg):
    action = msg["action"]
    if action in ("library", "disconnect_library", "sync_library"):
        accounts = get_accounts(hass)
        status = await accounts.status(owner)
        if status["connected"] and action == "library":
            return await accounts.request(owner, {**msg, "revision": status["revision"]})
        return await library_request(hass, client, owner, msg)
    if action in ("spoken_search", "book", "podcast"):
        return await spoken_request(client, msg)
    if action == "discover":
        return await client.get_discover()
    if action == "radio":
        return await client.get_radio(
            msg.get("kind", "wave"),
            msg.get("seed", ""),
            msg.get("offset", 0),
            msg.get("mood", 0.5),
            msg.get("energy", 0.5),
            msg.get("popular"),
        )
    if action == "resolve":
        link = await client.resolve_link(msg.get("url", ""))
        if not link:
            raise AccountError("invalid_args")
        kind, _, cid = link
        if kind != "podcast":
            try:
                async with asyncio.timeout(3):
                    if cards := await client.get_cards(kind, [cid]):
                        return cards[0]
            except Exception:
                pass
        return {"id": cid, "type": kind, "pt": kind, "title": f"Zvuk · {cid}"}
    if not (cid := msg.get("content_id")):
        raise AccountError("invalid_args")
    if action == "playlist":
        return await client.get_playlist(cid, msg.get("offset", 0))
    return await client.get_discography(cid, msg.get("cursor"))


async def _account(hass, user, msg):
    accounts = get_accounts(hass)
    owner = user.id
    action = msg["action"]
    if action == "status":
        return await accounts.public_status(owner)
    if action == "import_sboom":
        return await accounts.import_sboom(owner, msg.get("revision"))
    if action == "export":
        if not user.is_admin:
            raise AccountError("unauthorized")
        state = await accounts.status(owner)
        if not state["connected"] or state["revision"] != msg.get("revision"):
            raise AccountError("account_changed")
        return await export_track(hass, msg.get("content_id", ""))
    result = await accounts.request(owner, msg)
    if action == "membership" and user.is_admin and msg.get("kind") == "track":
        result["export"] = await export_status(hass, msg["content_id"])
    return result


async def _dispatch(hass, connection, msg):
    user = connection.user
    if not user or not user.is_active or user.system_generated:
        raise AccountError("unauthorized")
    command = msg["type"].split("/")[1]
    if command == "capabilities":
        ready = bool(hass.config_entries.async_loaded_entries(DOMAIN))
        return {
            "version": 1,
            "ready": ready,
            "features": ["music", "catalogue", "account", "stream", "automations", "diagnostics"]
            if ready
            else [],
        }
    if command == "account":
        return await _account(hass, user, msg)
    service = runtime(hass)
    client = service.catalogue
    if command == "debug":
        return await debug_command(service, connection, msg, _TYPES, _dispatch)
    if command == "automation_catalogue":
        result = await automation_catalogue(service, user)
        result["sboom_personal"] = callable(hass.data.get("sboom_ha.play_personal"))
        return result
    if command == "discover":
        section = msg["section"]
        if section == "radio":
            return {"stations": await client.discover.stations(offset=msg.get("offset", 0))}
        if section == "related":
            return {"tracks": await client.discover.related(msg.get("content_id", ""))}
        return await client.discover.grid(section)
    if command == "station":
        from .radio import play_station

        return await play_station(
            hass, service, connection.context(msg), msg["player"], msg["content_id"]
        )
    if command == "mix":
        return await service.accounts.request(user.id, msg)
    if command == "music":
        page = await _music(hass, client, user.id, msg)
        if msg["action"] == "book" and msg.get("content_id"):
            mark = await service.queues.bookmark(user.id, msg["content_id"])
            if mark:
                return {**page, "bookmark": mark}
        return page
    if command == "delivery":
        station = await target(hass, connection.context(msg), msg["player"])
        mode = await service.accounts.station_delivery(user.id, station, msg.get("mode"))
        return {"mode": mode}
    if command == "spoken_play":
        source = msg.get("source")
        if (
            source is not None
            and (
                msg["kind"] != "chapter"
                or source["kind"] != "book"
                or not source.get("id", "").isdecimal()
            )
        ) or (msg.get("resume_chapter") and not source):
            raise AccountError("invalid_args")
        await service.queues.request(
            connection.context(msg),
            {
                "player": msg["player"],
                "action": "start",
                "spoken_kind": msg["kind"],
                **(
                    {"source": source, "resume_chapter": msg.get("resume_chapter", False)}
                    if source
                    else {}
                ),
                "track_ids": [msg["content_id"]],
                "transcode": msg.get("transcode", False),
            },
        )
        return {"success": True}
    if command == "sleep":
        return await service.queues.sleep(
            connection.context(msg), msg["player"], msg.get("minutes")
        )
    if command == "current":
        context, player = connection.context(msg), msg["player"]
        track = await service.queues.current(context, player)
        if track.get("track_id") and msg.get("lyrics"):
            duration = hass.states.get(player).attributes.get("media_duration")
            if not isinstance(duration, (int, float)):
                duration = None
            result = await service.accounts.karaoke(
                user.id,
                {"track_id": track["track_id"], "revision": track["revision"], "lines": []},
                duration,
                use_fallback=msg.get("fallback", False),
                estimated=msg.get("estimated", False),
            )
            if track != await service.queues.current(context, player):
                return {}
            return result
        return track
    if command == "recovery":
        snapshot = await service.queues.request(
            connection.context(msg), {"player": msg["player"], "action": "status"}
        )
        if not snapshot.get("restorable"):
            return {}
        return {
            key: snapshot[key] for key in ("source", "index", "position", "revision", "restorable")
        }
    if command == "queue":
        return await service.queues.request(connection.context(msg), msg)
    if command == "track_meta":
        return {"tracks": await client.get_tracks(msg["ids"])}
    if command == "artist":
        return await client.get_artist(msg["content_id"])
    if command == "release":
        return await client.get_release(msg["content_id"])
    query, limit = msg["query"], msg.get("limit", 8)
    if msg.get("quick"):
        data = await client.quick_search(query, limit=limit)
        if any(data.values()):
            return data
    return await client.search(query, limit=limit)


async def handle(hass, connection, msg):
    """Report only fixed errors. Never propagate network or provider exception text."""
    try:
        async with asyncio.timeout(
            110 if msg["type"] in ("zvuk/queue", "zvuk/spoken_play") else 45
        ):
            if msg["type"] in ("zvuk/debug", "zvuk/capabilities") or not connection.user:
                result = await _dispatch(hass, connection, msg)
            else:
                request = {key: value for key, value in msg.items() if key != "id"}
                with trace(hass, connection.user.id, msg["type"], request) as span:
                    result = await _dispatch(hass, connection, msg)
                    if result is None:
                        raise AccountError("not_found")
                    span["response"] = result
    except AccountError as error:
        code = str(error)
    except ZvukError as error:
        code = sdk_error_key(error)
    except Unauthorized:
        code = "unauthorized"
    except Exception:
        code = "zvuk_error"
    else:
        connection.send_result(msg["id"], result)
        return

    # HA clients can pick their own language. Supply a localized fallback for
    # panels which still display only the message field.
    translations = await async_get_translations(hass, hass.config.language, "exceptions", {DOMAIN})
    prefix = f"component.{DOMAIN}.exceptions."
    if f"{prefix}{code}.message" not in translations:
        code = "zvuk_error"
    reason = translations.get(f"{prefix}{code}.message", "The request to Zvuk failed.")
    connection.send_error(msg["id"], code, reason, translation_domain=DOMAIN, translation_key=code)


def register(hass):
    """Bind distinct validated schemas to a shared error and identity boundary."""
    for name, fields in _TYPES.items():
        handler = websocket_api.async_response(handle)
        schema = {vol.Required("type"): f"zvuk/{name}", **fields}
        websocket_api.async_register_command(hass, websocket_api.websocket_command(schema)(handler))
