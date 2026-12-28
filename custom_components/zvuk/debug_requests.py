"""Read-only operations supported by the Zvuk request editor."""

from __future__ import annotations

import asyncio

import voluptuous as vol

from .debug import error_code
from .music_account import AccountError

# Each probe reuses the normal WebSocket schema and dispatch, including HA ACLs.
# Never infer read access from an operation name or a client-side flag.
_READS = {
    "search": {None},
    "track_meta": {None},
    "artist": {None},
    "release": {None},
    "discover": {None},
    "automation_catalogue": {None},
    "current": {None},
    "recovery": {None},
    "queue": {"status"},
    "music": {
        "discover",
        "playlist",
        "discography",
        "library",
        "spoken_search",
        "book",
        "podcast",
        "radio",
    },
    "account": {
        "status",
        "profile",
        "statistics",
        "membership",
        "hidden",
        "episodes",
        "podcasts",
        "recommendations",
        "playlists",
        "playlist",
        "lyrics",
    },
}


def allowed(request):
    if not isinstance(request, dict) or not isinstance(request.get("type"), str):
        return False
    command = request["type"].removeprefix("zvuk/")
    action = request.get("action")
    return (
        request["type"].startswith("zvuk/")
        and command in _READS
        and (action is None or isinstance(action, str))
        and action in _READS[command]
        and not {"id", "revision", "edit_revision", "owner", "cursor", "collection"}
        & request.keys()
    )


def present(row):
    request = row["request"]
    return {
        **row,
        "replayable": row["operation"] == request.get("type")
        and allowed(request)
        and "…" not in str(request)
        and not request.get("__truncated__"),
    }


async def debug_command(service, connection, msg, schemas, dispatch):
    user = connection.user
    if not user.is_admin:
        raise AccountError("unauthorized")
    journal = service.journal
    action = msg["action"]
    if action == "detail":
        if row := journal.detail(user.id, msg.get("row_id")):
            return present(row)
        raise AccountError("not_found")
    if action != "run":
        return journal.control(user.id, action)
    request = msg.get("request")
    if not allowed(request):
        raise AccountError("invalid_args")
    command = request["type"].split("/")[1]
    try:
        request = vol.Schema({vol.Required("type"): request["type"], **schemas[command]})(request)
    except (vol.Invalid, TypeError, ValueError):
        raise AccountError("invalid_args") from None
    data = {"id": msg["id"], **request}
    with journal.trace(user.id, request["type"], request, probe=True) as row:
        try:
            async with asyncio.timeout(35):
                if command == "account" and request["action"] != "status":
                    status = await service.accounts.status(user.id)
                    if not status["connected"]:
                        raise AccountError("not_connected")
                    data["revision"] = status["revision"]
                result = await dispatch(service.hass, connection, data)
                if result is None:
                    raise AccountError("not_found")
                row["response"] = result
        except Exception as exc:
            row.update(ok=False, error=error_code(exc))
    return present(row)
