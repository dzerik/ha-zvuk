"""Zvuk for Home Assistant. The panel and SBoom are optional clients."""

from __future__ import annotations

from uuid import NAMESPACE_URL, uuid5

import voluptuous as vol
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import EVENT_HOMEASSISTANT_STOP
from homeassistant.core import Context, HomeAssistant, ServiceCall, SupportsResponse
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError, Unauthorized
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.typing import ConfigType
from zvuk_client import ZvukError

from . import websocket_api
from .access import target
from .account_view import register_account_view
from .const import DOMAIN
from .debug import trace
from .music_account import AccountError
from .play import PLAY_SCHEMA
from .play import play as play_source
from .runtime import Runtime, runtime
from .sberstack_notice import async_watch_sberstack_ui
from .sdk_errors import sdk_error_key
from .stream import StreamView

CONFIG_SCHEMA = cv.config_entry_only_config_schema(DOMAIN)
_TRACK = vol.All(cv.string, vol.Match(r"^[1-9][0-9]{0,19}\Z"))
_PLAYER = cv.entity_domain("media_player")


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Register actions and HTTP/WS endpoints once for this HA instance."""
    websocket_api.register(hass)
    async_watch_sberstack_ui(hass, DOMAIN)
    hass.services.async_register(DOMAIN, "play", _handle, schema=PLAY_SCHEMA)
    register_account_view(hass)
    hass.http.register_view(StreamView())
    hass.services.async_register(
        DOMAIN,
        "play_track",
        _handle,
        schema=vol.Schema(
            {
                vol.Required("player"): _PLAYER,
                vol.Required("track_id"): _TRACK,
                vol.Optional("transcode"): bool,
            }
        ),
    )
    hass.services.async_register(
        DOMAIN,
        "play_queue",
        _handle,
        schema=vol.Schema(
            {
                vol.Required("player"): _PLAYER,
                vol.Required("track_ids"): vol.All([_TRACK], vol.Length(min=1, max=2000)),
                vol.Optional("transcode"): bool,
            }
        ),
    )
    for action in ("favorite", "hide"):
        hass.services.async_register(
            DOMAIN,
            action,
            _handle,
            schema=vol.Schema(
                {
                    vol.Required("track_id"): _TRACK,
                    vol.Required("enabled"): bool,
                }
            ),
        )
    hass.services.async_register(
        DOMAIN,
        "library_counts",
        _handle,
        schema=vol.Schema({}),
        supports_response=SupportsResponse.ONLY,
    )
    return True


async def _handle(call: ServiceCall):
    with trace(call.hass, call.context.user_id, f"zvuk.{call.service}", dict(call.data)) as span:
        result = await _execute(call)
        span["response"] = result if result is not None else {"accepted": True}
        return result


async def _execute(call: ServiceCall):
    """Keep service failures free of upstream URLs, response text and credentials."""
    try:
        if call.service == "play":
            await play_source(call)
            return None
        if call.service in ("play_track", "play_queue"):
            await _play(call)
            return None
        return await _personal(call)
    except (Unauthorized, ServiceValidationError):
        raise
    except AccountError as error:
        code = str(error)
        if code not in (
            "empty_selection",
            "invalid_args",
            "section_unavailable",
            "playlist_too_large",
            "sboom_missing",
            "not_loaded",
            "invalid_player",
            "not_connected",
            "account_changed",
            "expired",
            "track_unavailable",
            "playlist_changed",
            "stream_busy",
            "invalid_stream",
            "short_stream",
            "stream_failed",
            "transcode_failed",
        ):
            code = "zvuk_error"
        raise ServiceValidationError(translation_domain=DOMAIN, translation_key=code) from None
    except ZvukError as error:
        key = sdk_error_key(error)
        failure = (
            HomeAssistantError
            if key in {"cannot_connect", "zvuk_error", "section_unavailable"}
            else ServiceValidationError
        )
        raise failure(translation_domain=DOMAIN, translation_key=key) from None
    except Exception:
        raise ServiceValidationError(
            translation_domain=DOMAIN, translation_key="zvuk_error"
        ) from None


async def _personal(call: ServiceCall):
    owner = call.context.user_id
    if (
        not owner
        or not (user := await call.hass.auth.async_get_user(owner))
        or not user.is_active
        or user.system_generated
    ):
        raise Unauthorized(context=call.context)
    accounts = runtime(call.hass).accounts
    status = await accounts.status(owner)
    if not status["connected"]:
        raise AccountError("not_connected")
    msg = {"revision": status["revision"]}
    if call.service == "library_counts":
        await accounts.request(owner, {**msg, "action": "sync"})
        data = await accounts.request(owner, {**msg, "action": "profile"})
        return data["counts"]
    await accounts.request(
        owner,
        {
            **msg,
            "action": call.service,
            "kind": "track",
            "content_id": call.data["track_id"],
            "enabled": call.data["enabled"],
        },
    )
    return None


async def _play(call: ServiceCall) -> None:
    hass = call.hass
    data = call.data
    context = call.context
    player = data["player"]
    service = runtime(hass)
    destination = await target(hass, context, player)
    if destination.native:
        if call.service != "play_track" or data.get("transcode"):
            raise AccountError("invalid_player")
        if not hass.services.has_service("sboom_ha", "play_music"):
            raise ServiceValidationError(translation_domain=DOMAIN, translation_key="sboom_missing")
        # Never pass an omitted target to SBoom: older versions treat that as broadcast.
        await hass.services.async_call(
            "sboom_ha",
            "play_music",
            {"device_id": destination.device_id, "kind": "track", "id": data["track_id"]},
            blocking=True,
            context=context,
        )
        return
    if not hass.services.has_service("media_player", "play_media"):
        raise AccountError("invalid_player")
    grant = None
    if context.user_id is None:
        owner, revision = await service.accounts.automation_owner(destination)
        context = Context(user_id=owner, parent_id=context.id)
        grant = destination, revision
    tracks = data["track_ids"] if call.service == "play_queue" else [data["track_id"]]
    await service.queues.request(
        context,
        {
            "action": "start",
            "player": player,
            "track_ids": tracks,
            "transcode": data.get("transcode", False),
        },
        grant=grant,
    )


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry[Runtime]) -> bool:
    """Open the optional in-process account API used by SBoom radio and karaoke."""
    device_id = str(uuid5(NAMESPACE_URL, f"https://zvuk.com/installation/{entry.entry_id}"))
    entry.runtime_data = service = Runtime(hass, device_id=device_id)
    await service.queues.async_load()
    hass.data["zvuk.journal"] = service.journal
    hass.data["zvuk.trace_native"] = service.journal.trace
    hass.data["zvuk_account_api"] = service.accounts
    entry.async_on_unload(hass.bus.async_listen_once(EVENT_HOMEASSISTANT_STOP, service.close))
    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry[Runtime]) -> bool:
    """Release leases and sessions without deleting profile data."""
    await entry.runtime_data.close()
    return True
