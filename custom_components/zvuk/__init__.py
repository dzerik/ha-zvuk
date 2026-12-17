"""Home Assistant integration for Zvuk."""

from __future__ import annotations

import voluptuous as vol
from homeassistant.auth.permissions.const import POLICY_CONTROL
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import STATE_UNAVAILABLE, STATE_UNKNOWN
from homeassistant.core import HomeAssistant, ServiceCall
from homeassistant.exceptions import ServiceValidationError, Unauthorized
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.typing import ConfigType

from .const import DOMAIN

CONFIG_SCHEMA = cv.config_entry_only_config_schema(DOMAIN)


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Register playback once, even if the integration is reloaded."""
    hass.services.async_register(
        DOMAIN,
        "play_track",
        _async_play_track,
        schema=vol.Schema(
            {
                vol.Required("player"): cv.entity_domain("media_player"),
                vol.Required("track_id"): vol.All(cv.string, vol.Match(r"^[1-9][0-9]{0,19}\Z")),
            }
        ),
    )
    return True


async def _async_play_track(call: ServiceCall) -> None:
    """Hand the selected device and track ID to SBoom for native playback."""
    hass = call.hass
    player = call.data["player"]
    if call.context.user_id is not None:
        user = await hass.auth.async_get_user(call.context.user_id)
        if (
            user is None
            or not user.is_active
            or not user.permissions.check_entity(player, POLICY_CONTROL)
        ):
            raise Unauthorized(context=call.context, entity_id=player, permission=POLICY_CONTROL)

    if not hass.config_entries.async_loaded_entries(DOMAIN):
        raise ServiceValidationError(translation_domain=DOMAIN, translation_key="not_loaded")
    if not hass.services.has_service("sboom_ha", "play_music"):
        raise ServiceValidationError(translation_domain=DOMAIN, translation_key="sboom_missing")

    entity = er.async_get(hass).async_get(player)
    state = hass.states.get(player)
    if (
        entity is None
        or entity.platform != "sboom_ha"
        or not entity.device_id
        or state is None
        or state.state in (STATE_UNAVAILABLE, STATE_UNKNOWN)
    ):
        raise ServiceValidationError(translation_domain=DOMAIN, translation_key="invalid_player")

    # SBoom treats an omitted device_id as a request to play on all speakers.
    await hass.services.async_call(
        "sboom_ha",
        "play_music",
        {"device_id": entity.device_id, "kind": "track", "id": call.data["track_id"]},
        blocking=True,
        context=call.context,
    )


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Enable the integration without opening a connection to any speaker."""
    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload the entry. Speaker connections belong to their integrations."""
    return True
