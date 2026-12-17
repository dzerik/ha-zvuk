"""Authenticated owners and explicit Home Assistant player addresses."""

from __future__ import annotations

from dataclasses import dataclass

from homeassistant.auth.permissions.const import POLICY_CONTROL, POLICY_READ
from homeassistant.components import websocket_api
from homeassistant.components.http import KEY_HASS_USER
from homeassistant.components.media_player import MediaPlayerEntityFeature
from homeassistant.const import STATE_UNAVAILABLE, STATE_UNKNOWN
from homeassistant.core import Context, HomeAssistant
from homeassistant.exceptions import ServiceValidationError, Unauthorized
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.http import current_request

from .const import DOMAIN


def current_user():
    """Use only the authenticated HTTP or WebSocket principal, never request fields."""
    if connection := websocket_api.current_connection.get():
        user = connection.user
    elif (request := current_request.get()) is not None:
        user = request.get(KEY_HASS_USER)
    else:
        return None
    if user and user.is_active and not user.system_generated:
        return user
    return None


@dataclass(frozen=True, slots=True)
class Target:
    """A stable snapshot of the requested player, including the registry identity."""

    entity_id: str
    registry_id: str
    platform: str
    device_id: str | None

    @property
    def native(self) -> bool:
        """Only native SBoom entities accept a track ID instead of a stream."""
        return self.platform == "sboom_ha"


async def target(hass: HomeAssistant, context: Context, player: str) -> Target:
    """Fail closed on missing identity, entity, capability or permissions."""
    if context.user_id is not None:
        user = await hass.auth.async_get_user(context.user_id)
        if (
            user is None
            or not user.is_active
            or not user.permissions.check_entity(player, POLICY_CONTROL)
            or not user.permissions.check_entity(player, POLICY_READ)
        ):
            raise Unauthorized(context=context, entity_id=player, permission=POLICY_CONTROL)
    entity = er.async_get(hass).async_get(player)
    state = hass.states.get(player)
    if (
        entity is None
        or state is None
        or not player.startswith("media_player.")
        or state.state in (STATE_UNAVAILABLE, STATE_UNKNOWN)
        or (entity.platform == "sboom_ha" and not entity.device_id)
        or (
            entity.platform != "sboom_ha"
            and not (
                state.attributes.get("supported_features", 0) & MediaPlayerEntityFeature.PLAY_MEDIA
            )
        )
    ):
        raise ServiceValidationError(translation_domain=DOMAIN, translation_key="invalid_player")
    return Target(player, entity.id, entity.platform, entity.device_id)
