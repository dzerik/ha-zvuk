"""Verify the integration at Home Assistant's config flow and action boundaries."""

from __future__ import annotations

import pytest
import voluptuous as vol
from homeassistant.config_entries import SOURCE_USER
from homeassistant.core import Context, HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.exceptions import ServiceValidationError, Unauthorized
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.service import async_get_all_descriptions
from homeassistant.helpers.translation import async_get_translations
from pytest_homeassistant_custom_component.common import MockConfigEntry, async_mock_service

from custom_components.zvuk.const import DOMAIN

pytestmark = pytest.mark.usefixtures("enable_custom_integrations")


async def test_add_from_ui(hass: HomeAssistant) -> None:
    """Adding Zvuk should need no speaker, credentials, or network calls."""
    form = await hass.config_entries.flow.async_init(DOMAIN, context={"source": SOURCE_USER})
    assert form["type"] is FlowResultType.FORM
    result = await hass.config_entries.flow.async_configure(form["flow_id"], {})
    await hass.async_block_till_done()
    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert result["result"] in hass.config_entries.async_loaded_entries("zvuk")
    assert result["data"] == {}


@pytest.fixture
async def configured(hass: HomeAssistant) -> MockConfigEntry:
    """Load the real integration against an isolated HA registry."""
    entry = MockConfigEntry(domain="zvuk")
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    return entry


@pytest.fixture
def player(hass: HomeAssistant) -> er.RegistryEntry:
    """Represent one selected SBoom player and its HA device."""
    entry = MockConfigEntry(domain="sboom_ha")
    entry.add_to_hass(hass)
    device = dr.async_get(hass).async_get_or_create(
        config_entry_id=entry.entry_id,
        identifiers={("sboom_ha", "speaker")},
    )
    entity = er.async_get(hass).async_get_or_create(
        "media_player",
        "sboom_ha",
        "speaker",
        device_id=device.id,
        config_entry=entry,
    )
    hass.states.async_set(entity.entity_id, "idle")
    return entity


async def test_play_on_selected_device(
    hass: HomeAssistant,
    configured: MockConfigEntry,
    player: er.RegistryEntry,
) -> None:
    """One explicit media player must result in one targeted native command."""
    calls = async_mock_service(hass, "sboom_ha", "play_music")
    context = Context()
    await hass.services.async_call(
        "zvuk",
        "play_track",
        {"player": player.entity_id, "track_id": "33956259"},
        blocking=True,
        context=context,
    )
    assert [call.data for call in calls] == [
        {"id": "33956259", "kind": "track", "device_id": player.device_id}
    ]
    assert calls[0].context.id == context.id


@pytest.mark.parametrize("reason", ["unloaded", "no_service", "unavailable", "unknown"])
async def test_cannot_play_when_route_is_unavailable(
    hass: HomeAssistant,
    configured: MockConfigEntry,
    player: er.RegistryEntry,
    reason: str,
) -> None:
    """Never broadcast or redirect a request when its original target cannot play."""
    calls = async_mock_service(hass, "sboom_ha", "play_music")
    target = player.entity_id
    if reason == "unloaded":
        assert await hass.config_entries.async_unload(configured.entry_id)
    elif reason == "no_service":
        hass.services.async_remove("sboom_ha", "play_music")
    elif reason == "unavailable":
        hass.states.async_set(target, "unavailable")
    else:
        target = "media_player.missing"

    with pytest.raises(ServiceValidationError):
        await hass.services.async_call(
            "zvuk",
            "play_track",
            {"player": target, "track_id": "33956259"},
            blocking=True,
        )
    assert calls == []


async def test_unknown_user_cannot_control_device(
    hass: HomeAssistant,
    configured: MockConfigEntry,
    player: er.RegistryEntry,
) -> None:
    """A stale user context must not turn into a privileged request."""
    calls = async_mock_service(hass, "sboom_ha", "play_music")
    with pytest.raises(Unauthorized):
        await hass.services.async_call(
            "zvuk",
            "play_track",
            {"player": player.entity_id, "track_id": "33956259"},
            context=Context(user_id="removed"),
            blocking=True,
        )
    assert calls == []


@pytest.mark.parametrize(
    "fields",
    [
        {"track_id": "33956259"},
        {"player": "media_player.one, media_player.two", "track_id": "33956259"},
        {"player": "media_player.one", "track_id": "33956259&pt=playlist"},
        {"player": "media_player.one", "track_id": 0},
        {"player": "media_player.one", "track_id": True},
    ],
)
async def test_reject_ambiguous_request(
    hass: HomeAssistant,
    configured: MockConfigEntry,
    fields: dict[str, object],
) -> None:
    """Reject missing or multiple players and invalid catalogue identifiers."""
    calls = async_mock_service(hass, "sboom_ha", "play_music")
    with pytest.raises(vol.Invalid):
        await hass.services.async_call("zvuk", "play_track", fields, blocking=True)
    assert calls == []


@pytest.mark.parametrize(("language", "title"), [("ru", "Включить трек"), ("en", "Play track")])
async def test_action_in_ha(
    hass: HomeAssistant,
    configured: MockConfigEntry,
    language: str,
    title: str,
) -> None:
    """The action picker should display the required inputs in both languages."""
    descriptions = await async_get_all_descriptions(hass)
    fields = descriptions["zvuk"]["play_track"]["fields"]
    assert {key for key, field in fields.items() if field["required"]} == {"player", "track_id"}
    translations = await async_get_translations(hass, language, "services", {"zvuk"})
    assert translations["component.zvuk.services.play_track.name"] == title
    options = await async_get_translations(hass, language, "selector", {"zvuk"})
    assert options["component.zvuk.selector.play_source.options.personal"] == (
        "Мой поток" if language == "ru" else "My Flow"
    )


async def test_native_stereo_device_gets_exactly_one_call(hass, configured, player):
    """The logical pair is one registry device even when it has two entries."""
    first = player.config_entry_id
    second = MockConfigEntry(domain="sboom_ha")
    second.add_to_hass(hass)
    devices = dr.async_get(hass)
    for entry_id in (first, second.entry_id):
        pair = devices.async_get_or_create(
            config_entry_id=entry_id, identifiers={("sber_stereo_pair", "living-room")}
        )
    entity = er.async_get(hass).async_get_or_create(
        "media_player", "sboom_ha", "stereo_living_room", device_id=pair.id
    )
    hass.states.async_set(entity.entity_id, "idle")
    calls = async_mock_service(hass, "sboom_ha", "play_music")
    external = async_mock_service(hass, "media_player", "play_media")
    await hass.services.async_call(
        "zvuk",
        "play_track",
        {
            "player": entity.entity_id,
            "track_id": "42",
        },
        blocking=True,
    )
    assert [call.data for call in calls] == [{"device_id": pair.id, "kind": "track", "id": "42"}]
    assert not external
