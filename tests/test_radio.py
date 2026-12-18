"""Station playback through the WS API with isolated services, catalogue and DNS."""

from unittest.mock import AsyncMock

import pytest
from aiohttp.resolver import ThreadedResolver
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from pytest_homeassistant_custom_component.common import MockConfigEntry, async_mock_service

from . import test_standalone as standalone

entry = standalone.entry
signed = standalone.signed
player = standalone.player
station_run = standalone.station_run
pytestmark = pytest.mark.usefixtures("enable_custom_integrations")

_SOURCE = "https://live.radio.example/music/playlist.m3u8"


@pytest.fixture
async def station(hass_ws_client, entry, monkeypatch):
    client = await hass_ws_client()
    resolve = AsyncMock(
        return_value={
            "id": "1",
            "type": "station",
            "title": "Станция",
            "source": [_SOURCE],
        }
    )
    monkeypatch.setattr(entry.runtime_data.catalogue.discover, "station", resolve)
    dns = AsyncMock(return_value=[{"host": "1.1.1.1"}])
    monkeypatch.setattr(ThreadedResolver, "resolve", dns)

    async def play(entity):
        await client.send_json_auto_id(
            {"type": "zvuk/station", "player": entity, "content_id": "1"}
        )
        return await client.receive_json()

    yield play, resolve, dns
    await client.close()


async def test_public_station_uses_only_selected_external_player_and_original_context(
    hass, station, player, hass_admin_user
):
    play, _, _ = station
    volume = async_mock_service(hass, "media_player", "volume_set")
    calls = async_mock_service(hass, "media_player", "play_media")
    response = await play(player)
    assert response["success"]
    assert response["result"] == {"id": "1", "type": "station", "title": "Станция"}
    assert "https://" not in repr(response)
    assert not volume and len(calls) == 1
    call = calls[0]
    assert call.context.user_id == hass_admin_user.id
    assert call.data["entity_id"] == player
    assert call.data["media_content_id"] == _SOURCE
    assert call.data["media_content_type"] == "music"
    assert call.data["extra"]["metadata"]["title"] == "Станция"


@pytest.mark.parametrize(
    "source",
    [
        "http://live.radio.example/ch",
        "https://127.0.0.1/admin",
        "https://[::1]/api",
        "https://user:secret@cdn.example/music",
        "https://cdn.example:8080/music",
        "https://cdn.example/path#fragment",
        "https://cdn.example/path\r\nAuthorization: secret",
        "https://cdn.example/path\\foo",
        "https://@cdn.example/music",
        "https://cdn.example/music?token=secret",
    ],
)
async def test_bad_station_link_never_leaves_integration(hass, station, player, source):
    play, resolve, _ = station
    resolve.return_value["source"] = [source]
    calls = async_mock_service(hass, "media_player", "play_media")
    response = await play(player)
    assert not response["success"]
    assert response["error"]["code"] == "invalid_stream"
    assert "secret" not in repr(response)
    assert not calls


async def test_station_uses_second_url_after_mixed_dns_answers(hass, station, player):
    play, resolve, dns = station
    resolve.return_value["source"] = ["https://untrusted.example/stream", _SOURCE]
    dns.side_effect = [
        [{"host": "1.1.1.1"}, {"host": "fc00::1"}],
        [{"host": "8.8.8.8"}],
    ]
    calls = async_mock_service(hass, "media_player", "play_media")
    assert (await play(player))["success"]
    assert len(calls) == 1 and calls[0].data["media_content_id"] == _SOURCE


async def test_native_player_is_rejected_before_station_lookup(hass, station):
    play, resolve, _ = station
    config = MockConfigEntry(domain="sboom_ha")
    config.add_to_hass(hass)
    device = dr.async_get(hass).async_get_or_create(
        config_entry_id=config.entry_id, identifiers={("sboom_ha", "speaker")}
    )
    native = er.async_get(hass).async_get_or_create(
        "media_player", "sboom_ha", "speaker", device_id=device.id, config_entry=config
    )
    hass.states.async_set(native.entity_id, "idle", {"supported_features": 512})
    calls = async_mock_service(hass, "media_player", "play_media")
    sboom = async_mock_service(hass, "sboom_ha", "play_music")
    assert not (await play(native.entity_id))["success"]
    assert not calls and not sboom
    resolve.assert_not_awaited()


@pytest.mark.parametrize("event", ["stop", "unavailable", "wrong_station"])
async def test_intervening_changes_abort_a_pending_request(hass, station, player, event):
    play, resolve, _ = station
    calls = async_mock_service(hass, "media_player", "play_media")
    async_mock_service(hass, "media_player", "media_stop")

    async def lookup(station_id):
        if event == "stop":
            await hass.services.async_call(
                "media_player", "media_stop", {"entity_id": player}, blocking=True
            )
        elif event == "unavailable":
            hass.states.async_set(player, "unavailable")
        else:
            return {**resolve.return_value, "id": "2"}
        return resolve.return_value

    resolve.side_effect = lookup
    assert not (await play(player))["success"]
    assert not calls


async def test_live_station_does_not_resume_a_finished_track(hass, station_run, station, player):
    manager, calls, report = station_run
    play, _, _ = station
    report("playing", 153)
    await hass.async_block_till_done()
    response = await play(player)
    assert response["success"]
    report("paused", 154)
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert player not in manager.active
    assert len(calls) == 2 and calls[-1].data["media_content_id"] == _SOURCE
