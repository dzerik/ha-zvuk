"""Opt-in diagnostics, validated replay and the boundary with private playback."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from homeassistant.core import Context
from pytest_homeassistant_custom_component.common import async_mock_service

from custom_components.zvuk import websocket_api as api
from custom_components.zvuk.debug import snapshot
from custom_components.zvuk.music_account import AccountError

from . import test_standalone as standalone

entry, player, signed = standalone.entry, standalone.player, standalone.signed
pytestmark = pytest.mark.usefixtures("enable_custom_integrations")


def test_query_artist_names_and_long_entity_ids_survive_redaction():
    player = "media_player.yandex_station_kitchen_long_entity_name"
    clean = snapshot(
        {
            "player": player,
            "query": "AC/DC",
            "counts": {"tracks": 4},
            "stream": {"mid": "https://host/file?key=private"},
            "title": "https://host/secret",
            "token": "private",
            "lyrics": "private",
        }
    )
    assert clean["player"] == player and clean["query"] == "AC/DC"
    assert clean["counts"] == {"tracks": 4} and clean["stream"]["mid"] is True
    assert "private" not in repr(clean) and "secret" not in repr(clean)


async def test_profile_probe_and_redacted_native_command(hass, send, signed, hass_admin_user):
    await send("start")
    response = await send("run", request={"type": "zvuk/account", "action": "profile"})
    assert response["result"]["response"]["counts"]["tracks"] == 1
    with hass.data["zvuk.trace_native"](
        hass_admin_user.id, "sboom/play", {"content_id": "123", "kind": "release"}
    ) as span:
        span["response"] = {"accepted": True}
    row = (await send("list"))["result"]["rows"][0]
    assert row["content_id"] == "123" and row["action"] == "release"
    assert not (await send("detail", row_id=row["id"]))["result"]["replayable"]


@pytest.fixture
async def send(hass_ws_client, entry):
    client = await hass_ws_client()

    async def request(action=None, **data):
        if action:
            data.update(type="zvuk/debug", action=action)
        await client.send_json_auto_id(data)
        return await client.receive_json()

    yield request
    await client.close()


async def test_real_ws_capture_replay_clear_and_errors(send, entry, monkeypatch):
    lookup = AsyncMock(
        return_value={
            "tracks": [
                {
                    "title": "Песня",
                    "id": "42",
                    "url": "https://x/?signature=secret",
                    "token": "private",
                    "image": {"src": "secret"},
                }
            ],
            "profile": {"id": "123", "phone": "private"},
        }
    )
    monkeypatch.setattr(entry.runtime_data.catalogue, "search", lookup)
    command = {"type": "zvuk/search", "query": "рок", "limit": 4}
    await send(**command)
    assert (await send("list"))["result"]["rows"] == []
    assert (await send("start"))["result"]["active"]
    assert (await send(**command))["result"]["profile"]["id"] == "123"
    rows = (await send("list"))["result"]["rows"]
    assert len(rows) == 1 and rows[0]["operation"] == "zvuk/search"
    detail = (await send("detail", row_id=rows[0]["id"]))["result"]
    assert detail["request"] == command and detail["ok"] and detail["ms"] >= 0
    assert detail["response"]["tracks"][0]["id"] == "42"
    assert detail["replayable"]
    replay = (await send("run", request=detail["request"]))["result"]
    assert replay["ok"] and replay["response"] == detail["response"]
    lookup.assert_awaited_with("рок", limit=4)
    for value in ("secret", "private", "signature", "123", "https:"):
        assert value not in str([detail["request"], detail["response"], replay["response"]])
    lookup.side_effect = RuntimeError("secret")
    assert not (await send(**command))["success"]
    row = (await send("list"))["result"]["rows"][0]
    assert row["error"] == "zvuk_error" and not row["ok"]
    assert "secret" not in str(await send("detail", row_id=row["id"]))
    assert not (await send("stop"))["result"]["active"]
    assert (await send("clear"))["result"]["rows"] == []
    assert not (await send("detail", row_id=row["id"]))["success"]


@pytest.mark.parametrize(
    "data",
    [
        {"type": "zvuk/account", "action": "disconnect"},
        {"type": "zvuk/queue", "action": "clear", "player": "media_player.tv"},
        {"type": "zvuk/music", "action": "sync_library"},
        {"type": "zvuk/account", "action": "favorite", "content_id": "1", "enabled": True},
        {"type": "zvuk/queue", "action": "status", "player": "switch.lamp"},
        {"type": "zvuk/search", "query": "a", "owner": "other"},
        {"type": "zvuk/debug", "action": "start"},
        {"type": "call_service", "domain": "media_player"},
        {"type": "zvuk/delivery", "player": "media_player.tv", "mode": "direct"},
        {"type": "zvuk/search", "query": "x" * 201},
        {"type": "zvuk/search", "query": "q", "id": 9},
    ],
)
async def test_cannot_inject_commands_or_bypass_schemas(send, data):
    assert not (await send("run", request=data))["success"]


async def test_scope_and_expiry(hass, entry, send, hass_admin_user):
    await send("start")
    user = SimpleNamespace(is_active=True, is_admin=False, system_generated=False, id="other")
    with pytest.raises(AccountError, match="unauthorized"):
        await api._dispatch(
            hass, SimpleNamespace(user=user), {"type": "zvuk/debug", "action": "list"}
        )
    journal = entry.runtime_data.journal
    with journal.trace("other", "zvuk/search", {"query": "private"}):
        pass
    assert not (await send("list"))["result"]["rows"]
    for i in range(110):
        with journal.trace(hass_admin_user.id, "zvuk/search", {"query": str(i)}) as span:
            span["response"] = {"tracks": [{"id": "42", "title": "song"}] * 5000}
    assert len((await send("list"))["result"]["rows"]) == 100
    with journal.trace(hass_admin_user.id, "zvuk/search", {"query": "stale"}):
        await send("clear")
    assert not (await send("list"))["result"]["rows"]
    journal.expire(hass_admin_user.id)
    assert not (await send("list"))["result"]["active"]


async def test_service_stream_and_signed_urls(hass, entry, send, signed, player, hass_admin_user):
    await send("start")
    async_mock_service(hass, "media_player", "play_media")
    await hass.services.async_call(
        "zvuk",
        "play_track",
        {"player": player, "track_id": "42"},
        context=Context(user_id=hass_admin_user.id),
        blocking=True,
    )
    rows = (await send("list"))["result"]["rows"]
    assert {"zvuk.play_track", "media_player.play_media", "stream.prepare"} <= {
        row["operation"] for row in rows
    }
    assert {row["player"] for row in rows if row.get("player")} == {player}
    assert len({row["group"] for row in rows}) == 1
    for row in rows:
        details = (await send("detail", row_id=row["id"]))["result"]
        assert not details["replayable"]
        assert not any(
            token in json.dumps(details) for token in ("secret", "http:", "https:", "/api/")
        )


async def test_trace_catalogue_and_normalized_results(entry, monkeypatch, send):
    from zvuk_client import ZvukClient

    data = {"getBooks": [{"id": "7", "title": "Book", "chapters": [{"id": "9", "position": 1}]}]}
    monkeypatch.setattr(ZvukClient, "_graphql", AsyncMock(return_value=data))
    await send("start")
    cmd = {"type": "zvuk/music", "action": "book", "content_id": "7"}
    result = (await send("run", request=cmd))["result"]
    assert result["response"]["items"][0]["type"] == "chapter"
    rows = (await send("list"))["result"]["rows"]
    sdk = next(row for row in rows if "BookChapters" in row["operation"])
    original = (await send("detail", row_id=sdk["id"]))["result"]
    assert original["request"]["ids"] == ["7"]
    assert original["response"]["getBooks"][0]["chapters"][0]["id"] == "9"
    assert sdk["group"] == result["group"]
