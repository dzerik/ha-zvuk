"""Dynamic service actions go through the same checks as interactive playback."""

from unittest.mock import AsyncMock

import pytest
import voluptuous as vol
from homeassistant.core import Context
from homeassistant.exceptions import ServiceValidationError
from pytest_homeassistant_custom_component.common import async_mock_service

from custom_components.zvuk.access import target

from . import test_standalone as standalone

entry, player, signed = standalone.entry, standalone.player, standalone.signed

pytestmark = pytest.mark.usefixtures("enable_custom_integrations")


async def run(hass, entity, ctx=None, **data):
    await hass.services.async_call(
        "zvuk", "play", dict(player=entity, **data), blocking=True, context=ctx
    )


async def test_grant_and_favorites(hass, entry, player, signed, hass_admin_user):
    calls = async_mock_service(hass, "media_player", "play_media")
    rt = entry.runtime_data
    ctx = Context(user_id=hass_admin_user.id)
    with pytest.raises(ServiceValidationError):
        await run(hass, player, source="favorites")
    assert not calls
    await rt.accounts.authorize(ctx.user_id, signed["revision"], await target(hass, ctx, player))
    await run(hass, player, source="favorites")
    assert len(calls) == 1 and calls[0].context.user_id == ctx.user_id
    assert rt.queues.active[player].source["kind"] == "favorites"


async def test_revoke_mid_search(hass, entry, player, signed, hass_admin_user, monkeypatch):
    calls = async_mock_service(hass, "media_player", "play_media")
    rt = entry.runtime_data
    ctx = Context(user_id=hass_admin_user.id)
    await rt.accounts.authorize(ctx.user_id, signed["revision"], await target(hass, ctx, player))

    async def find(*a, **kw):
        status = await rt.accounts.status(ctx.user_id)
        await rt.accounts.authorize(ctx.user_id, status["revision"], None)
        return {"tracks": [{"id": "42"}]}

    monkeypatch.setattr(rt.catalogue, "search", find)
    with pytest.raises(ServiceValidationError):
        await run(hass, player, source="search", query="AC/DC")
    assert not calls


async def test_automation_rights_lost_while_preparing_stream(
    hass, entry, player, signed, hass_admin_user, monkeypatch
):
    from custom_components.zvuk.music_account import AccountError

    rt = entry.runtime_data
    ctx = Context(user_id=hass_admin_user.id)
    await rt.accounts.authorize(ctx.user_id, signed["revision"], await target(hass, ctx, player))
    calls = async_mock_service(hass, "media_player", "play_media")
    original = rt.streams.prepare

    async def lose_rights(*args, **kwargs):
        ticket = await original(*args, **kwargs)
        # Losing admin privileges need not invalidate an active session or its revision.
        monkeypatch.setattr(
            rt.accounts, "automation_owner", AsyncMock(side_effect=AccountError("not_connected"))
        )
        return ticket

    monkeypatch.setattr(rt.streams, "prepare", lose_rights)
    with pytest.raises(ServiceValidationError):
        await run(hass, player, source="favorites")
    assert not calls and not rt.streams.tickets


def test_ids_from_automations_yaml():
    from homeassistant.util.yaml import parse_yaml

    from custom_components.zvuk.play import PLAY_SCHEMA

    data = parse_yaml(
        "player: media_player.kitchen\n"
        "sources:\n"
        "  - source: playlist\n"
        '    content_id: "8184720"\n'
        "  - source: tracks\n"
        '    track_ids: ["23", "23"]\n'
    )
    assert PLAY_SCHEMA(data)["sources"] == data["sources"]


@pytest.mark.parametrize(
    "data",
    [
        {"source": "search"},
        {"source": "track", "content_id": "0"},
        {"source": "tracks", "track_ids": []},
        {"source": "artist", "content_id": "8", "query": "x"},
        {"source": "personal", "options": {"genres": ["x"] * 11}},
        {"source": "favorites", "options": {"mood": 1}},
        {"source": "station", "content_id": "4", "content_filter": "kids"},
        {"source": "chapter", "content_id": "5", "shuffle": True},
        {"source": "station", "content_ids": ["1", "2"]},
        {"source": "personal", "options": {"genres": ["rock"], "vocal": True}},
        {"sources": [{"source": "book", "content_id": "1"}]},
        {"source": "track", "content_id": "42", "limit": True},
        {"source": "search", "query": " "},
        {"source": "favorites", "user_id": "123"},
        {"source": "wave", "options": {"genres": ["rock"]}},
        {"source": "search", "query": "foo", "sources": []},
    ],
)
async def test_bad_parameters(hass, entry, player, data):
    with pytest.raises(vol.Invalid):
        await run(hass, player, **data)


@pytest.mark.parametrize(
    "source", ["book", "podcast", "chapter", "episode", "personal", "station", "tracks"]
)
async def test_routes(hass, entry, player, signed, hass_admin_user, source, monkeypatch):
    from custom_components.zvuk import play

    rt = entry.runtime_data
    ctx = Context(user_id=hass_admin_user.id)
    q = AsyncMock()
    monkeypatch.setattr(rt.queues, "request", q)
    monkeypatch.setattr(play, "spoken_request", AsyncMock(return_value={"items": [{"id": "6"}]}))
    station = AsyncMock()
    monkeypatch.setattr(play, "play_station", station)
    params = {"content_id": "7"}
    if source == "personal":
        params = {"options": {"genres": ["rock", "metal"], "vocal": 0}}
    if source == "tracks":
        params = {"track_ids": ["4", "3", "3"]}
    if source == "book":
        params["resume"] = True
        monkeypatch.setattr(
            rt.queues, "bookmark", AsyncMock(return_value={"chapter_id": "6", "position": 60})
        )
    await run(hass, player, ctx, source=source, **params)
    if source == "station":
        assert station.await_count == 1 and not q.called
        return
    msg = q.await_args.args[1]
    if source == "tracks":
        assert msg["track_ids"] == ["4", "3", "3"]
    elif source == "personal":
        assert msg["action"] == "personal" and msg["options"]["vocal"] == 0
    else:
        assert msg["spoken_kind"] == ("chapter" if source in ("book", "chapter") else "episode")
        assert msg["track_ids"] == (["6"] if source in ("book", "podcast") else ["7"])
        if source == "book":
            assert msg["resume_chapter"] is True


async def test_podcast_skips_empty_first_page(monkeypatch, entry):
    from custom_components.zvuk import play

    fetch = AsyncMock(side_effect=[{"items": [], "next_offset": 48}, {"items": [{"id": "42"}]}])
    monkeypatch.setattr(play, "spoken_request", fetch)
    result = await play._speech(entry.runtime_data, "u", {"source": "podcast", "content_id": "4"})
    assert result == {"track_ids": ["42"], "spoken_kind": "episode"}
    assert fetch.await_args.args[1]["offset"] == 48


async def test_native_search_rechecks_player_before_sending(hass, entry, monkeypatch):
    from custom_components.zvuk import play
    from custom_components.zvuk.access import Target

    player = "media_player.sber"
    original = Target(player, "r", "sboom_ha", "speaker")
    other = Target(player, "changed", "sboom_ha", "speaker")
    monkeypatch.setattr(
        play, "target", AsyncMock(side_effect=[original, other, original, original])
    )
    result = {"best": {"type": "artist", "id": "23"}}
    monkeypatch.setattr(entry.runtime_data.catalogue, "search", AsyncMock(return_value=result))
    calls = async_mock_service(hass, "sboom_ha", "play_music")
    with pytest.raises(ServiceValidationError):
        await run(hass, player, source="search", query="AC/DC")
    assert not calls
    await run(hass, player, source="search", query="AC/DC")
    assert dict(calls[0].data) == {"kind": "artist", "id": "23", "device_id": "speaker"}


async def test_native_favorites_dynamic_paged_and_finite(
    hass, entry, signed, hass_admin_user, monkeypatch
):
    from custom_components.zvuk import play
    from custom_components.zvuk.access import Target
    from custom_components.zvuk.music_account import AccountError

    player = "media_player.boom"
    dest = Target(player, "record", "sboom_ha", "speaker")
    monkeypatch.setattr(play, "target", AsyncMock(return_value=dest))
    rt = entry.runtime_data
    private = rt.accounts._clients[hass_admin_user.id][0]
    await rt.accounts.authorize(hass_admin_user.id, signed["revision"], dest)
    sources = []

    async def favorites(entity, user, flow, verify):
        assert entity == player and user.id == hass_admin_user.id
        await verify()
        sources.append(flow)

    hass.data["sboom_ha.play_personal"] = favorites
    monkeypatch.setattr(rt.catalogue, "get_tracks", AsyncMock(return_value=[]))
    ids = [str(n) for n in range(1, 53)]
    private.collection.return_value = {**standalone._LIB, "tracks": ids}
    await run(hass, player, source="favorites", limit=42)
    first, last = await sources[0](), await sources[0]()
    assert first["source"] == "favorites" and not first["last"]
    assert last["last"] and [t["id"] for t in first["tracks"] + last["tracks"]] == ids[:42]
    private.collection.return_value = {**standalone._LIB, "tracks": ["42"]}
    await run(hass, player, source="favorites")
    assert [t["id"] for t in (await sources[1]())["tracks"]] == ["42"]
    private.collection.return_value = {**standalone._LIB, "tracks": []}
    with pytest.raises(ServiceValidationError):
        await run(hass, player, source="favorites")
    assert len(sources) == 2
    status = await rt.accounts.status(hass_admin_user.id)
    await rt.accounts.authorize(hass_admin_user.id, status["revision"], None)
    with pytest.raises(AccountError):
        await sources[1]()


async def test_personal_sboom_grant_and_genres(hass, entry, signed, hass_admin_user, monkeypatch):
    from types import SimpleNamespace

    from homeassistant.components import websocket_api
    from homeassistant.data_entry_flow import FlowResultType

    from custom_components.zvuk import config_flow, play
    from custom_components.zvuk.access import Target
    from custom_components.zvuk.music_account import AccountError

    player = "media_player.boom"
    target = Target(player, "record", "sboom_ha", "speaker")
    for module in (play, config_flow):
        monkeypatch.setattr(module, "target", AsyncMock(return_value=target))
    rt = entry.runtime_data
    private = rt.accounts._clients[hass_admin_user.id][0]
    private.flow.return_value = {"tracks": [{"id": "42"}]}
    calls = async_mock_service(hass, "media_player", "play_media")
    recent = []

    async def personal(entity, user, flow, verify):
        assert entity == player and user.id == hass_admin_user.id
        assert await flow() == {"tracks": [{"id": "42"}]}
        await verify()
        recent.append(verify)

    selection = {"source": "personal", "options": {"genres": ["rock", "metal"]}}
    hass.data["sboom_ha.play_personal"] = personal
    with pytest.raises(ServiceValidationError):
        await run(hass, player, **selection)
    assert not recent
    with websocket_api.current_connection.set(SimpleNamespace(user=hass_admin_user)):
        options = hass.config_entries.options
        menu = await options.async_init(entry.entry_id)
        form = await options.async_configure(menu["flow_id"], {"next_step_id": "automation"})
        result = await options.async_configure(form["flow_id"], {"player": player})
        assert result["type"] == FlowResultType.CREATE_ENTRY
    with pytest.raises(ServiceValidationError):
        await run(hass, player, **selection, transcode=True)
    await run(hass, player, **selection)
    private.flow.assert_awaited_once_with(options=selection["options"])
    assert len(recent) == 1 and not calls
    status = await rt.accounts.status(hass_admin_user.id)
    await rt.accounts.authorize(hass_admin_user.id, status["revision"], None)
    with pytest.raises(AccountError):
        await recent[0]()
    await run(hass, player, Context(user_id=hass_admin_user.id), **selection)
    assert len(recent) == 2 and not calls
    del hass.data["sboom_ha.play_personal"]
    with pytest.raises(ServiceValidationError):
        await run(hass, player, Context(user_id=hass_admin_user.id), **selection)


async def test_sboom_shared_resolution(hass, entry, signed, hass_admin_user, monkeypatch):
    from custom_components.zvuk import play
    from custom_components.zvuk.access import Target

    dest = Target("media_player.boom", "record", "sboom_ha", "speaker")
    monkeypatch.setattr(play, "target", AsyncMock(return_value=dest))
    rt = entry.runtime_data
    await rt.accounts.authorize(hass_admin_user.id, signed["revision"], dest)
    monkeypatch.setattr(rt.catalogue, "get_tracks", AsyncMock(return_value=[]))
    ancient = async_mock_service(hass, "sboom_ha", "play_music")
    pages = []

    async def start(entity, user, flow, verify):
        assert entity == dest.entity_id and user.id == hass_admin_user.id
        pages.append(await flow())

    hass.data["sboom_ha.play_personal"] = start
    await run(
        hass,
        dest.entity_id,
        sources=[
            {"source": "tracks", "track_ids": ["1", "2", "1"]},
            {"source": "favorites"},
        ],
    )
    assert [t["id"] for t in pages[0]["tracks"]] == ["1", "2", "1", "42"]
    assert pages[0]["source"] == "selection" and pages[0]["last"]
    monkeypatch.setattr(
        rt.catalogue,
        "catalogue",
        AsyncMock(
            return_value={
                "getTracks": [
                    {"id": "2", "explicit": False, "childParam": "child"},
                    {"id": "3", "explicit": True},
                ]
            }
        ),
    )
    await run(hass, dest.entity_id, source="track", content_ids=["2", "3"], content_filter="kids")
    assert [t["id"] for t in pages[1]["tracks"]] == ["2"]
    for source in ("station", "episode"):
        with pytest.raises(ServiceValidationError):
            await run(hass, dest.entity_id, source=source, content_id="42")
    assert len(pages) == 2 and not ancient
    await run(hass, dest.entity_id, source="chapter", content_id="42")
    assert dict(ancient[0].data) == {"kind": "chapter", "id": "42", "device_id": "speaker"}
    assert len(pages) == 2


@pytest.mark.parametrize(("source", "kind"), [("book", "abook"), ("chapter", "chapter")])
async def test_native_audiobook_target(hass, entry, monkeypatch, source, kind):
    from custom_components.zvuk import play
    from custom_components.zvuk.access import Target

    player = "media_player.sber"
    dest = Target(player, "r", "sboom_ha", "speaker")
    monkeypatch.setattr(play, "target", AsyncMock(return_value=dest))
    calls = async_mock_service(hass, "sboom_ha", "play_music")
    await run(hass, player, source=source, content_id="31")
    assert dict(calls[0].data) == {"kind": kind, "id": "31", "device_id": "speaker"}


async def test_native_target(hass, entry, monkeypatch):
    from custom_components.zvuk import play
    from custom_components.zvuk.access import Target

    player = "media_player.sber"
    monkeypatch.setattr(
        play, "target", AsyncMock(return_value=Target(player, "r", "sboom_ha", "speaker"))
    )
    calls = async_mock_service(hass, "sboom_ha", "play_music")
    await run(hass, player, source="playlist", content_id="18")
    assert dict(calls[0].data) == {"kind": "playlist", "id": "18", "device_id": "speaker"}
    for d in (dict(source="favorites"), dict(source="search", query="abc", content_filter="kids")):
        with pytest.raises(ServiceValidationError):
            await run(hass, player, **d)
    assert len(calls) == 1


async def test_named_wave_and_catalogue(
    hass, entry, hass_ws_client, player, hass_admin_user, signed, monkeypatch
):
    s = entry.runtime_data
    q = AsyncMock()
    monkeypatch.setattr(s.queues, "request", q)

    async def lookup(doc, **params):
        if "availableWaves" in doc:
            return {
                "wave": {"availableWaves": [{"id": "6", "title": "Джаз", "private": "x"}]},
                "popularSearches": {"items": [{"text": "Queen"}]},
            }
        assert params["input"]["waveId"] == "6" and "T" in params["input"]["localtime"]
        return {"wave": {"waveContent": [{"content": {"id": "3", "__typename": "Track"}}]}}

    monkeypatch.setattr(s.catalogue, "catalogue", lookup)
    client = await hass_ws_client()
    await client.send_json_auto_id({"type": "zvuk/automation_catalogue"})
    result = (await client.receive_json())["result"]
    assert result["waves"] == [{"id": "6", "title": "Джаз"}]
    assert result["searches"] == ["Queen"]
    await run(
        hass, player, Context(user_id=hass_admin_user.id), source="named_wave", content_id="6"
    )
    assert q.await_args.args[1]["track_ids"] == ["3"]
