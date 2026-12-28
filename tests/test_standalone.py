"""Integration boundaries against an isolated HA and a completely stubbed upstream."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from homeassistant.components import media_source, websocket_api
from homeassistant.components.media_player import BrowseError, MediaPlayerEntityFeature
from homeassistant.core import Context
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.exceptions import ServiceValidationError, Unauthorized
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    MockUser,
    async_mock_service,
)
from yarl import URL
from zvuk_client.zvuk_personal import PersonalError

from custom_components.zvuk import stream
from custom_components.zvuk.access import target
from custom_components.zvuk.music_account import AccountError

from .test_zvuk_personal import data, session

pytestmark = pytest.mark.usefixtures("enable_custom_integrations")

_AUDIO = (bytes.fromhex("fffb9000") + bytes(413)) * 8805
_SAMPLE = "sample-value-012345"
_LIB = {"tracks": ["42"], "artists": [], "releases": [], "history": [], "playlists": []}


@pytest.fixture
async def entry(hass, monkeypatch):
    cfg = MockConfigEntry(domain="zvuk")
    cfg.add_to_hass(hass)
    assert await hass.config_entries.async_setup(cfg.entry_id)
    rt = cfg.runtime_data
    private = AsyncMock()
    private.validate.return_value = "123"
    private.collection.return_value = _LIB
    private.profile.return_value = {}
    private.get_tracks.return_value = [{"id": "42", "title": "Тест", "artists": []}]
    private.stream.side_effect = lambda tid: (
        "https://cdn.example/path?secret=hidden",
        {
            "id": tid,
            "title": "Музыка",
            "artists": ["Артист"],
            "duration": 230,
            "cover_url": "https://cdn-image.zvuk.com/art.jpg",
        },
    )
    monkeypatch.setattr(rt.accounts, "_factory", lambda _: private)

    async def download(url, path):
        await asyncio.to_thread(path.write_bytes, _AUDIO)

    monkeypatch.setattr(stream, "_download", download)
    monkeypatch.setattr(stream, "get_url", lambda *a, **kw: "http://ha.test:8123")
    yield cfg
    if hass.config_entries.async_loaded_entries("zvuk"):
        assert await hass.config_entries.async_unload(cfg.entry_id)
        await hass.async_block_till_done()


@pytest.fixture
async def signed(entry, hass_admin_user):
    return await entry.runtime_data.accounts.connect(hass_admin_user.id, _SAMPLE, "")


@pytest.fixture
def player(hass):
    entity = er.async_get(hass).async_get_or_create("media_player", "yandex_station", "bedroom")
    hass.states.async_set(
        entity.entity_id, "idle", {"supported_features": MediaPlayerEntityFeature.PLAY_MEDIA}
    )
    return entity.entity_id


async def test_profile_import_ownership_restart_and_rejection(hass, entry, hass_admin_user):
    manager = entry.runtime_data.accounts
    owner = hass_admin_user.id
    legacy = {
        owner: {"token": _SAMPLE, "profile": "123", "library": _LIB, "shared_entry_id": "foo"}
    }
    await manager.legacy.async_save(legacy)
    assert (await manager.public_status(owner))["can_import"]
    assert not (await manager.public_status("other"))["can_import"]
    assert not await manager.store.async_load()
    with pytest.raises(AccountError):
        await manager.import_sboom("other", "")
    state = await manager.import_sboom(owner, "")
    assert set(state) == {"connected", "expired", "revision"}
    stored = await manager.store.async_load()
    assert stored[owner]["library"] == _LIB and "shared_entry_id" not in stored[owner]
    assert await manager.legacy.async_load() == legacy
    with pytest.raises(AccountError):
        await manager.import_sboom(owner, state["revision"])
    assert await hass.config_entries.async_reload(entry.entry_id)
    assert await entry.runtime_data.accounts.status(owner) == state
    assert hass.data["zvuk_account_api"] is entry.runtime_data.accounts


async def test_reject_profile_mismatch(entry, hass_admin_user):
    manager = entry.runtime_data.accounts
    await manager.legacy.async_save({hass_admin_user.id: {"token": _SAMPLE, "profile": "999"}})
    with pytest.raises(AccountError, match="invalid_token"):
        await manager.import_sboom(hass_admin_user.id, "")
    assert not await manager.store.async_load()


async def test_http_account(entry, hass_admin_user, hass_client):
    client = await hass_client()
    request = {"token": _SAMPLE, "revision": ""}
    response = await client.post("/api/zvuk/account", json={**request, "owner": "other"})
    assert response.status == 400
    response = await client.post("/api/zvuk/account", json=request)
    assert response.status == 200 and _SAMPLE not in await response.text()
    assert (await entry.runtime_data.accounts.status(hass_admin_user.id))["connected"]
    assert not (await entry.runtime_data.accounts.status("other"))["connected"]


async def test_ws_capabilities_and_isolation(
    hass, entry, hass_admin_user, hass_ws_client, monkeypatch
):
    client = await hass_ws_client()

    async def send(command, **fields):
        await client.send_json_auto_id({"type": f"zvuk/{command}", **fields})
        return await client.receive_json()

    assert (await send("capabilities"))["result"] == {
        "version": 1,
        "ready": True,
        "features": ["music", "catalogue", "account", "stream", "automations", "diagnostics"],
    }
    lookup = AsyncMock(return_value={"tracks": [{"id": "42"}]})
    monkeypatch.setattr(entry.runtime_data.catalogue, "search", lookup)
    assert (await send("search", query="Тест"))["result"] == {"tracks": [{"id": "42"}]}
    assert not (await send("account", action="status", owner="other"))["success"]
    assert not (await send("account", action="_stream", content_id="42"))["success"]
    assert not (await send("account", action="status"))["result"]["connected"]
    manager = entry.runtime_data.accounts
    await manager.legacy.async_save({hass_admin_user.id: {"token": _SAMPLE, "profile": "123"}})
    assert (await send("account", action="status"))["result"]["can_import"]
    assert (await send("account", action="import_sboom", revision=""))["result"]["connected"]
    assert (await send("music", action="library"))["result"]["tracks"][0]["id"] == "42"
    assert await hass.config_entries.async_unload(entry.entry_id)
    assert "zvuk_account_api" not in hass.data
    assert (await send("capabilities"))["result"] == {"version": 1, "ready": False, "features": []}
    assert not (await send("account", action="status"))["success"]
    assert not (await send("search", query="Тест"))["success"]
    await client.close()


async def test_options_login(hass, entry, hass_admin_user):
    with websocket_api.current_connection.set(SimpleNamespace(user=hass_admin_user)):
        options = hass.config_entries.options
        menu = await options.async_init(entry.entry_id)
        assert menu["type"] == FlowResultType.MENU
        form = await options.async_configure(menu["flow_id"], {"next_step_id": "connect"})
        assert form["type"] == FlowResultType.FORM
        assert form["description_placeholders"] == {
            "profile_url": "https://zvuk.com/api/tiny/profile"
        }
        result = await options.async_configure(form["flow_id"], {"token": _SAMPLE})
        assert result["type"] == FlowResultType.CREATE_ENTRY
        assert _SAMPLE not in repr((result, entry.data, entry.options))
        assert (await entry.runtime_data.accounts.status(hass_admin_user.id))["connected"]


async def test_dispatch_http_range_expiry_and_revocation(
    hass, entry, hass_admin_user, signed, player, hass_client_no_auth
):
    web = await hass_client_no_auth()
    calls = async_mock_service(hass, "media_player", "play_media")
    context = Context(user_id=hass_admin_user.id)
    await hass.services.async_call(
        "zvuk", "play_track", {"player": player, "track_id": "42"}, context=context, blocking=True
    )
    assert len(calls) == 1 and calls[0].context.id == context.id
    request = calls[0].data
    assert request["entity_id"] == player and request["media_content_type"] == "stream.mp3"
    assert request["extra"]["metadata"]["artist"] == "Артист"
    assert _SAMPLE not in repr(request) and "cdn.example" not in repr(request)
    url = URL(request["media_content_id"])
    path = url.raw_path_qs
    head = await web.head(path)
    assert head.status == 200 and head.content_length == len(_AUDIO)
    response = await web.get(path, headers={"Range": "bytes=3-5"})
    assert response.status == 206 and await response.read() == _AUDIO[3:6]
    assert response.headers["Content-Type"] == "audio/mpeg"
    assert (await web.get(path, headers={"Range": "bytes=90000000-"})).status == 416
    assert (await web.get(url.path)).status == 404
    ticket = entry.runtime_data.streams.tickets[url.query["ticket"]]
    ticket.expires = 0
    assert (await web.get(path)).status == 404
    changed = []
    disconnect = async_dispatcher_connect(hass, "zvuk_account_changed", changed.append)
    await entry.runtime_data.accounts.request(
        context.user_id, {"action": "disconnect", "revision": signed["revision"]}
    )
    await hass.async_block_till_done()
    disconnect()
    assert changed == [context.user_id] and not entry.runtime_data.queues.active


async def test_player_permissions_and_automation(hass, entry, hass_admin_user, player, signed):
    calls = async_mock_service(hass, "media_player", "play_media")
    msg = {"player": player, "track_id": "42"}
    with pytest.raises(ServiceValidationError):
        await hass.services.async_call("zvuk", "play_track", msg, blocking=True)
    other = MockUser().add_to_hass(hass)
    other.mock_policy({"entities": {"all": {"read": True, "control": False}}})
    with pytest.raises(Unauthorized):
        await hass.services.async_call(
            "zvuk", "play_track", msg, context=Context(user_id=other.id), blocking=True
        )
    rt = entry.runtime_data
    ctx = Context(user_id=hass_admin_user.id)
    destination = await target(hass, ctx, player)
    await rt.accounts.authorize(ctx.user_id, signed["revision"], destination)
    another = MockUser(is_owner=True).add_to_hass(hass)
    with pytest.raises(ServiceValidationError):
        await hass.services.async_call(
            "zvuk", "play_track", msg, context=Context(user_id=another.id), blocking=True
        )
    assert not calls
    await hass.services.async_call("zvuk", "play_track", msg, blocking=True)
    assert len(calls) == 1 and calls[0].context.user_id == ctx.user_id
    status = await rt.accounts.status(ctx.user_id)
    await rt.accounts.authorize(ctx.user_id, status["revision"], None)
    assert not rt.streams.tickets
    with pytest.raises(ServiceValidationError):
        await hass.services.async_call("zvuk", "play_track", msg, blocking=True)


async def test_target_change_during_preparation_fails_closed(
    hass, entry, hass_admin_user, player, signed, monkeypatch
):
    calls = async_mock_service(hass, "media_player", "play_media")
    original = stream._download

    async def race(url, path):
        await original(url, path)
        hass.states.async_set(player, "unavailable")

    monkeypatch.setattr(stream, "_download", race)
    with pytest.raises(ServiceValidationError):
        await hass.services.async_call(
            "zvuk",
            "play_track",
            {"player": player, "track_id": "42"},
            context=Context(user_id=hass_admin_user.id),
            blocking=True,
        )
    assert not calls and not entry.runtime_data.streams.tickets


async def test_queue_and_external_takeover(hass, entry, hass_admin_user, player, signed):
    calls = async_mock_service(hass, "media_player", "play_media")
    ctx = Context(user_id=hass_admin_user.id)
    q = entry.runtime_data.queues
    started = await q.request(
        ctx, {"player": player, "action": "start", "track_ids": ["42", "43", "44"]}
    )
    other = MockUser(is_owner=True).add_to_hass(hass)
    assert not (await q.request(Context(user_id=other.id), {"player": player, "action": "status"}))[
        "track_ids"
    ]
    assert (
        await q.request(
            ctx,
            {
                "player": player,
                "action": "move",
                "index": 1,
                "to_index": 2,
                "revision": started["revision"],
            },
        )
    )["track_ids"] == ["42", "44", "43"]
    with pytest.raises(AccountError):
        await q.request(ctx, {"player": player, "action": "next", "revision": started["revision"]})
    attrs = {
        "supported_features": 512,
        "media_content_id": calls[0].data["media_content_id"],
        "media_position": 229,
    }
    for state in ("playing", "idle", "idle"):
        hass.states.async_set(player, state, attrs, force_update=True)
    await hass.async_block_till_done()
    assert len(calls) == 2 and q.active[player].index == 1
    hass.states.async_set(player, "playing", {**attrs, "media_content_id": "from-another-source"})
    hass.states.async_set(player, "idle", attrs)
    await hass.async_block_till_done()
    assert len(calls) == 2 and player not in q.active


async def test_media_browser_trusted_identity_only(hass, entry, hass_admin_user, player, signed):
    source = "media-source://zvuk"
    with websocket_api.current_connection.set(SimpleNamespace(user=hass_admin_user)):
        root = await media_source.async_browse_media(hass, source)
        assert root.title == "Zvuk"
        assert any(node.identifier == "favorites" for node in root.children)
        fav = await media_source.async_browse_media(hass, source + "/favorites")
        assert fav.children[0].media_content_id == source + "/track/42"
        playable = await media_source.async_resolve_media(hass, source + "/track/42", player)
        assert playable.mime_type == "audio/mpeg" and _SAMPLE not in playable.url
    context = Context(user_id=hass_admin_user.id)
    manager = entry.runtime_data.queues
    assert not await manager.current(context, player)
    hass.states.async_set(
        player, "playing", {"supported_features": 513, "media_content_id": playable.url}
    )
    assert (await manager.current(context, player))["track_id"] == "42"
    assert not manager.active
    assert not (await manager.sleep(context, player, 15))["active"]
    with pytest.raises(BrowseError):
        await media_source.async_browse_media(hass, source + "/favorites")
    with pytest.raises(media_source.Unresolvable):
        await media_source.async_resolve_media(hass, source + "/track/42", player)


@pytest.mark.parametrize("kind", ["chapter", "episode"])
async def test_spoken_stream_is_typed_and_never_rated_as_track(
    hass, entry, signed, player, hass_admin_user, hass_ws_client, kind
):
    row = {
        "id": "42",
        "__typename": kind.title(),
        "title": "Слово",
        "duration": 230,
        "stream": {"mid": "https://cdn.example/path"},
    }
    async with session(data(mediaContents=[row])) as (client, _):
        result = await client.spoken_stream("42", kind)
        assert result[1]["kind"] == kind and "https://" not in repr(result[1])
    async with session(data(mediaContents=[{**row, "__typename": "Track"}])) as (client, _):
        with pytest.raises(PersonalError):
            await client.spoken_stream("42", kind)
    api = entry.runtime_data.accounts._clients[hass_admin_user.id][0]
    api.spoken_stream.return_value = result
    calls = async_mock_service(hass, "media_player", "play_media")
    ws = await hass_ws_client()
    await ws.send_json_auto_id(
        {"type": "zvuk/spoken_play", "player": player, "kind": kind, "content_id": "42"}
    )
    assert (await ws.receive_json())["success"]
    api.spoken_stream.assert_awaited_once_with("42", kind)
    await ws.send_json_auto_id({"type": "zvuk/queue", "action": "status", "player": player})
    assert (await ws.receive_json())["result"]["media_kind"] == kind
    assert len(calls) == 1
    hass.states.async_set(
        player,
        "playing",
        {"supported_features": 513, "media_content_id": calls[0].data["media_content_id"]},
    )
    await ws.send_json_auto_id({"type": "zvuk/current", "player": player})
    assert (await ws.receive_json())["result"] == {"kind": kind, "content_id": "42"}
    await ws.close()


async def test_stream_query_track_identity_and_metadata():
    rows = [{"id": "42", "title": "Трек", "stream": {"high": "https://cdn.example/track.mp3"}}]
    async with session(data(mediaContents=rows)) as (client, calls):
        url, metadata = await client.stream("42")
        assert url.endswith(".mp3") and "https://" not in repr(metadata)
    async with session(data(mediaContents=rows)) as (client, calls):
        with pytest.raises(PersonalError):
            await client.stream("51")


@pytest.mark.parametrize(
    "outcome", ["success", "failed", "switched", "uncertain", "no_confirmation"]
)
async def test_transfer_requires_confirmation_and_fresh_source(
    hass, entry, player, hass_admin_user, signed, outcome, monkeypatch
):
    """Do not interrupt the source when the new player or old session is uncertain."""
    rt = entry.runtime_data
    ctx = Context(user_id=hass_admin_user.id)
    other = er.async_get(hass).async_get_or_create("media_player", "cast", "kitchen").entity_id
    features = (
        MediaPlayerEntityFeature.PLAY_MEDIA
        | MediaPlayerEntityFeature.STOP
        | MediaPlayerEntityFeature.SEEK
    )
    attrs = {"supported_features": features}
    hass.states.async_set(other, "idle", attrs)
    calls = []

    async def play(call):
        address = call.data["entity_id"]
        calls.append(("play", address))
        if address == other:
            assert call.data["media_content_type"] == "music"
            if outcome == "failed":
                raise ServiceValidationError("Плеер недоступен.")
            if outcome == "switched":
                hass.states.async_set(player, "playing", {**attrs, "media_content_id": "manual"})
            if outcome == "no_confirmation":
                return
        hass.states.async_set(
            address,
            "playing",
            {
                **attrs,
                "media_content_id": call.data["media_content_id"],
                "media_position": 15,
            },
        )

    async def stop(call):
        calls.append(("stop", call.data["entity_id"]))
        if outcome == "uncertain":
            raise ServiceValidationError("Ответ потерян.")
        hass.states.async_set(call.data["entity_id"], "idle", attrs)

    async def seek(call):
        calls.append(("seek", call.data["entity_id"], call.data["seek_position"]))

    for name, handler in (("play_media", play), ("media_stop", stop), ("media_seek", seek)):
        hass.services.async_register("media_player", name, handler)
    start = await rt.queues.request(
        ctx, {"player": player, "action": "start", "track_ids": ["42", "43"]}
    )
    if outcome == "no_confirmation":
        monkeypatch.setattr(rt.queues, "_wait_state", AsyncMock(side_effect=TimeoutError))
    msg = {
        "action": "transfer",
        "player": player,
        "destination": other,
        "revision": start["revision"],
    }
    if outcome == "success":
        result = await rt.queues.request(ctx, msg)
        assert result["track_ids"] == ["42", "43"] and result["revision"] != start["revision"]
        await hass.async_block_till_done()
        assert player not in rt.queues.active and other in rt.queues.active
        assert calls == [("play", player), ("play", other), ("seek", other, 15), ("stop", player)]
    else:
        reason = "transfer_uncertain" if outcome == "uncertain" else "transfer_unconfirmed"
        with pytest.raises(AccountError, match=reason):
            await rt.queues.request(ctx, msg)
        if outcome == "switched":
            assert calls == [("play", player), ("play", other), ("stop", other)]
        elif outcome != "uncertain":
            assert calls == [("play", player), ("play", other)]
        else:
            assert sum(item[0] == "stop" for item in calls) == 1


async def test_short_preview_rejected_before_playback(
    hass, entry, player, hass_admin_user, signed, monkeypatch
):
    async def preview(url, path):
        await asyncio.to_thread(path.write_bytes, _AUDIO[: 417 * 460])

    monkeypatch.setattr(stream, "_download", preview)
    calls = async_mock_service(hass, "media_player", "play_media")
    with pytest.raises(ServiceValidationError) as error:
        await hass.services.async_call(
            "zvuk",
            "play_track",
            {"player": player, "track_id": "42"},
            context=Context(user_id=hass_admin_user.id),
            blocking=True,
        )
    assert error.value.translation_key == "short_stream"
    assert not calls and not entry.runtime_data.streams.tickets


async def test_personal_actions_cannot_use_another_profile(hass, entry, signed, hass_admin_user):
    ctx = Context(user_id=hass_admin_user.id)
    counts = await hass.services.async_call(
        "zvuk", "library_counts", {}, context=ctx, return_response=True, blocking=True
    )
    assert counts == {"tracks": 1, "artists": 0, "playlists": 0, "releases": 0, "history": 0}
    other = MockUser(is_owner=True).add_to_hass(hass)
    for service in ("favorite", "hide"):
        fields = {"enabled": True, "track_id": "42"}
        with pytest.raises(ServiceValidationError):
            await hass.services.async_call(
                "zvuk", service, fields, context=Context(user_id=other.id), blocking=True
            )
        with pytest.raises(Unauthorized):
            await hass.services.async_call("zvuk", service, fields, blocking=True)
        await hass.services.async_call("zvuk", service, fields, context=ctx, blocking=True)
    mock = entry.runtime_data.accounts._clients[ctx.user_id][0]
    mock.set_collection.assert_awaited_once_with("track", "42", True)
    mock.set_hidden.assert_awaited_once_with("track", "42", True)


async def test_browser_ws_uses_authenticated_profile(hass, entry, signed, hass_ws_client):
    client = await hass_ws_client()
    await client.send_json_auto_id(
        {"type": "media_source/browse_media", "media_content_id": "media-source://zvuk/favorites"}
    )
    response = await client.receive_json()
    assert response["success"]
    assert response["result"]["children"][0]["media_content_id"] == "media-source://zvuk/track/42"
    await client.close()


async def test_queue_ws_revision(hass, entry, signed, player, hass_ws_client):
    client = await hass_ws_client()
    calls = async_mock_service(hass, "media_player", "play_media")

    async def run(action, **fields):
        await client.send_json_auto_id(
            {"type": "zvuk/queue", "player": player, "action": action, **fields}
        )
        return await client.receive_json()

    empty = {"track_ids": [], "index": -1, "revision": "", "personal": False}
    assert (await run("status"))["result"] == empty
    result = (await run("start", track_ids=["42"]))["result"]
    result = (await run("enqueue", track_ids=["43"], revision=result["revision"]))["result"]
    assert result["track_ids"] == ["42", "43"]
    assert not (await run("next", revision="old"))["success"]
    assert (await run("clear", revision=result["revision"]))["result"] == empty
    assert len(calls) == 1
    await client.close()


async def test_manual_stop_does_not_restart_queue(hass, entry, player, signed, hass_admin_user):
    calls = async_mock_service(hass, "media_player", "play_media")
    manager = entry.runtime_data.queues
    await manager.request(
        Context(user_id=hass_admin_user.id),
        {"action": "start", "player": player, "track_ids": ["42", "43"]},
    )
    attrs = {
        "supported_features": 512,
        "media_content_id": calls[0].data["media_content_id"],
        "media_position": 4,
    }
    hass.states.async_set(player, "playing", attrs)
    hass.states.async_set(player, "idle", attrs)
    await hass.async_block_till_done()
    assert len(calls) == 1 and player not in manager.active


@pytest.fixture
async def station_run(hass, entry, player, signed, hass_admin_user):
    """The Station reports a final position, then a second, empty pause."""
    manager = entry.runtime_data.queues
    calls = async_mock_service(hass, "media_player", "play_media")
    client = entry.runtime_data.accounts._clients[hass_admin_user.id][0]
    client.stream.side_effect = lambda tid: (
        "https://cdn.example/audio",
        {"id": tid, "duration": 154, "title": "Трек"},
    )
    await manager.request(
        Context(user_id=hass_admin_user.id),
        {
            "action": "start",
            "player": player,
            "track_ids": ["42", "43", "44"],
        },
    )
    url = calls[0].data["media_content_id"]

    def report(state, position, *, media_id=url, duration=154):
        attrs = {"supported_features": 512, "media_position": position}
        if media_id:
            attrs["media_content_id"] = media_id
        if duration is not None:
            attrs["media_duration"] = duration
        hass.states.async_set(player, state, attrs, force_update=True)

    return manager, calls, report


async def test_current_track_belongs_to_this_output_and_profile(
    hass_ws_client, station_run, player, signed
):
    """Only the live URL of this user's playback grants access to the track."""
    manager, _, report = station_run
    client = await hass_ws_client()

    async def current():
        await client.send_json_auto_id({"type": "zvuk/current", "player": player})
        response = await client.receive_json()
        assert response["success"]
        return response["result"]

    report("playing", 5)
    ticket = manager.active[player].ticket
    expected = {"track_id": "42", "revision": ticket.revision, "index": 0, "can_next": True}
    expected.update(entry_id=manager.active[player].entry_ids[0], source={"kind": "queue"})
    assert await current() == expected
    owner = ticket.owner
    ticket.owner = "other"
    assert await current() == {}
    ticket.owner = owner
    report("paused", 7)
    assert await current() == expected
    report("paused", 0, media_id=None)
    assert await current() == {}
    report("playing", 8)
    assert await current() == expected
    report("playing", 5, media_id="other")
    assert await current() == {}
    await client.close()


@pytest.mark.parametrize("replaced", [True, False])
async def test_sleep_and_lyrics_on_confirmed_output(
    hass, station_run, player, hass_ws_client, hass_admin_user, monkeypatch, replaced
):
    manager, _, report = station_run
    report("playing", 4)
    state = hass.states.get(player)
    attrs = {**state.attributes, "supported_features": 513}
    hass.states.async_set(player, "playing", attrs)
    client = await hass_ws_client()
    pauses = async_mock_service(hass, "media_player", "media_pause")
    api = manager.streams.accounts._clients[hass_admin_user.id][0]
    api.lyrics.return_value = {"lyrics": "[00:02.03]Один", "type": "subtitle"}
    tasks = []

    def schedule(hass, delay, job):
        tasks.append((delay, job))
        return lambda: None

    monkeypatch.setattr("custom_components.zvuk.queue.async_call_later", schedule)

    async def request(name, **options):
        await client.send_json_auto_id({"type": f"zvuk/{name}", "player": player, **options})
        response = await client.receive_json()
        assert response["success"]
        return response["result"]

    assert (await request("current", lyrics=True))["lines"][0]["start"] == pytest.approx(2.03)
    assert (await request("sleep", minutes=15))["until"]
    assert tasks[0][0] == 900
    assert (await request("sleep", minutes=0))["until"] is None
    await tasks[0][1](None)
    assert not pauses
    await request("sleep", minutes=30)
    if replaced:
        hass.states.async_set(player, "playing", {**attrs, "media_content_id": "other"})
    await tasks[1][1](None)
    assert len(pauses) == (0 if replaced else 1)
    await client.close()


@pytest.mark.parametrize("pause_first", [False, True])
@pytest.mark.parametrize("final_position", [154, 153.92])
async def test_station_finishes_once_after_confirmed_end_and_reset(
    hass, player, station_run, pause_first, final_position
):
    manager, calls, report = station_run
    report("playing", 5)
    if pause_first:
        report("paused", 40)
        report("paused", 0, media_id=None, duration=None)
        await hass.async_block_till_done()
        assert len(calls) == 1
        report("playing", 41)
    report("playing", 153)
    report("paused", final_position)
    await hass.async_block_till_done()
    assert len(calls) == 1
    for _ in range(2):
        report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert len(calls) == 2 and manager.active[player].index == 1


@pytest.mark.parametrize(
    "case", ["no_play", "early", "stop", "other", "wrong_duration", "no_id", "resume", "expired"]
)
async def test_station_no_unconfirmed_continuation(hass, station_run, case, monkeypatch):
    _, calls, report = station_run
    if case != "no_play":
        report("playing", 153)
    if case == "other":
        report("paused", 154, media_id="foreign")
    elif case == "no_id":
        report("paused", 154, media_id=None)
    elif case == "wrong_duration":
        report("paused", 12, duration=12)
    elif case != "stop":
        report("paused", 153 if case == "early" else 154)
    await hass.async_block_till_done()
    if case == "resume":
        report("playing", 20)
    if case == "expired":
        monkeypatch.setattr("custom_components.zvuk.queue.monotonic", lambda: 10**12)
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert len(calls) == 1


@pytest.mark.parametrize(
    "change", ["playing", "foreign", "early_pause", "missing_position", "wrong_duration"]
)
async def test_station_rechecks_before_sending_next(hass, station_run, change, monkeypatch):
    _, calls, report = station_run
    original = stream._download
    entered = False

    async def blocked(url, path):
        nonlocal entered
        entered = True
        await original(url, path)
        if change == "foreign":
            report("playing", 0, media_id="other")
        elif change == "playing":
            report("playing", 10)
        elif change == "missing_position":
            report("paused", None, media_id=None, duration=None)
        elif change == "wrong_duration":
            report("paused", 154, duration=149)
        else:
            report("paused", 15)
        await asyncio.sleep(0)

    monkeypatch.setattr(stream, "_download", blocked)
    report("playing", 150)
    report("paused", 154)
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert entered and len(calls) == 1


async def test_cast_pause_at_end_does_not_use_station_rule(hass, entry, signed, hass_admin_user):
    """The extra confirmation sequence is specific to the Station."""
    player = er.async_get(hass).async_get_or_create("media_player", "cast", "kitchen").entity_id
    attrs = {"supported_features": 512}
    hass.states.async_set(player, "idle", attrs)
    calls = async_mock_service(hass, "media_player", "play_media")
    await entry.runtime_data.queues.request(
        Context(user_id=hass_admin_user.id),
        {"action": "start", "player": player, "track_ids": ["42", "43"]},
    )
    playing = {
        **attrs,
        "media_duration": 230,
        "media_content_id": calls[0].data["media_content_id"],
    }
    hass.states.async_set(player, "playing", {**playing, "media_position": 229})
    hass.states.async_set(player, "paused", {**playing, "media_position": 230})
    hass.states.async_set(player, "paused", {**attrs, "media_position": 0})
    await hass.async_block_till_done()
    assert len(calls) == 1


@pytest.mark.parametrize(
    "route",
    [
        "native_to_stream",
        "stream_to_native",
        "native_to_native",
        "ignored_seek",
        "wrong_track",
        "other_source",
        "busy",
        "unseekable",
        "wrong_provider",
        "same_group",
        "ma_mirror",
        "missing_position",
        "stale_position",
        "delayed_start",
        "pause_correction",
        "pause_other_track",
        "pause_manual_seek",
    ],
)
async def test_transfer_between_real_ha_targets(
    hass, entry, player, signed, hass_admin_user, route, monkeypatch
):
    from homeassistant.helpers import device_registry as dr

    manager = entry.runtime_data.queues
    ctx = Context(user_id=hass_admin_user.id)
    flags = MediaPlayerEntityFeature

    def native(name):
        config = MockConfigEntry(domain="sboom_ha")
        config.add_to_hass(hass)
        device = dr.async_get(hass).async_get_or_create(
            config_entry_id=config.entry_id, identifiers={("sboom_ha", name)}
        )
        entity = er.async_get(hass).async_get_or_create(
            "media_player", "sboom_ha", name, device_id=device.id, config_entry=config
        )
        return entity.entity_id, device.id

    left, _ = native("one")
    right, right_device = native("two")
    for entity in (left, right):
        hass.states.async_set(entity, "idle", {"supported_features": flags.SEEK | flags.PAUSE})
    source = player if route == "stream_to_native" else left
    dest = (
        right
        if route in ("stream_to_native", "native_to_native", "wrong_track", "same_group")
        else player
    )
    events = []

    def report(eid, media, position, **extra):
        caps = (flags.PAUSE if eid != player else flags.PLAY_MEDIA | flags.STOP) | flags.SEEK
        if route == "unseekable" and eid == dest:
            caps &= ~flags.SEEK
        hass.states.async_set(
            eid,
            "playing",
            {
                "supported_features": caps,
                "media_content_id": media,
                "media_position": position,
                "media_duration": 230,
                "provider": "zvuk",
                "media_source": "MUSIC",
                **extra,
            },
        )

    async def play(call):
        if call.domain == "sboom_ha":
            assert call.data["device_id"] == right_device
            assert call.data["kind"] == "track" and call.data["id"] == "42"
            report(right, "43" if route == "wrong_track" else "42", 0)
        else:
            assert call.data["entity_id"] == player
            report(player, call.data["media_content_id"], 58 if player == source else 0)
        if route == "delayed_start":
            report(source, "42", 63, stereo_pair_active=True, pair_id="pair")
        events.append("play")

    async def seek(call):
        assert call.data["entity_id"] == dest
        if "seek" in events:
            assert route == "pause_correction" and call.data["seek_position"] == 82
        else:
            assert call.data["seek_position"] == pytest.approx(
                63 if route == "delayed_start" else 58, abs=1.5
            )
        events.append("seek")
        if route == "other_source":
            report(source, "999", 1)
        if route != "ignored_seek":
            report(
                dest,
                hass.states.get(dest).attributes["media_content_id"],
                call.data["seek_position"],
            )

    async def stop(call):
        events.append((call.service, call.data["entity_id"]))
        if route.startswith("pause_"):
            if route == "pause_manual_seek":
                report(dest, hass.states.get(dest).attributes["media_content_id"], 99)
            hass.states.async_set(
                source,
                "paused",
                {
                    **hass.states.get(source).attributes,
                    "media_content_id": "43" if route == "pause_other_track" else "42",
                    "media_position": 82,
                },
            )
            return
        hass.states.async_set(
            call.data["entity_id"], "paused" if call.service == "media_pause" else "idle"
        )

    for domain, service, handler in [
        ("sboom_ha", "play_music", play),
        ("media_player", "play_media", play),
        ("media_player", "media_seek", seek),
        ("media_player", "media_pause", stop),
        ("media_player", "media_stop", stop),
    ]:
        hass.services.async_register(domain, service, handler)

    async def check(eid, condition):
        if not condition():
            raise TimeoutError

    monkeypatch.setattr(manager, "_wait_state", check)
    msg = {"action": "transfer", "player": source, "destination": dest}
    if source == player:
        q = await manager.request(
            ctx, {"player": player, "action": "start", "track_ids": ["42", "43"]}
        )
        msg["revision"] = q["revision"]
    else:
        report(left, "42", 58, provider="other" if route == "wrong_provider" else "zvuk")
        msg["track_id"] = "42"
    if route == "native_to_stream":
        msg["track_ids"] = ["43", "42"]
        with pytest.raises(AccountError, match="queue_changed"):
            await manager.request(ctx, msg)
        assert not events
        msg["track_ids"] = ["42", "43", "42"]
    if route == "busy":
        report(dest, "private", 30)
    if route == "same_group":
        report(left, "42", 58, stereo_pair_active=True)
    if route == "ma_mirror":
        alias = (
            er.async_get(hass)
            .async_get_or_create("media_player", "music_assistant", left)
            .entity_id
        )
        hass.states.async_set(alias, "idle", {"supported_features": flags.PLAY_MEDIA | flags.SEEK})
        msg["destination"] = alias
    if route == "missing_position":
        report(left, "42", None)
    if route == "stale_position":
        report(left, "42", 231)
    events.clear()
    if route.startswith("pause_"):
        await manager.request(ctx, msg)
        assert events == ["play", "seek", ("media_pause", source)] + (
            ["seek"] if route == "pause_correction" else []
        )
        assert (
            hass.states.get(dest).attributes["media_position"]
            == {"pause_correction": 82, "pause_manual_seek": 99, "pause_other_track": 58}[route]
        )
    elif route in ("native_to_stream", "native_to_native", "stream_to_native", "delayed_start"):
        await manager.request(ctx, msg)
        assert events == [
            "play",
            "seek",
            ("media_stop" if source == player else "media_pause", source),
        ]
        assert (player in manager.active) == (dest == player)
        if route == "native_to_stream":
            moved = manager.active[player]
            assert moved.tracks == ["42", "43", "42"] and moved.index == 0
            assert (await manager.current(ctx, player))["index"] == 0
    else:
        with pytest.raises(AccountError, match="transfer_busy" if route == "ma_mirror" else None):
            await manager.request(ctx, msg)
        assert hass.states.get(source).state == "playing"
        assert not any(isinstance(ev, tuple) and ev[1] == source for ev in events)
        if route in (
            "wrong_provider",
            "busy",
            "same_group",
            "ma_mirror",
            "missing_position",
            "stale_position",
        ):
            assert not events
        if route in ("ignored_seek", "other_source", "unseekable"):
            assert hass.states.get(dest).state != "playing"


async def test_station_delivery_is_per_profile_and_keeps_range_and_ownership(
    hass, entry, player, signed, hass_admin_user, hass_ws_client, hass_client_no_auth
):
    """Use the same revocable HA file for direct and proxied playback."""
    client = await hass_ws_client()
    web = await hass_client_no_auth()
    calls = async_mock_service(hass, "media_player", "play_media")
    context = Context(user_id=hass_admin_user.id)
    other = (
        er.async_get(hass).async_get_or_create("media_player", "yandex_station", "other").entity_id
    )
    cast = er.async_get(hass).async_get_or_create("media_player", "cast", "other").entity_id
    for entity in (cast, other):
        hass.states.async_set(entity, "idle", dict(hass.states.get(player).attributes))

    async def delivery(entity, **params):
        await client.send_json_auto_id({"type": "zvuk/delivery", "player": entity, **params})
        return await client.receive_json()

    assert (await delivery(player))["result"]["mode"] == "proxy"
    assert (await delivery(player, mode="direct"))["result"]["mode"] == "direct"
    assert (await delivery(other))["result"]["mode"] == "proxy"
    assert not (await delivery(cast, mode="direct"))["success"]
    assert not (await delivery(player, mode="cloud"))["success"]
    await hass.services.async_call(
        "zvuk", "play_track", {"player": player, "track_id": "42"}, context=context, blocking=True
    )
    stream = calls[0].data["media_content_id"]
    assert stream.endswith(f"/{player}.mp3") and "cdn.example" not in stream
    hass.states.async_set(
        player, "playing", {"media_content_id": stream, "supported_features": 513}
    )
    assert (await entry.runtime_data.queues.current(context, player))["track_id"] == "42"
    assert (await delivery(player, mode="proxy"))["result"]["mode"] == "proxy" and len(calls) == 1
    response = await web.get(URL(stream).raw_path_qs, headers={"Range": "bytes=2-5"})
    assert response.status == 206 and await response.read() == _AUDIO[2:6]
    await entry.runtime_data.accounts.request(
        hass_admin_user.id, {"action": "disconnect", "revision": signed["revision"]}
    )
    assert (await web.get(URL(stream).raw_path_qs)).status == 404


async def test_station_favorites_from_middle_survive_ui_disconnect(
    hass, hass_ws_client, player, entry, signed, hass_admin_user, monkeypatch
):
    async def download(url, path):
        # 419 seconds of synthetic 128 kbps frames.
        await asyncio.to_thread(path.write_bytes, (bytes.fromhex("fffb9000") + bytes(413)) * 16040)

    monkeypatch.setattr(stream, "_download", download)
    calls = async_mock_service(hass, "media_player", "play_media")
    upstream = entry.runtime_data.accounts._clients[hass_admin_user.id][0]
    upstream.stream.side_effect = lambda tid: (
        "https://cdn.example/audio",
        {"id": tid, "duration": 419, "title": "Test"},
    )
    ws = await hass_ws_client()
    await ws.send_json_auto_id(
        {
            "type": "zvuk/queue",
            "player": player,
            "action": "start",
            "track_ids": ["41", "42", "43"],
            "index": 1,
        }
    )
    assert (await ws.receive_json())["success"]
    await ws.close()
    url = calls[0].data["media_content_id"]

    def report(state, position):
        attrs = {"supported_features": 512, "media_position": position}
        if position:
            attrs.update(media_duration=419, media_content_id=url)
        hass.states.async_set(player, state, attrs, force_update=True)

    for position in [380, 382, 396]:
        report("playing", position)
        report("paused", 0)
        await hass.async_block_till_done()
        assert len(calls) == 1
    report("playing", 418)
    report("paused", 418.96)
    report("paused", 0)
    await hass.async_block_till_done()
    assert [call.args[0] for call in upstream.stream.await_args_list] == ["42", "43"]
    assert entry.runtime_data.queues.active[player].index == 2
    assert len(calls) == 2


@pytest.mark.parametrize("delay, count", [(11.033, 2), (25, 1)])
async def test_station_delayed_reset_after_frozen(hass, station_run, monkeypatch, delay, count):
    """Real station paused at 367/367, reset only 11.033 seconds later."""
    manager, calls, report = station_run
    next(iter(manager.active.values())).ticket.track["duration"] = 367
    now = 100
    monkeypatch.setattr("custom_components.zvuk.queue.monotonic", lambda: now)
    report("playing", 357.8, duration=367)
    report("paused", 0, media_id=None, duration=None)
    report("playing", 358.878, duration=367)
    report("playing", 367.092, duration=367)
    report("paused", 367.0, duration=367)
    now += delay
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert len(calls) == count


@pytest.mark.parametrize("reason", ["unavailable", "network", "limit"])
async def test_auto_advance_skips_only_explicitly_missing_tracks(hass, station_run, reason):
    from zvuk_client.zvuk_personal import TrackUnavailable

    manager, calls, report = station_run
    queue = next(iter(manager.active.values()))
    personal = manager.streams.accounts._clients[queue.ticket.owner][0]
    if reason == "limit":
        manager._edit(
            queue,
            {
                "action": "enqueue",
                "revision": queue.revision,
                "track_ids": [str(i) for i in range(45, 80)],
            },
        )
    resolve = personal.stream.side_effect
    attempted = []

    def stream(tid):
        attempted.append(tid)
        if reason == "network":
            raise PersonalError("temporary error")
        if tid == "43" or reason == "limit":
            raise TrackUnavailable("no stream")
        return resolve(tid)

    personal.stream.side_effect = stream
    report("playing", 153)
    report("paused", 154)
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    if reason == "unavailable":
        assert attempted == ["43", "44"] and len(calls) == 2
        assert next(iter(manager.active.values())).index == 2
    else:
        assert len(attempted) == (1 if reason == "network" else 4)
        assert len(calls) == 1


@pytest.fixture
def station_clock(monkeypatch):
    """Fire pending checks without having to actually sleep or advance HA's clock."""
    timers = []

    def schedule(hass, delay, job):
        assert 0 < delay <= 4
        timers.append(job)
        return lambda: timers.remove(job)

    monkeypatch.setattr("custom_components.zvuk.queue.async_call_later", schedule)
    return timers


@pytest.mark.parametrize(
    ("duration", "before", "last"),
    [(387, 386.713, 386.469), (517, 517.08, 516.18), (154, 153.22, 153.92)],
)
async def test_station_held_end_advances_once(
    hass, player, station_run, station_clock, duration, before, last
):
    """A Station can roll its position back, then hold the final pause for 47s."""
    manager, calls, report = station_run
    manager.active[player].ticket.track["duration"] = duration
    report("playing", before, duration=duration)
    report("playing", last, duration=duration)
    report("paused", last, duration=duration)
    report("paused", last, duration=duration)
    await hass.async_block_till_done()
    assert len(calls) == 1
    assert len(station_clock) == 1
    station_clock.pop()(None)
    await hass.async_block_till_done()
    assert len(calls) == 2 and manager.active[player].index == 1
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert len(calls) == 2 and not station_clock


@pytest.mark.parametrize(
    "change", ["resume", "seek", "foreign", "detach", "pause", "stop", "reset"]
)
async def test_station_cancels_pending_end(
    hass, player, station_run, station_clock, change, hass_admin_user
):
    manager, calls, report = station_run
    report("playing", 153.7)
    report("paused", 153.45)
    await hass.async_block_till_done()
    assert len(station_clock) == 1
    late_callback = station_clock[0]
    if change == "resume":
        report("playing", 40)
    elif change == "seek":
        report("paused", 50)
    elif change == "foreign":
        report("playing", 1, media_id="foreign")
    elif change == "detach":
        manager.detach(hass_admin_user.id)
    elif change == "reset":
        report("paused", 0, media_id=None, duration=None)
    else:
        async_mock_service(hass, "media_player", f"media_{change}")
        await hass.services.async_call(
            "media_player", f"media_{change}", {"entity_id": player}, blocking=True
        )
    await hass.async_block_till_done()
    assert not station_clock
    late_callback(None)
    await hass.async_block_till_done()
    assert len(calls) == (2 if change == "reset" else 1)


async def test_station_user_pause_at_last_fraction_wins(hass, player, station_run, station_clock):
    _, calls, report = station_run
    report("playing", 153.52)
    await hass.async_block_till_done()
    async_mock_service(hass, "media_player", "media_pause")
    await hass.services.async_call(
        "media_player", "media_pause", {"entity_id": [player]}, blocking=True
    )
    report("paused", 153.92)
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert not station_clock and len(calls) == 1


@pytest.mark.parametrize("service", ["media_stop", "turn_off"])
async def test_station_explicit_stop_never_advances_on_idle(hass, player, station_run, service):
    _, calls, report = station_run
    report("playing", 153.52)
    await hass.async_block_till_done()
    async_mock_service(hass, "media_player", service)
    await hass.services.async_call("media_player", service, {"entity_id": player}, blocking=True)
    report("idle", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert len(calls) == 1


@pytest.mark.parametrize("address", ["station", "elsewhere"])
async def test_station_pause_targets_area(hass, player, station_run, station_clock, address):
    from homeassistant.helpers import area_registry as ar

    _, calls, report = station_run
    areas = ar.async_get(hass)
    kitchen = areas.async_create("Кухня")
    other = areas.async_create("Спальня")
    er.async_get(hass).async_update_entity(player, area_id=kitchen.id)
    report("playing", 153.52)
    await hass.async_block_till_done()
    async_mock_service(hass, "media_player", "media_pause")
    await hass.services.async_call(
        "media_player",
        "media_pause",
        {"area_id": kitchen.id if address == "station" else other.id},
        blocking=True,
    )
    report("paused", 153.92)
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert not station_clock and len(calls) == (1 if address == "station" else 2)


@pytest.mark.parametrize("change", ["foreign", "pause", "stop", "already_paused"])
async def test_manual_station_skip_rechecks_after_download(
    hass, player, station_run, hass_admin_user, change, monkeypatch
):
    manager, calls, report = station_run
    report("playing", 34)
    if change == "already_paused":
        report("paused", 34)
    await hass.async_block_till_done()
    original = stream._download

    async def blocked(url, path):
        await original(url, path)
        if change == "foreign":
            report("playing", 12, media_id="radio")
        elif change != "already_paused":
            service = f"media_{change}"
            async_mock_service(hass, "media_player", service)
            await hass.services.async_call(
                "media_player", service, {"entity_id": player}, blocking=True
            )
        await asyncio.sleep(0)

    monkeypatch.setattr(stream, "_download", blocked)
    msg = {"action": "next", "player": player, "revision": manager.active[player].revision}
    ctx = Context(user_id=hass_admin_user.id)
    if change == "already_paused":
        assert (await manager.request(ctx, msg))["index"] == 1
        assert len(calls) == 2
    else:
        with pytest.raises(AccountError, match="queue_changed"):
            await manager.request(ctx, msg)
        assert len(calls) == 1


@pytest.mark.parametrize("case", ["held", "reset", "early", "late", "manual", "other", "delayed"])
async def test_station_blank_before_final_frame(
    hass, player, station_run, station_clock, monkeypatch, case
):
    """Live report: playing 1650.096, blank pause, then paused 1649.943/1650."""
    manager, calls, report = station_run
    manager.active[player].ticket.track["duration"] = 1650
    now = 100.0
    monkeypatch.setattr("custom_components.zvuk.queue.monotonic", lambda: now)
    report("playing", 800 if case == "early" else 1650.096, duration=1650)
    await hass.async_block_till_done()
    now += 0.962
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert len(station_clock) == (0 if case == "early" else 1) and len(calls) == 1
    if case == "manual":
        async_mock_service(hass, "media_player", "media_pause")
        await hass.services.async_call(
            "media_player", "media_pause", {"entity_id": player}, blocking=True
        )
    now += 4 if case == "late" else 3.2 if case == "delayed" else 0.995
    report("paused", 0, media_id=None, duration=None)
    if case == "other":
        report("paused", 1649.943, media_id="other", duration=1650)
    else:
        report("paused", 1649.943, duration=1650)
    await hass.async_block_till_done()
    if case in ("held", "reset", "delayed"):
        assert len(station_clock) == 1
        if case == "reset":
            report("paused", 0, media_id=None, duration=None)
        else:
            now += 3
            station_clock.pop()(None)
        await hass.async_block_till_done()
        assert len(calls) == 2 and manager.active[player].index == 1
    else:
        assert len(calls) == 1
    assert not station_clock


@pytest.mark.parametrize(
    "case",
    [
        "restart",
        "kept",
        "foreign",
        "pause",
        "stale",
        "no_seek",
        "single",
        "manual_seek",
        "late_zero",
        "late_ack",
        "single_pause",
        "user_seek",
    ],
)
async def test_station_resume_preserves_position(hass, player, station_run, hass_ws_client, case):
    """YandexStation media_play sends the paused URL to the Station again."""
    manager, initial, _ = station_run
    queue = manager.active[player]
    ticket = queue.ticket
    actions = []
    features = 516031 if case != "no_seek" else 516029

    def frame(state, position, media_id=ticket.url):
        hass.states.async_set(
            player,
            state,
            {
                "supported_features": features,
                "media_content_id": media_id,
                "media_position": position,
                "media_duration": 154,
            },
        )

    async def play(call):
        assert call.data["entity_id"] == player
        actions.append("play")
        if case == "foreign":
            frame("playing", 1, "radio")
        elif case == "pause":
            await hass.services.async_call(
                "media_player", "media_pause", {"entity_id": player}, blocking=True
            )
            frame("paused", 1)
        elif case == "kept":
            frame("playing", 8.32)
        elif case == "manual_seek":
            frame("playing", 84.39)
        elif case == "late_zero":
            frame("playing", 8.19)
            hass.loop.call_later(1.03, frame, "playing", 0.23)
        elif case == "single_pause":
            await hass.services.async_call(
                "media_player", "media_pause", {"entity_id": player}, blocking=True
            )
            frame("playing", 0.5)
        elif case == "user_seek":
            await hass.services.async_call(
                "media_player",
                "media_seek",
                {"entity_id": player, "seek_position": 3.0},
                blocking=True,
            )
        else:
            frame("playing", 1.02)

    async def seek(call):
        assert call.data["entity_id"] == player
        actions.append(call.data["seek_position"])
        frame("playing", call.data["seek_position"] + 0.1)
        if case == "late_ack" and len(actions) == 2:
            hass.loop.call_later(1.33, frame, "playing", 0.57)

    hass.services.async_register("media_player", "media_play", play)
    hass.services.async_register("media_player", "media_seek", seek)
    async_mock_service(hass, "media_player", "media_pause")
    frame("playing", 7.3)
    frame("paused", 8.19)
    await hass.async_block_till_done()
    args = {"revision": queue.revision}
    if case in ("single", "single_pause"):
        manager._remove(player, revoke=False)
        args = {"track_id": "42"}
    if case == "stale":
        args["revision"] = "old"
    client = await hass_ws_client()
    await client.send_json_auto_id(
        {"type": "zvuk/queue", "action": "resume", "player": player, **args}
    )
    reply = await client.receive_json()
    assert len(initial) == 1
    if case in ("restart", "kept", "single", "late_zero", "late_ack"):
        assert reply["success"], reply.get("error")
        assert actions == {"kept": ["play"], "late_ack": ["play", 8.19, 8.19]}.get(
            case, ["play", 8.19]
        )
        if case != "single":
            assert manager.active[player] is queue and queue.index == 0
    else:
        assert not reply["success"]
        assert actions == {"stale": [], "no_seek": [], "user_seek": ["play", 3.0]}.get(
            case, ["play"]
        )
    await client.close()


async def test_user_pause_near_end_survives_stale_playing(hass, player, station_run, station_clock):
    manager, calls, report = station_run
    report("playing", 153.4)
    await hass.async_block_till_done()
    async_mock_service(hass, "media_player", "media_pause")
    await hass.services.async_call(
        "media_player", "media_pause", {"entity_id": player}, blocking=True
    )
    report("paused", 153.75)
    report("playing", 153.76)
    report("paused", 153.75)
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert len(calls) == 1 and not station_clock
    assert manager.active[player].index == 0
    report("playing", 47)
    report("playing", 48)
    report("playing", 153.8)
    report("paused", 154)
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert len(calls) == 2


@pytest.mark.parametrize("change", ["incoming", "old", "late_old", "other", "confirmed_old"])
async def test_switch_frame_order_and_sleep(
    hass, player, station_run, hass_admin_user, change, monkeypatch
):
    manager, _, report = station_run
    ctx = Context(user_id=hass_admin_user.id)
    report("playing", 48)
    await hass.async_block_till_done()
    state = hass.states.get(player)
    hass.states.async_set(player, "playing", {**state.attributes, "supported_features": 516031})
    scheduled = []

    def schedule(hass, delay, job):
        scheduled.append(job)
        return lambda: scheduled.remove(job)

    monkeypatch.setattr("custom_components.zvuk.queue.async_call_later", schedule)
    await manager.sleep(ctx, player, 15)
    assert len(scheduled) == 1
    now = 100
    monkeypatch.setattr("custom_components.zvuk.queue.monotonic", lambda: now)
    sent = []

    async def play(call):
        sent.append(call.data["media_content_id"])
        if change == "incoming":
            report("playing", 1, media_id=sent[0])
            await asyncio.sleep(0)

    hass.services.async_register("media_player", "play_media", play)
    await manager.request(
        ctx, {"player": player, "action": "next", "revision": manager.active[player].revision}
    )
    if change == "confirmed_old":
        report("playing", 1, media_id=sent[0])
    now += 10 if change == "late_old" else 0.3
    if change != "incoming":
        report("playing", 49, **({"media_id": "foreign"} if change == "other" else {}))
    await hass.async_block_till_done()
    if change in ("late_old", "other", "confirmed_old"):
        assert not scheduled and player not in manager.active
        return
    report("playing", 2, media_id=sent[0])
    await hass.async_block_till_done()
    assert player in manager.active and manager.active[player].index == 1
    assert len(scheduled) == 1
    pauses = async_mock_service(hass, "media_player", "media_pause")
    await scheduled.pop()(None)
    assert len(pauses) == 1


@pytest.mark.parametrize("change", ["stop", "foreign", "stop_no_queue", "pause_no_queue"])
async def test_start_yields_to_new_command_during_prepare(
    hass, player, station_run, hass_admin_user, change, monkeypatch
):
    manager, calls, report = station_run
    report("playing", 22)
    await hass.async_block_till_done()
    if change.endswith("no_queue"):
        manager._remove(player)
    original = stream._download

    async def blocked(url, path):
        await original(url, path)
        if change == "foreign":
            report("playing", 12, media_id="radio")
        else:
            service = "media_pause" if change.startswith("pause") else "media_stop"
            async_mock_service(hass, "media_player", service)
            await hass.services.async_call(
                "media_player", service, {"entity_id": player}, blocking=True
            )
        await asyncio.sleep(0)

    monkeypatch.setattr(stream, "_download", blocked)
    with pytest.raises(AccountError, match="queue_changed"):
        await manager.request(
            Context(user_id=hass_admin_user.id),
            {"player": player, "action": "start", "track_ids": ["50", "51"]},
        )
    assert len(calls) == 1


@pytest.mark.parametrize(
    "event", ["finish", "next", "edit", "stop", "detach", "change", "seek", "unavailable"]
)
async def test_prefetch_one_next_track(hass, station_run, player, hass_admin_user, event):
    manager, calls, report = station_run
    queue = manager.active[player]
    ctx = Context(user_id=hass_admin_user.id)
    client = manager.streams.accounts._clients[queue.ticket.owner][0]
    client.stream.reset_mock()
    report("playing", 112)
    await hass.async_block_till_done()
    assert not client.stream.await_count
    report("playing", 134)
    report("playing", 135)
    await hass.async_block_till_done()
    assert client.stream.await_count == 1
    assert len(calls) == 1 and queue.index == 0
    ready = next(t for t in manager.streams.tickets.values() if t is not queue.ticket)
    assert ready.track["id"] == "43"
    if event == "finish":
        report("playing", 153.8)
        report("paused", 153.98)
        report("paused", 0, media_id=None, duration=None)
    elif event == "next":
        await manager.request(ctx, {"player": player, "action": "next", "revision": queue.revision})
    elif event == "edit":
        await manager.request(
            ctx, {"player": player, "action": "remove", "index": 1, "revision": queue.revision}
        )
    elif event == "stop":
        async_mock_service(hass, "media_player", "media_stop")
        await hass.services.async_call(
            "media_player", "media_stop", {"entity_id": player}, blocking=True
        )
    elif event == "detach":
        manager.detach(hass_admin_user.id)
    elif event == "seek":
        report("playing", 3)
    elif event == "unavailable":
        report("unavailable", 0)
    else:
        report("playing", 1, media_id="radio")
    await hass.async_block_till_done()
    if event in ("next", "finish"):
        assert len(calls) == 2 and manager.active[player].ticket is ready
        assert client.stream.await_count == 1 and manager.active[player].index == 1
    else:
        assert len(calls) == 1 and ready.key not in manager.streams.tickets


@pytest.mark.parametrize("position, max_delay", [(154.0, 0.5), (153.469, 1.6)])
async def test_short_final_confirmation(hass, station_run, monkeypatch, position, max_delay):
    _, calls, report = station_run
    delays = []

    def schedule(hass, delay, job):
        delays.append(delay)
        return lambda: None

    monkeypatch.setattr("custom_components.zvuk.queue.async_call_later", schedule)
    report("playing", 153.7)
    report("paused", position)
    await hass.async_block_till_done()
    assert len(calls) == 1
    assert len(delays) == 1 and 0 < delays[0] <= max_delay


@pytest.mark.parametrize("when", ["before", "after", "foreign"])
async def test_sleep_at_boundary_wins_over_preloaded_track(
    hass, player, station_run, hass_admin_user, monkeypatch, when
):
    manager, calls, report = station_run
    timers = {}

    def schedule(hass, delay, job):
        timers[delay] = job
        return lambda: timers.pop(delay, None)

    monkeypatch.setattr("custom_components.zvuk.queue.async_call_later", schedule)
    pauses = async_mock_service(hass, "media_player", "media_pause")
    report("playing", 140)
    await hass.async_block_till_done()
    state = hass.states.get(player)
    hass.states.async_set(player, "playing", {**state.attributes, "supported_features": 516031})
    await manager.sleep(Context(user_id=hass_admin_user.id), player, 15)
    report("playing", 153.68)
    report("paused", 153.68)
    await hass.async_block_till_done()
    confirm = timers[1.5]
    if when == "before":
        await timers[900](None)
        confirm(None)
        await hass.async_block_till_done()
        assert len(calls) == 1 and not pauses
        assert not manager.active[player].prefetch
    else:
        confirm(None)
        await hass.async_block_till_done()
        assert len(calls) == 2
        job = hass.async_create_task(timers[900](None))
        await asyncio.sleep(0)
        report(
            "playing",
            1,
            media_id="radio" if when == "foreign" else calls[1].data["media_content_id"],
        )
        await job
        await hass.async_block_till_done()
        assert len(pauses) == (0 if when == "foreign" else 1)


@pytest.mark.parametrize("action", ["start", "next"])
async def test_waiting_playback_yields_to_stop(hass, player, station_run, hass_admin_user, action):
    manager, calls, report = station_run
    report("playing", 34)
    await hass.async_block_till_done()
    async_mock_service(hass, "media_player", "media_stop")
    msg = {"player": player, "action": action}
    if action == "start":
        msg["track_ids"] = ["50", "51"]
    else:
        msg["revision"] = manager.active[player].revision
    async with manager._locks[hash(player) % len(manager._locks)]:
        pending = hass.async_create_task(manager.request(Context(user_id=hass_admin_user.id), msg))
        await asyncio.sleep(0)
        await hass.services.async_call(
            "media_player", "media_stop", {"entity_id": player}, blocking=True
        )
        await asyncio.sleep(0)
    with pytest.raises(AccountError, match="queue_changed"):
        await pending
    assert len(calls) == 1


async def test_station_final_duplicate_during_prefetch(hass, station_run, player, monkeypatch):
    manager, calls, report = station_run
    original = stream._download
    waiting = asyncio.Event()
    release = asyncio.Event()

    async def blocked(url, path):
        waiting.set()
        await release.wait()
        await original(url, path)

    monkeypatch.setattr(stream, "_download", blocked)
    report("playing", 135)
    await asyncio.wait_for(waiting.wait(), timeout=2)
    report("playing", 153.68)
    report("paused", 153.68)
    report("paused", 0, media_id=None, duration=None)
    for _ in range(5):
        await asyncio.sleep(0)
    report("paused", 153.68)
    await asyncio.sleep(0)
    release.set()
    await hass.async_block_till_done()
    assert len(calls) == 2 and manager.active[player].index == 1


@pytest.mark.parametrize("reason", ["expired", "delivery", "network"])
async def test_prefetch_falls_back_to_fresh_track(
    hass, station_run, player, hass_ws_client, reason
):
    manager, calls, report = station_run
    queue = manager.active[player]
    client = manager.streams.accounts._clients[queue.ticket.owner][0]
    client.stream.reset_mock()
    resolve = client.stream.side_effect
    if reason == "network":
        client.stream.side_effect = PersonalError("temporary error")
    report("playing", 140)
    await hass.async_block_till_done()
    client.stream.side_effect = resolve
    cached = queue.prefetch.ticket
    if reason == "expired":
        cached.expires = 0
    elif reason == "delivery":
        ws = await hass_ws_client()
        await ws.send_json_auto_id({"type": "zvuk/delivery", "player": player, "mode": "direct"})
        assert (await ws.receive_json())["result"]["mode"] == "direct"
    else:
        assert cached is None
    assert len(calls) == 1
    report("playing", 153.7)
    report("paused", 154)
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert len(calls) == 2 and manager.active[player].index == 1
    assert client.stream.await_count == 2
    assert ("&filename=" in calls[1].data["media_content_id"]) == (reason == "delivery")
    if cached:
        assert cached.key not in manager.streams.tickets


@pytest.mark.parametrize(
    "case",
    ["held", "duplicate", "middle", "resume", "stop", "foreign", "stale", "duration", "early"],
)
async def test_station_ends_with_only_an_empty_pause(
    hass, station_run, player, station_clock, monkeypatch, case
):
    """Some final pauses lose the URL and duration together, with no followup frame."""
    manager, calls, report = station_run
    now = 100.0
    monkeypatch.setattr("custom_components.zvuk.queue.monotonic", lambda: now)
    before = 60 if case == "middle" else 152.2 if case == "early" else 153.8
    report("playing", before, duration=170 if case == "duration" else 154)
    await hass.async_block_till_done()
    now += 20 if case == "stale" else 0.9
    report("paused", 0, media_id=None, duration=None)
    await hass.async_block_till_done()
    assert len(calls) == 1
    if case in ("middle", "stale", "duration", "early"):
        assert not station_clock
        return
    assert len(station_clock) == 1
    check = station_clock[0]
    if case == "resume":
        report("playing", 153.98)
    if case == "foreign":
        report("playing", 1, media_id="radio")
    if case == "duplicate":
        report("paused", 0, media_id=None, duration=None)
    if case == "stop":
        async_mock_service(hass, "media_player", "media_stop")
        await hass.services.async_call(
            "media_player", "media_stop", {"entity_id": player}, blocking=True
        )
    await hass.async_block_till_done()
    now += 3.5
    check(None)
    await hass.async_block_till_done()
    if case in ("held", "duplicate"):
        assert len(calls) == 2 and manager.active[player].index == 1
    else:
        assert len(calls) == 1


@pytest.mark.parametrize("position", [281.501, 281.999, 282.0])
@pytest.mark.parametrize("blank", [False, True])
async def test_station_reports_same_whole_second_past_nominal_end(
    hass, station_run, station_clock, player, monkeypatch, position, blank
):
    """Live: 281.501/281 playing, then only a blank paused report 1.701s later."""
    manager, calls, report = station_run
    manager.active[player].ticket.track["duration"] = 281
    now = 100.0
    monkeypatch.setattr("custom_components.zvuk.queue.monotonic", lambda: now)
    report("playing", position, duration=281)
    await hass.async_block_till_done()
    assert len(calls) == 1 and not station_clock
    now += 1.701
    if blank:
        report("paused", 0, media_id=None, duration=None)
    else:
        report("paused", position, duration=281)
    await hass.async_block_till_done()
    if position >= 282:
        assert not station_clock
        return
    assert len(station_clock) == 1 and len(calls) == 1
    now += 3.5 if blank else 0.4
    station_clock.pop()(None)
    await hass.async_block_till_done()
    assert len(calls) == 2 and manager.active[player].index == 1


@pytest.mark.parametrize("language,expected", [("ru", "Плейлист"), ("en", "playlist")])
async def test_sdk_error_uses_ha_translation(
    hass, entry, hass_ws_client, monkeypatch, language, expected
):
    from zvuk_client import OperationError

    hass.config.language = language
    client = await hass_ws_client()
    monkeypatch.setattr(
        entry.runtime_data.catalogue,
        "search",
        AsyncMock(side_effect=OperationError("playlist_not_found")),
    )
    await client.send_json_auto_id({"type": "zvuk/search", "query": "Test"})
    error = (await client.receive_json())["error"]
    assert error["translation_domain"] == "zvuk"
    assert error["translation_key"] == error["code"] == "playlist_not_found"
    assert expected.lower() in error["message"].lower()


async def test_device_limit_is_distinct_from_expired_auth(hass, entry, hass_ws_client, monkeypatch):
    from zvuk_client import DeviceLimitExceeded

    client = await hass_ws_client()
    monkeypatch.setattr(
        entry.runtime_data.catalogue,
        "search",
        AsyncMock(side_effect=DeviceLimitExceeded("device_limit")),
    )
    await client.send_json_auto_id({"type": "zvuk/search", "query": "AC/DC"})
    error = (await client.receive_json())["error"]
    assert error["translation_key"] == error["code"] == "device_limit"


async def test_account_device_id_survives_reload(hass, monkeypatch):
    from uuid import UUID

    ids = []

    def make_client(token, **kwargs):
        ids.append(kwargs["device_id"])
        return AsyncMock()

    monkeypatch.setattr("custom_components.zvuk.music_account.PersonalZvuk", make_client)
    cfg = MockConfigEntry(domain="zvuk")
    cfg.add_to_hass(hass)
    for _ in range(2):
        assert await hass.config_entries.async_setup(cfg.entry_id)
        client = cfg.runtime_data.accounts._factory(_SAMPLE)
        await client.aclose()
        assert await hass.config_entries.async_unload(cfg.entry_id)
        await hass.async_block_till_done()
    assert ids[0] == ids[1] and ids[0] != cfg.entry_id
    assert UUID(ids[0]).version == 5


@pytest.mark.parametrize(("position", "duration"), [(False, None), (0, False)])
async def test_invalid_empty_pause_does_not_confirm_end(
    hass, station_run, station_clock, position, duration
):
    """False in a broken report is not a measured zero."""
    _, calls, report = station_run
    report("playing", 153.5)
    report("paused", 153.8)
    await hass.async_block_till_done()
    assert len(station_clock) == 1
    report("paused", position, media_id=None, duration=duration)
    await hass.async_block_till_done()
    assert len(calls) == 1
    assert not station_clock
