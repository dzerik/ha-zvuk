"""Public playback commands against isolated HA, private storage and a stubbed Zvuk."""

from __future__ import annotations

import pytest
from homeassistant.core import Context
from pytest_homeassistant_custom_component.common import async_mock_service

from . import test_standalone as standalone

entry, player, signed = standalone.entry, standalone.player, standalone.signed

pytestmark = pytest.mark.usefixtures("enable_custom_integrations")

_SOURCE = {"kind": "playlist", "id": "918", "title": "Семейный плейлист"}


@pytest.fixture
async def playback(hass, entry, signed, player, hass_admin_user):
    """Send commands as the active profile and expose only HA service calls."""
    context = Context(user_id=hass_admin_user.id)
    calls = async_mock_service(hass, "media_player", "play_media")

    async def command(action, current=None, **data):
        if current:
            data["revision"] = current["revision"]
        return await entry.runtime_data.queues.request(
            context, {"player": player, "action": action, **data}
        )

    return command, calls


async def test_repeated_track_keys_follow_edits_and_navigation(playback):
    command, _ = playback
    start = await command("start", track_ids=["42", "42", "43"], source=_SOURCE)
    first, second, third = start["entry_ids"]
    assert len({first, second, third}) == 3
    moved = await command("move", start, index=1, to_index=2)
    assert moved["entry_ids"] == [first, third, second]
    queued = await command("enqueue", moved, track_ids=["42"])
    assert queued["entry_ids"][3] not in start["entry_ids"]
    removed = await command("remove", queued, index=1)
    selected = await command("next", removed)
    assert selected["track_ids"] == ["42", "42", "42"]
    assert selected["entry_ids"] == [first, second, queued["entry_ids"][3]]
    assert selected["index"] == 1
    assert selected["source"] == _SOURCE


def frame(hass, player, state, url, position, features=514):
    """Report a single HA player event, including media_seek when available."""
    hass.states.async_set(
        player,
        state,
        {
            "supported_features": features,
            "media_content_id": url,
            "media_position": position,
            "media_duration": 230,
        },
        force_update=True,
    )


async def test_reload_waits_for_explicit_restore_and_seeks_owned_stream(
    hass, entry, playback, player, monkeypatch
):
    command, calls = playback
    started = await command("start", track_ids=["42", "42", "44"], index=1, source=_SOURCE)
    url = calls[0].data["media_content_id"]
    frame(hass, player, "playing", url, 19.2)
    frame(hass, player, "paused", url, 23.8)
    frame(hass, player, "paused", "", 0)
    await hass.async_block_till_done()
    factory = entry.runtime_data.accounts._factory
    assert await hass.config_entries.async_reload(entry.entry_id)
    monkeypatch.setattr(entry.runtime_data.accounts, "_factory", factory)
    assert len(calls) == 1
    saved = await command("status")
    assert saved["restorable"] and saved["position"] == 23
    assert saved["source"] == _SOURCE
    assert saved["track_ids"] == started["track_ids"]
    assert saved["entry_ids"] == started["entry_ids"]
    assert saved["index"] == 1 and saved["revision"] != started["revision"]
    assert url not in str(saved)
    assert not entry.runtime_data.streams.tickets
    history = []

    async def play(call):
        history.append(call.data["media_content_id"])
        frame(hass, player, "playing", history[0], 0)

    async def seek(call):
        history.append(call.data["seek_position"])
        frame(hass, player, "playing", history[0], history[1])

    hass.services.async_register("media_player", "play_media", play)
    hass.services.async_register("media_player", "media_seek", seek)
    restored = await command("restore", saved)
    assert history[0] != url and history[1:] == [23]
    assert not restored["restorable"] and restored["position"] == 23
    assert restored["entry_ids"] == saved["entry_ids"]
    assert restored["revision"] != saved["revision"]


async def test_paused_checkpoint_ignores_single_late_zero(hass, player, playback):
    command, calls = playback
    await command("start", track_ids=["42", "43"])
    url = calls[0].data["media_content_id"]
    frame(hass, player, "playing", url, 39)
    frame(hass, player, "paused", url, 40)
    frame(hass, player, "playing", url, 0)
    frame(hass, player, "paused", "", 0)
    await hass.async_block_till_done()
    assert (await command("status"))["position"] == 40
    assert len(calls) == 1


def page(*ids):
    """Build the public SDK response, with an optional canonical recording ID."""
    return {
        "tracks": [
            {"id": item[0], "canonical_id": item[1], "title": item[2], "duration": item[3]}
            if isinstance(item, tuple)
            else {"id": item}
            for item in ids
        ]
    }


async def test_wave_tops_up_only_once_and_filters_recent_recordings(hass, entry, playback, player):
    command, calls = playback
    api = entry.runtime_data.accounts._factory(None)
    api.flow.side_effect = [
        page(("42", "420", "Music", 230), "43", "44"),
        page(
            "43",
            ("45", "420", "Music", 230),
            ("46", "420", "Edit", 230),
            "46",
            ("47", "420", "Music", 450),
        ),
    ]
    start = await command("personal")
    assert start["track_ids"] == ["42", "43", "44"]
    for position in (1, 2, 3):
        frame(hass, player, "playing", calls[0].data["media_content_id"], position)
    await hass.async_block_till_done()
    filled = await command("status")
    assert filled["track_ids"] == ["42", "43", "44", "46", "47"]
    assert filled["entry_ids"][:3] == start["entry_ids"]
    assert len(calls) == 1 and api.flow.await_count == 2


async def test_wave_filters_keep_current_and_manual_rows_after_reload(
    hass, entry, playback, player
):
    command, calls = playback
    api = entry.runtime_data.accounts._factory(None)
    options = {"mood": 0.3, "vocal": 0, "genres": ["rock"]}
    api.flow.side_effect = [page("42", "43", "44", "45"), page("51", "52")]
    start = await command("personal", options=options)
    assert start["options"] == options
    frame(hass, player, "playing", calls[0].data["media_content_id"], 15)
    queued = await command("enqueue", start, track_ids=["42", "46"])
    filters = {"popular": 0.6, "language": "foreign", "energy": 0.2}
    changed = await command("configure", queued, options=filters)
    assert changed["options"] == filters
    assert changed["entry_ids"][:3] == [start["entry_ids"][0], *queued["entry_ids"][-2:]]
    await hass.async_block_till_done()
    current = await command("status")
    assert current["track_ids"] == ["42", "42", "46", "51", "52"]
    assert len(calls) == 1
    assert await hass.config_entries.async_reload(entry.entry_id)
    saved = await command("status")
    assert saved["options"] == filters
    assert saved["track_ids"] == current["track_ids"]
    assert [call.kwargs["options"] for call in api.flow.await_args_list] == [options, filters]


@pytest.mark.parametrize("skipped", [True, False])
async def test_wave_feedback_measures_listening_without_pause_or_seek(
    hass, entry, playback, player, monkeypatch, skipped
):
    now = 100.0
    monkeypatch.setattr("custom_components.zvuk.queue.monotonic", lambda: now)
    command, calls = playback
    api = entry.runtime_data.accounts._factory(None)
    api.flow.side_effect = [page("42", "43", "44", "45"), page("46", "47")]
    start = await command("personal")
    url = calls[0].data["media_content_id"]
    frame(hass, player, "playing", url, 0)
    await hass.async_block_till_done()
    now += 10
    frame(hass, player, "paused", url, 10)
    await hass.async_block_till_done()
    now += 80
    frame(hass, player, "playing", url, 10)
    await hass.async_block_till_done()
    now += 4
    frame(hass, player, "playing", url, 225)
    await hass.async_block_till_done()
    now += 4
    frame(hass, player, "playing", url, 229)
    await hass.async_block_till_done()
    assert api.flow.await_count == 1
    if skipped:
        await command("next", start)
    else:
        frame(hass, player, "idle", url, 230)
        frame(hass, player, "idle", url, 230)
    await hass.async_block_till_done()
    assert len(calls) == 2
    frame(hass, player, "playing", calls[1].data["media_content_id"], 0)
    frame(hass, player, "playing", calls[1].data["media_content_id"], 1)
    await hass.async_block_till_done()
    assert api.flow.await_count == 2
    assert api.flow.await_args.kwargs == {
        "feedback": {
            "trackId": "42",
            "trackDuration": 230,
            "playDuration": 18,
            "isSkipped": skipped,
        }
    }


async def test_preload_resolves_before_downloading_and_never_plays_a_removed_row(
    hass, entry, playback, player, monkeypatch
):
    from custom_components.zvuk import stream

    command, calls = playback
    api = entry.runtime_data.accounts._factory(None)
    started = await command("start", track_ids=["42", "43", "44"])
    url = calls[0].data["media_content_id"]
    downloads = []
    original = stream._download

    async def download(url, path):
        downloads.append(url)
        await original(url, path)

    monkeypatch.setattr(stream, "_download", download)
    api.stream.reset_mock()
    frame(hass, player, "playing", url, 192)
    frame(hass, player, "playing", url, 193)
    await hass.async_block_till_done()
    api.stream.assert_awaited_once_with("43")
    assert not downloads
    frame(hass, player, "playing", url, 210)
    await hass.async_block_till_done()
    api.stream.assert_awaited_once_with("43")
    assert len(downloads) == 1
    edited = await command("remove", started, index=1)
    following = await command("next", edited)
    assert following["track_ids"][following["index"]] == "44"
    assert len(downloads) == len(calls) == 2


async def test_failed_early_link_does_not_block_preparation_or_manual_next(
    hass, entry, playback, player
):
    from zvuk_client.zvuk_personal import PersonalError

    command, calls = playback
    api = entry.runtime_data.accounts._factory(None)
    started = await command("start", track_ids=["42", "43"])
    url = calls[0].data["media_content_id"]
    resolve = api.stream.side_effect
    api.stream.side_effect = PersonalError("offline")
    frame(hass, player, "playing", url, 192)
    await hass.async_block_till_done()
    api.stream.side_effect = resolve
    frame(hass, player, "playing", url, 215)
    await hass.async_block_till_done()
    result = await command("next", started)
    assert result["index"] == 1 and len(calls) == 2


async def test_saved_queue_is_scoped_to_account_player_and_revision(
    hass, entry, playback, player, signed, hass_admin_user
):
    from homeassistant.helpers import entity_registry as er
    from pytest_homeassistant_custom_component.common import MockUser

    from custom_components.zvuk.music_account import AccountError

    command, calls = playback
    started = await command("start", track_ids=["42", "42"])
    assert await hass.config_entries.async_reload(entry.entry_id)
    queues = entry.runtime_data.queues
    saved = await command("status")
    stranger = Context(user_id=MockUser(is_owner=True).add_to_hass(hass).id)
    assert not (await queues.request(stranger, {"action": "status", "player": player}))["track_ids"]
    owner = Context(user_id=hass_admin_user.id)
    other = er.async_get(hass).async_get_or_create("media_player", "cast", "kitchen")
    frame(hass, other.entity_id, "idle", "", 0)
    assert not (await queues.request(owner, {"action": "status", "player": other.entity_id}))[
        "track_ids"
    ]
    with pytest.raises(AccountError, match="queue_changed"):
        await command("restore", started)
    frame(hass, player, "playing", "radio", 3)
    with pytest.raises(AccountError, match="queue_changed"):
        await command("restore", saved)
    await entry.runtime_data.accounts.request(
        hass_admin_user.id, {"action": "disconnect", "revision": signed["revision"]}
    )
    assert not (await command("status"))["track_ids"]
    assert len(calls) == 1


async def test_station_disappearing_at_shutdown_keeps_the_last_position(
    hass, entry, playback, player
):
    command, calls = playback
    start = await command("start", track_ids=["42", "43"])
    url = calls[0].data["media_content_id"]
    frame(hass, player, "playing", url, 25.5)
    frame(hass, player, "unavailable", "", 0)
    await hass.async_block_till_done()
    assert await hass.config_entries.async_reload(entry.entry_id)
    frame(hass, player, "idle", "", 0)
    saved = await command("status")
    assert saved["entry_ids"] == start["entry_ids"]
    assert saved["restorable"] and saved["position"] == 25
    assert not (await command("clear", saved))["track_ids"]
    assert await hass.config_entries.async_reload(entry.entry_id)
    assert not (await command("status"))["track_ids"]
    assert len(calls) == 1


@pytest.mark.parametrize("event", ["finish", "pause", "replace"])
async def test_wave_boundary_joins_preload_and_discards_late_results(
    hass, entry, playback, player, event
):
    import asyncio

    command, calls = playback
    api = entry.runtime_data.accounts._factory(None)
    started, release = asyncio.Event(), asyncio.Event()

    async def delayed():
        if api.flow.await_count == 1:
            return page("42")
        started.set()
        try:
            await release.wait()
        except asyncio.CancelledError:
            pass  # Simulate a remote response already in flight.
        return page("43")

    api.flow.side_effect = delayed
    await command("personal")
    url = calls[0].data["media_content_id"]
    frame(hass, player, "playing", url, 229)
    async with asyncio.timeout(2):
        await started.wait()
    if event == "replace":
        async with asyncio.timeout(2):
            await command("start", track_ids=["57"])
    else:
        frame(hass, player, "idle", url, 230)
        if event == "pause":
            async_mock_service(hass, "media_player", "media_pause")
            await hass.services.async_call(
                "media_player", "media_pause", {"entity_id": player}, blocking=True
            )
    release.set()
    await hass.async_block_till_done()
    current = await command("status")
    assert (
        current["track_ids"] == {"finish": ["42", "43"], "pause": ["42"], "replace": ["57"]}[event]
    )
    assert len(calls) == (1 if event == "pause" else 2)
    assert api.flow.await_count == 2


async def test_user_pause_during_restore_prevents_seek(hass, entry, playback, player, monkeypatch):
    from custom_components.zvuk.music_account import AccountError

    command, calls = playback
    await command("start", track_ids=["42", "43"])
    frame(hass, player, "playing", calls[0].data["media_content_id"], 21)
    await hass.async_block_till_done()
    factory = entry.runtime_data.accounts._factory
    assert await hass.config_entries.async_reload(entry.entry_id)
    monkeypatch.setattr(entry.runtime_data.accounts, "_factory", factory)
    frame(hass, player, "idle", "", 0)
    saved = await command("status")
    async_mock_service(hass, "media_player", "media_pause")

    async def play(call):
        await hass.services.async_call(
            "media_player", "media_pause", {"entity_id": player}, blocking=True
        )
        frame(hass, player, "playing", call.data["media_content_id"], 0)

    seeks = []

    async def seek(call):
        seeks.append(call.data["seek_position"])
        frame(hass, player, "playing", hass.states.get(player).attributes["media_content_id"], 21)

    hass.services.async_register("media_player", "play_media", play)
    hass.services.async_register("media_player", "media_seek", seek)
    with pytest.raises(AccountError, match="queue_changed"):
        await command("restore", saved)
    assert not seeks
    assert (await command("status"))["restorable"]


async def test_external_player_can_resume_after_pause_without_a_stale_advance(
    hass, entry, hass_admin_user, signed
):
    from homeassistant.helpers import entity_registry as er

    other = er.async_get(hass).async_get_or_create("media_player", "cast", "study")
    device = other.entity_id
    frame(hass, device, "idle", "", 0)
    calls = async_mock_service(hass, "media_player", "play_media")
    async_mock_service(hass, "media_player", "media_pause")
    await entry.runtime_data.queues.request(
        Context(user_id=hass_admin_user.id),
        {"action": "start", "player": device, "track_ids": ["42", "43"]},
    )
    url = calls[0].data["media_content_id"]
    frame(hass, device, "playing", url, 200)
    await hass.services.async_call(
        "media_player", "media_pause", {"entity_id": device}, blocking=True
    )
    frame(hass, device, "playing", url, 201)
    frame(hass, device, "paused", url, 200)
    await hass.async_block_till_done()
    assert len(calls) == 1
    frame(hass, device, "playing", url, 201)
    frame(hass, device, "playing", url, 229)
    frame(hass, device, "idle", url, 230)
    await hass.async_block_till_done()
    assert len(calls) == 2


async def test_live_source_owns_the_output_without_auto_advance(
    hass, entry, playback, player, hass_admin_user
):
    from custom_components.zvuk.access import target

    command, calls = playback
    await command("start", track_ids=["42", "43"])
    url = calls[0].data["media_content_id"]
    frame(hass, player, "playing", url, 229)
    context = Context(user_id=hass_admin_user.id)
    output = await target(hass, context, player)
    async with entry.runtime_data.queues.live_source(context, output):
        frame(hass, player, "idle", url, 230)
    frame(hass, player, "playing", "radio", 0)
    await hass.async_block_till_done()
    assert len(calls) == 1
    assert not (await command("status"))["track_ids"]


async def test_long_personal_wave_rolls_past_the_queue_limit(hass, entry, playback, player):
    command, calls = playback
    api = entry.runtime_data.accounts._factory(None)
    api.flow.side_effect = [
        page(*(str(i) for i in range(1, 2001))),
        page("2000", "2001", "2002"),
    ]
    start = await command("personal", index=1999)
    frame(hass, player, "playing", calls[0].data["media_content_id"], 15)
    await hass.async_block_till_done()
    current = await command("next", start)
    assert len(current["track_ids"]) <= 2000
    assert current["track_ids"][current["index"]] == "2001"
    assert current["entry_ids"][current["index"] - 1] == start["entry_ids"][start["index"]]
    assert api.flow.await_count == 2


async def test_current_exposes_the_exact_repeated_entry_for_highlighting(
    hass, entry, playback, player, hass_admin_user
):
    command, calls = playback
    start = await command("start", track_ids=["42", "42"], index=1, source=_SOURCE)
    frame(hass, player, "playing", calls[0].data["media_content_id"], 15)
    now = await entry.runtime_data.queues.current(Context(user_id=hass_admin_user.id), player)
    status = await command("status")
    assert now["entry_id"] == status["entry_id"] == start["entry_ids"][1]
    assert now["source"] == _SOURCE


@pytest.mark.parametrize("options", [{"vocal": True}, {"genres": ["ROCK"]}, {"genres": ["a" * 49]}])
async def test_invalid_wave_filters_are_rejected_before_upstream(
    hass_ws_client, entry, playback, player, options
):
    api = entry.runtime_data.accounts._factory(None)
    api.flow.return_value = page("42")
    client = await hass_ws_client()
    try:
        await client.send_json_auto_id(
            {"type": "zvuk/queue", "action": "personal", "player": player, "options": options}
        )
        assert not (await client.receive_json())["success"]
        api.flow.assert_not_awaited()
    finally:
        await client.close()


async def test_pause_command_freezes_progress_until_confirmed_resume(
    hass, playback, player, monkeypatch
):
    now = 100.0
    monkeypatch.setattr("custom_components.zvuk.queue.monotonic", lambda: now)
    command, calls = playback
    await command("start", track_ids=["42", "43"])
    url = calls[0].data["media_content_id"]
    frame(hass, player, "playing", url, 40)
    async_mock_service(hass, "media_player", "media_pause")
    now += 1
    await hass.services.async_call(
        "media_player", "media_pause", {"entity_id": player}, blocking=True
    )
    now += 18
    frame(hass, player, "playing", url, 0)
    await hass.async_block_till_done()
    assert (await command("status"))["position"] == 41
    assert len(calls) == 1


async def test_restoring_previous_occurrence_never_repeats_a_reported_skip(
    hass, entry, playback, player, monkeypatch
):
    command, calls = playback
    factory = entry.runtime_data.accounts._factory
    api = factory(None)
    api.flow.side_effect = [
        page("42", "43", "44", "45"),
        page("46", "47"),
        page("48", "49"),
    ]
    first = await command("personal")
    frame(hass, player, "playing", calls[0].data["media_content_id"], 0)
    second = await command("next", first)
    frame(hass, player, "playing", calls[1].data["media_content_id"], 0)
    await hass.async_block_till_done()
    previous = await command("previous", second)
    assert previous["entry_id"] == first["entry_id"]
    assert await hass.config_entries.async_reload(entry.entry_id)
    monkeypatch.setattr(entry.runtime_data.accounts, "_factory", factory)
    frame(hass, player, "idle", "", 0)
    saved = await command("status")
    restored = await command("restore", saved)
    frame(hass, player, "playing", calls[-1].data["media_content_id"], 0)
    await command("next", restored)
    frame(hass, player, "playing", calls[-1].data["media_content_id"], 0)
    await hass.async_block_till_done()
    reports = [
        call.kwargs["feedback"] for call in api.flow.await_args_list if "feedback" in call.kwargs
    ]
    assert [item["trackId"] for item in reports] == ["42"]


async def test_transfer_keeps_wave_context_without_reporting_a_skip(
    hass, entry, playback, player, hass_admin_user, monkeypatch
):
    from homeassistant.components.media_player import MediaPlayerEntityFeature as Feature
    from homeassistant.helpers import entity_registry as er

    now = 100.0
    monkeypatch.setattr("custom_components.zvuk.queue.monotonic", lambda: now)
    other = er.async_get(hass).async_get_or_create("media_player", "cast", "study").entity_id
    features = Feature.PLAY_MEDIA | Feature.SEEK | Feature.STOP
    frame(hass, other, "idle", "", 0, features)
    command, calls = playback
    api = entry.runtime_data.accounts._factory(None)
    api.flow.side_effect = [page("42", "43", "44", "45"), page("46", "47")]
    start = await command("personal", options={"energy": 0.3}, source=_SOURCE)
    frame(hass, player, "playing", calls[0].data["media_content_id"], 8, features)
    now += 7

    async def play(call):
        nonlocal now
        now += 3
        frame(hass, other, "playing", call.data["media_content_id"], 8, features)

    async def stop(_call):
        frame(hass, player, "idle", "", 0, features)

    hass.services.async_register("media_player", "play_media", play)
    hass.services.async_register("media_player", "media_stop", stop)
    async_mock_service(hass, "media_player", "media_seek")
    moved = await command("transfer", start, destination=other)
    assert moved["source"] == _SOURCE
    assert moved["entry_ids"] == start["entry_ids"]
    assert moved["options"] == start["options"]
    assert not (await command("status"))["track_ids"]
    assert api.flow.await_count == 1
    now += 4
    await entry.runtime_data.queues.request(
        Context(user_id=hass_admin_user.id),
        {"action": "next", "player": other, "revision": moved["revision"]},
    )
    await hass.async_block_till_done()
    assert api.flow.await_count == 2
    assert api.flow.await_args.kwargs["feedback"]["playDuration"] == 11


async def test_edit_after_idle_advances_to_updated_next_row(
    hass, entry, playback, player, monkeypatch
):
    """Edit the future rows while the single completion task is waiting to run."""
    command, calls = playback
    start = await command("start", track_ids=["42", "43", "42"])
    queues = entry.runtime_data.queues
    advance = queues._advance
    pending = []

    async def hold(device, completion):
        pending.append((device, completion))

    monkeypatch.setattr(queues, "_advance", hold)
    url = calls[0].data["media_content_id"]
    frame(hass, player, "playing", url, 229)
    frame(hass, player, "idle", url, 230)
    frame(hass, player, "idle", url, 230)
    await hass.async_block_till_done()
    assert len(pending) == 1
    await command("remove", start, index=1)
    await advance(*pending[0])
    await hass.async_block_till_done()
    assert len(calls) == 2
    assert (await command("status"))["entry_id"] == start["entry_ids"][2]
