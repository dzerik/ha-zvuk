"""Private audiobook bookmarks survive the end of a queue, without autoplay."""

from __future__ import annotations

import pytest
from homeassistant.core import Context
from pytest_homeassistant_custom_component.common import MockUser, async_mock_service

from custom_components.zvuk.music_account import AccountError

from . import test_standalone as standalone
from .test_queue_sessions import frame

entry, player, signed = standalone.entry, standalone.player, standalone.signed
pytestmark = pytest.mark.usefixtures("enable_custom_integrations")


@pytest.fixture
async def book(hass, entry, player, signed, hass_admin_user, monkeypatch):
    context = Context(user_id=hass_admin_user.id)
    factory = entry.runtime_data.accounts._factory
    factory(None).spoken_stream.side_effect = lambda tid, kind: (
        "https://cdn.example/chapter",
        {"id": tid, "kind": kind, "duration": 230, "title": "Глава"},
    )
    calls = async_mock_service(hass, "media_player", "play_media")

    async def play(chapter="42", **extra):
        return await entry.runtime_data.queues.request(
            context,
            {
                "player": player,
                "action": "start",
                "track_ids": [chapter],
                "source": {"kind": "book", "id": "101", "title": "Книга"},
                "spoken_kind": "chapter",
                **extra,
            },
        )

    async def reload():
        assert await hass.config_entries.async_reload(entry.entry_id)
        monkeypatch.setattr(entry.runtime_data.accounts, "_factory", factory)

    return play, calls, reload


async def test_bookmark_is_private_and_outlives_music_and_reload(
    hass, entry, player, book, hass_admin_user, signed
):
    play, calls, reload = book
    owner = hass_admin_user.id
    await play()
    url = calls[0].data["media_content_id"]
    frame(hass, player, "playing", url, 19)
    frame(hass, player, "paused", url, 61.8)
    frame(hass, player, "paused", "", 0)
    await entry.runtime_data.queues.request(
        Context(user_id=owner), {"action": "start", "player": player, "track_ids": ["50"]}
    )
    await reload()
    queues = entry.runtime_data.queues
    assert len(calls) == 2
    assert await queues.bookmark(owner, "101") == {"chapter_id": "42", "position": 61}
    assert not await queues.bookmark(owner, "102")
    stranger = MockUser(is_owner=True).add_to_hass(hass)
    assert not await queues.bookmark(stranger.id, "101")
    await entry.runtime_data.accounts.request(
        owner, {"action": "disconnect", "revision": signed["revision"]}
    )
    assert not await queues.bookmark(owner, "101")


async def test_resume_requires_matching_chapter_and_uses_the_new_owned_url(
    hass, entry, player, book, hass_admin_user
):
    play, calls, reload = book
    await play()
    old = calls[0].data["media_content_id"]
    frame(hass, player, "playing", old, 1)
    assert not await entry.runtime_data.queues.bookmark(hass_admin_user.id, "101")
    frame(hass, player, "paused", old, 23)
    await reload()
    frame(hass, player, "idle", "", 0)
    with pytest.raises(AccountError, match="queue_changed"):
        await play("43", resume_chapter=True)
    assert len(calls) == 1
    history = []

    async def start(call):
        history.append(call.data["media_content_id"])
        frame(hass, player, "playing", history[0], 0)

    async def seek(call):
        history.append(call.data["seek_position"])
        frame(hass, player, "playing", history[0], history[1])

    hass.services.async_register("media_player", "play_media", start)
    hass.services.async_register("media_player", "media_seek", seek)
    await play(resume_chapter=True)
    assert history[0] != old and history[1:] == [23]
    frame(hass, player, "playing", history[0], 220)
    assert not await entry.runtime_data.queues.bookmark(hass_admin_user.id, "101")


async def test_last_idle_sample_finishes_only_the_owned_chapter(
    hass, entry, player, book, hass_admin_user
):
    play, calls, _ = book
    await play()
    url = calls[0].data["media_content_id"]
    frame(hass, player, "playing", url, 80)
    frame(hass, player, "idle", url, 230)
    assert not await entry.runtime_data.queues.bookmark(hass_admin_user.id, "101")
    assert len(calls) == 1
