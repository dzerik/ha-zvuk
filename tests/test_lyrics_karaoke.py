"""Private karaoke for the active account and explicit external lookup."""

from __future__ import annotations

from unittest.mock import AsyncMock

import httpx
import pytest
from zvuk_client.lyrics_fallback import LyricsFallback

from custom_components.zvuk.music_account import MusicAccounts

CARD = {
    "id": 42,
    "title": "Песня",
    "artists": [{"title": "Артист"}],
    "album": {"title": "Первый"},
    "duration": 80,
}


@pytest.fixture
async def profile(hass):
    requests = []

    def external(request):
        requests.append(request)
        return httpx.Response(
            200,
            json={
                "trackName": "Песня",
                "artistName": "Артист",
                "albumName": "Первый",
                "duration": 80,
                "instrumental": False,
                "syncedLyrics": "[00:02.03]Один два\n[00:04.08]Три",
            },
        )

    client = AsyncMock()
    client.validate.return_value = "321"
    client.get_tracks.return_value = [CARD]
    client.lyrics.return_value = {
        "lyrics": "Один два\nТри",
        "translation": "One two\nThree",
        "type": "text",
    }
    manager = MusicAccounts(hass, factory=lambda token: client)
    await manager.fallback.aclose()
    manager.fallback = LyricsFallback(transport=httpx.MockTransport(external))
    status = await manager.connect("u1", "fake-personal-token", "")
    track = {"revision": status["revision"], "track_id": "42", "lines": []}
    yield manager, client, track, requests
    await manager.close()


async def test_active_profile_explicitly_opts_in_to_timing_and_estimated_words(profile):
    manager, client, track, requests = profile
    original = await manager.karaoke("u1", track, 80)
    assert original["source"] == "Zvuk" and not requests
    client.get_tracks.assert_not_called()
    aligned = await manager.karaoke("u1", track, 80, use_fallback=True)
    assert aligned["source"] == "LRCLIB"
    assert aligned["original"] == "Один два\nТри"
    assert aligned["translation"] == "One two\nThree"
    assert aligned["lines"][0]["start"] == 2.03
    assert not aligned["lines"][0]["words"]
    assert (await manager.karaoke("u1", track, 80)) == original
    karaoke = await manager.karaoke("u1", track, 80, use_fallback=True, estimated=True)
    assert karaoke["lines"][0]["timing"] == "estimated"
    assert karaoke["lines"][0]["words"][1]["text"] == "два"
    assert len(requests) == 1
    assert "x-auth-token" not in requests[0].headers
    assert set(requests[0].url.params) == {"track_name", "artist_name", "album_name", "duration"}
    assert "Один" not in repr(await manager.store.async_load())


@pytest.mark.parametrize(
    "native",
    [
        {"type": "subtitle", "lyrics": "[00:00.00]Первая <00:01.00>строка<00:03.00>"},
        {"type": "text", "lyrics": "[0,3000](0,1000,0)Первая (1000,2000,0)строка"},
    ],
)
async def test_native_word_timing_wins_even_with_both_options(profile, native):
    manager, client, track, requests = profile
    client.lyrics.return_value = native
    result = await manager.karaoke("u1", track, 80, use_fallback=True, estimated=True)
    assert result["source"] == "Zvuk"
    assert result["lines"][0]["timing"] == "synced"
    assert result["lines"][0]["words"][1]["start"] == 1
    client.get_tracks.assert_not_called()
    assert not requests


async def test_disconnected_stale_or_mismatched_identity_does_not_send_metadata(profile):
    manager, client, track, requests = profile
    assert await manager.karaoke("unknown", track, 80, use_fallback=True) == track
    stale = dict(track, revision="changed")
    assert await manager.karaoke("u1", stale, 80, use_fallback=True) == stale
    client.lyrics.assert_not_called()
    client.get_tracks.return_value = [dict(CARD, id=43)]
    assert (await manager.karaoke("u1", track, 80, use_fallback=True))["source"] == "Zvuk"
    client.get_tracks.return_value = [CARD]
    assert (await manager.karaoke("u1", track, 120, use_fallback=True))["source"] == "Zvuk"
    client.get_tracks.side_effect = TimeoutError
    assert (await manager.karaoke("u1", track, 80, use_fallback=True))["source"] == "Zvuk"
    assert not requests
