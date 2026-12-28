"""Playback sources before speaker commands."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, call

import pytest

from custom_components.zvuk.music_account import AccountError
from custom_components.zvuk.play_sources import resolve_tracks


@pytest.fixture
def service():
    return SimpleNamespace(catalogue=AsyncMock(), accounts=AsyncMock())


async def resolve(s, **data):
    return await resolve_tracks(s, "user", "rev", data)


async def test_order(service):
    data = [
        {"source": "tracks", "track_ids": ["7", "4", "7"]},
        {"source": "track", "content_id": "9"},
    ]
    assert await resolve(service, sources=data, limit=3) == ["7", "4", "7"]


async def test_endless_empty_pages_are_bounded(service):
    get = service.catalogue.get_playlist
    get.side_effect = [{"tracks": [], "next_offset": i + 1} for i in range(65)]
    with pytest.raises(AccountError):
        await resolve(service, source="playlist", content_id="21")
    assert get.await_count <= 64


async def test_pages_and_multiple_playlists(service):
    get = service.catalogue.get_playlist
    get.side_effect = [
        {"tracks": [{"id": "7"}], "next_offset": 48},
        {"tracks": [{"id": "8"}]},
        {"tracks": [{"id": "9"}]},
    ]
    assert await resolve(service, source="playlist", content_ids=["21", "22"]) == ["7", "8", "9"]
    assert get.await_args_list == [call("21", 0), call("21", 48), call("22", 0)]
    get.side_effect = [{"tracks": [], "next_offset": 0}]
    with pytest.raises(AccountError):
        await resolve(service, source="playlist", content_id="21")


@pytest.mark.parametrize("kind", ["favorites", "history"])
async def test_current_list(service, kind):
    req = service.accounts.request
    req.side_effect = [{}, {"playback_ids": ["3", "2"]}, AccountError("account_changed")]
    assert await resolve(service, source=kind) == ["3", "2"]
    assert [c.args[1]["action"] for c in req.await_args_list] == ["sync", "library"]
    assert all(c.args[1]["revision"] == "rev" for c in req.await_args_list)
    with pytest.raises(AccountError, match="account_changed"):
        await resolve(service, source=kind)


async def test_personal_genres(service):
    service.accounts.request.return_value = {"tracks": [{"id": "123"}]}
    opts = {"genres": ["rock", "jazz"], "mood": 0.4}
    assert await resolve(service, source="personal", options=opts) == ["123"]
    assert service.accounts.request.await_args.args[1]["options"] == opts


async def test_no_music(service):
    service.catalogue.search.return_value = {"tracks": []}
    with pytest.raises(AccountError):
        await resolve(service, source="search", query="no music")


@pytest.mark.parametrize(("policy", "expected"), [("clean", ["1", "2", "1"]), ("kids", ["1", "1"])])
async def test_strict_filter(service, policy, expected):
    service.catalogue.catalogue.return_value = {
        "getTracks": [
            {"id": "1", "explicit": False, "childParam": "child"},
            {"id": "2", "explicit": False},
            {"id": "3", "childParam": "child"},
            {"id": "4", "explicit": True, "childParam": "child"},
        ]
    }
    assert (
        await resolve(
            service,
            source="tracks",
            track_ids=["4", "1", "2", "3", "1", "5"],
            content_filter=policy,
        )
        == expected
    )


async def test_kids_only(service):
    service.catalogue.catalogue.return_value = {
        "kidsWaveContent": [
            {"id": "12", "explicit": False, "childParam": "child"},
            {"id": "13", "explicit": False},
            {"id": "14", "explicit": True, "childParam": "child"},
        ]
    }
    assert await resolve(service, source="kids") == ["12"]


@pytest.mark.parametrize(
    "source",
    [
        "related",
        "release",
        "artist",
        "radio_artist",
        "radio_track",
        "radio_release",
        "radio_playlist",
        "wave",
        "personal_playlist",
        "recommendations",
    ],
)
async def test_more_sources(service, source):
    c = service.catalogue
    songs = [{"id": "7"}]
    c.get_artist.return_value = c.get_release.return_value = c.get_radio.return_value = {
        "tracks": songs
    }
    c.discover.related.return_value = songs
    c.catalogue.return_value = {"recommenderRadio": {"tracks": songs}}
    service.accounts.request.return_value = {"playlists": [{"id": "3"}], "playback_ids": ["7"]}
    assert await resolve(service, source=source, content_id="3") == ["7"]
