"""Speculative source resolution and playback against isolated HA and a stub CDN."""

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest

from custom_components.zvuk import stream
from custom_components.zvuk.music_account import AccountError

_MP3 = (bytes.fromhex("fffb9000") + bytes(413)) * 80


@pytest.fixture
async def playback(hass, monkeypatch):
    accounts = AsyncMock()
    accounts.status.return_value = {"connected": True, "expired": False, "revision": "r1"}
    accounts.request.side_effect = lambda owner, msg: (
        "https://cdn.example/path?sig=private",
        {"id": msg["content_id"], "duration": 2},
    )
    downloads = []

    async def download(url, path):
        downloads.append(url)
        await asyncio.to_thread(path.write_bytes, _MP3)

    monkeypatch.setattr(stream, "_download", download)
    monkeypatch.setattr(stream, "get_url", lambda *a, **kw: "http://ha.test:8123")
    manager = stream.Streams(hass, accounts)
    yield manager, accounts, downloads
    await manager.close()
    await hass.async_block_till_done()


async def test_preload_resolves_only_link_and_prepare_reuses_it_once(playback, hass_admin_user):
    manager, accounts, downloads = playback
    owner = hass_admin_user.id
    await manager.preload(owner, "r1", "42")
    await manager.preload(owner, "r1", "42")
    assert accounts.request.await_count == 1
    assert not downloads and not manager.tickets
    ticket = await manager.prepare(owner, "r1", None, "42")
    assert accounts.request.await_count == 1
    assert downloads == ["https://cdn.example/path?sig=private"]
    assert "private" not in repr(ticket)
    assert await manager.file(ticket.key) == ticket.path
    await manager.prepare(owner, "r1", None, "42")
    assert accounts.request.await_count == 2


@pytest.mark.parametrize(
    ("lifetime", "elapsed", "reuse"),
    [(None, 46, False), (20, 21, False), (180, 46, False), (180, 25, True), (0, 0, False)],
)
async def test_preload_expires_by_shorter_of_link_and_cache(
    playback, hass_admin_user, monkeypatch, lifetime, elapsed, reuse
):
    manager, accounts, _ = playback
    owner = hass_admin_user.id
    track = {"id": "42", "duration": 2}
    if lifetime is not None:
        track["expires_at"] = (datetime.now(UTC) + timedelta(seconds=lifetime)).isoformat()
    accounts.request.side_effect = [
        ("https://cdn.example/path", track),
        ("https://cdn.example/fresh", {"id": "42", "duration": 2}),
    ]
    monkeypatch.setattr(stream, "monotonic", lambda: 10.0)
    await manager.preload(owner, "r1", "42")
    monkeypatch.setattr(stream, "monotonic", lambda: 10.0 + elapsed)
    ticket = await manager.prepare(owner, "r1", None, "42")
    assert accounts.request.await_count == (1 if reuse else 2)
    assert "expires_at" not in ticket.track


@pytest.mark.parametrize("event", ["revoke", "close", "expired", "changed"])
async def test_revocation_or_expired_rights_block_reuse(playback, hass_admin_user, event):
    manager, accounts, downloads = playback
    owner = hass_admin_user.id
    await manager.preload(owner, "r1", "42")
    if event == "revoke":
        manager.revoke(owner)
        await manager.prepare(owner, "r1", None, "42")
        assert accounts.request.await_count == 2
        return
    if event == "close":
        await manager.close()
    elif event == "expired":
        accounts.status.return_value["expired"] = True
    else:
        accounts.status.return_value["revision"] = "r2"
    with pytest.raises(AccountError):
        await manager.prepare(owner, "r1", None, "42")
    assert not downloads


@pytest.mark.parametrize("event", ["revoke", "changed", "prepare", "close"])
async def test_pending_link_is_shared_but_cannot_resurrect_a_revoked_profile(
    playback, hass_admin_user, event
):
    manager, accounts, downloads = playback
    owner = hass_admin_user.id
    started, release = asyncio.Event(), asyncio.Event()

    async def resolve(user, msg):
        started.set()
        await release.wait()
        return "https://cdn.example/path", {"id": "42", "duration": 2}

    accounts.request.side_effect = resolve
    first = asyncio.create_task(manager.preload(owner, "r1", "42"))
    await started.wait()
    duplicate = asyncio.create_task(manager.preload(owner, "r1", "42"))
    await asyncio.sleep(0)
    if event == "revoke":
        manager.revoke(owner)
    elif event == "changed":
        accounts.status.return_value["revision"] = "r2"
    elif event == "close":
        await manager.close()
    else:
        ready = asyncio.create_task(manager.prepare(owner, "r1", None, "42"))
        await asyncio.sleep(0)
    release.set()
    await asyncio.gather(first, duplicate)
    if event == "prepare":
        await ready
        assert downloads == ["https://cdn.example/path"]
        assert accounts.request.await_count == 1
    elif event != "close":
        accounts.status.return_value["revision"] = "r1"
        await manager.prepare(owner, "r1", None, "42")
        assert accounts.request.await_count == 2


async def test_failed_preload_is_not_a_playback_failure(playback, hass_admin_user):
    manager, accounts, downloads = playback
    owner = hass_admin_user.id
    accounts.request.side_effect = [
        AccountError("track_unavailable"),
        ("https://cdn.example/path", {"id": "42", "duration": 2}),
    ]
    await manager.preload(owner, "r1", "42")
    assert not downloads
    await manager.prepare(owner, "r1", None, "42")
    assert downloads == ["https://cdn.example/path"]


@pytest.mark.parametrize("kind", ["episode", "chapter"])
async def test_track_preload_never_substitutes_a_spoken_item(playback, hass_admin_user, kind):
    manager, accounts, downloads = playback
    owner = hass_admin_user.id
    accounts.request.side_effect = [
        ("https://cdn.example/track", {"id": "42", "duration": 2}),
        ("https://cdn.example/spoken", {"id": "42", "duration": 2, "kind": kind}),
    ]
    await manager.preload(owner, "r1", "42")
    await manager.prepare(owner, "r1", None, "42", kind=kind)
    await manager.prepare(owner, "r1", None, "42")
    assert downloads == ["https://cdn.example/spoken", "https://cdn.example/track"]


async def test_overflow_evicts_oldest_link_and_url_expiry_wins(playback, hass_admin_user):
    manager, accounts, downloads = playback
    owner = hass_admin_user.id
    for tid in range(1, 10):
        await manager.preload(owner, "r1", str(tid))
    await manager.prepare(owner, "r1", None, "1")
    assert accounts.request.await_count == 10
    await manager.prepare(owner, "r1", None, "9")
    assert accounts.request.await_count == 10
    accounts.request.side_effect = [
        ("https://cdn.example/track?Expires=1", {"id": "42", "duration": 2}),
        ("https://cdn.example/renewed", {"id": "42", "duration": 2}),
    ]
    await manager.preload(owner, "r1", "42")
    await manager.prepare(owner, "r1", None, "42")
    assert downloads[-1] == "https://cdn.example/renewed"


async def test_mislabeled_mp4_rejected_before_ticket(playback, hass_admin_user, monkeypatch):
    manager, _, _ = playback
    owner = hass_admin_user.id

    async def download(url, path):
        await asyncio.to_thread(
            path.write_bytes, b"ID3" + bytes(7) + b"\x00\x00\x00\x14ftypisom" + bytes(8)
        )

    monkeypatch.setattr(stream, "_download", download)
    await manager.preload(owner, "r1", "42")
    with pytest.raises(AccountError, match="invalid_stream"):
        await manager.prepare(owner, "r1", None, "42")
    assert not manager.tickets


async def test_link_may_expire_while_rights_are_checked(playback, hass_admin_user, monkeypatch):
    manager, accounts, downloads = playback
    owner = hass_admin_user.id
    accounts.request.side_effect = [
        ("https://cdn.example/stale", {"id": "42", "duration": 2}),
        ("https://cdn.example/fresh", {"id": "42", "duration": 2}),
    ]
    monkeypatch.setattr(stream, "monotonic", lambda: 10.0)
    await manager.preload(owner, "r1", "42")

    async def status(_):
        monkeypatch.setattr(stream, "monotonic", lambda: 60.0)
        return {"connected": True, "expired": False, "revision": "r1"}

    accounts.status.side_effect = status
    await manager.prepare(owner, "r1", None, "42")
    assert downloads == ["https://cdn.example/fresh"]
