from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from homeassistant.components import websocket_api
from python_zvuk import DeviceLogin, LoginChallenge

from custom_components.zvuk.music_account import AccountError

from .test_standalone import entry as entry
from .test_standalone import signed as signed

pytestmark = pytest.mark.usefixtures("enable_custom_integrations")


@pytest.fixture
def login(monkeypatch):
    monkeypatch.setattr(
        DeviceLogin,
        "start",
        AsyncMock(return_value=LoginChallenge("https://id.zvuk.com/test", 300)),
    )
    monkeypatch.setattr(DeviceLogin, "poll", AsyncMock(side_effect=[None, "confirmed-token-123"]))
    revoke = AsyncMock()
    monkeypatch.setattr(DeviceLogin, "revoke", revoke)
    return revoke


async def test_login_owner_bound_and_token_not_returned(entry, hass_client, login):
    client = await hass_client()

    async def send(action, **fields):
        response = await client.post(
            "/api/zvuk/account", json={"action": action, "revision": "", **fields}
        )
        assert response.headers["Cache-Control"] == "no-store"
        data = await response.json()
        assert "confirmed-token" not in repr(data)
        return data

    start = await send("start")
    assert start["image"].startswith("data:image/png;base64,")
    session = start["session"]
    with pytest.raises(AccountError):
        await entry.runtime_data.login.request(
            "different", {"action": "poll", "revision": "", "session": session}
        )
    assert (await send("poll", session=session))["pending"]
    assert (await send("poll", session=session))["connected"]
    login.assert_not_awaited()


async def test_replaced_and_failed_session(hass_admin_user, entry, login, monkeypatch):
    rt = entry.runtime_data

    async def send(action, **fields):
        return await rt.login.request(
            hass_admin_user.id, {"action": action, "revision": "", **fields}
        )

    first = await send("start")
    second = await send("start")
    with pytest.raises(AccountError):
        await send("poll", session=first["session"])
    await send("poll", session=second["session"])
    monkeypatch.setattr(rt.accounts, "_save", AsyncMock(side_effect=OSError()))
    with pytest.raises(OSError):
        await send("poll", session=second["session"])
    login.assert_awaited_once_with("confirmed-token-123")


async def test_profile_link(hass, entry, hass_admin_user, login):
    with websocket_api.current_connection.set(SimpleNamespace(user=hass_admin_user)):
        options = hass.config_entries.options
        menu = await options.async_init(entry.entry_id)
        form = await options.async_configure(menu["flow_id"], {"next_step_id": "qr"})
        assert form["description_placeholders"]["url"].startswith("https://id.zvuk.com/")
        pending = await options.async_configure(menu["flow_id"], {})
        assert pending["errors"]["base"] == "login_pending"
        assert (await options.async_configure(menu["flow_id"], {}))["type"] == "create_entry"


async def test_ws_discovery_and_mix(entry, signed, hass_ws_client, monkeypatch):
    rt = entry.runtime_data
    client = await hass_ws_client()

    async def send(endpoint, **fields):
        await client.send_json_auto_id({"type": "zvuk/" + endpoint, **fields})
        return await client.receive_json()

    monkeypatch.setattr(rt.catalogue.discover, "grid", AsyncMock(return_value={"sections": []}))
    assert (await send("discover", section="main"))["result"] == {"sections": []}
    assert not (await send("discover", section="https://invalid"))["success"]
    mock = rt.accounts._factory("token")
    mock.gigamix.return_value = {"tracks": []}
    assert not (await send("mix", action="gigamix", revision="old", prompt="rock", confirm=True))[
        "success"
    ]
    mock.gigamix.assert_not_called()
    assert (
        await send(
            "mix", action="gigamix", revision=signed["revision"], prompt="rock", confirm=True
        )
    )["result"] == {"tracks": []}
    await client.close()


async def test_book_and_recovery_metadata(entry, hass_ws_client, monkeypatch):
    from custom_components.zvuk import websocket_api as api

    queues = entry.runtime_data.queues
    client = await hass_ws_client()

    async def send(endpoint, **fields):
        await client.send_json_auto_id({"type": "zvuk/" + endpoint, **fields})
        return await client.receive_json()

    monkeypatch.setattr(
        queues, "bookmark", AsyncMock(return_value={"chapter_id": "51", "position": 92})
    )
    monkeypatch.setattr(api, "spoken_request", AsyncMock(return_value={"items": []}))
    assert (await send("music", action="book", content_id="50"))["result"]["bookmark"][
        "position"
    ] == 92
    stub = AsyncMock(
        return_value={
            "source": {"kind": "book"},
            "index": 0,
            "position": 92,
            "revision": "a",
            "restorable": True,
            "track_ids": ["51"],
        }
    )
    monkeypatch.setattr(queues, "request", stub)
    assert "track_ids" not in (await send("recovery", player="media_player.tv"))["result"]
    msg = {
        "kind": "chapter",
        "content_id": "51",
        "player": "media_player.tv",
        "source": {"kind": "book", "id": "50", "title": "Test"},
        "resume_chapter": True,
    }
    assert (await send("spoken_play", **msg))["success"]
    assert (
        stub.await_args.args[1]["resume_chapter"]
        and stub.await_args.args[1]["source"] == msg["source"]
    )
    await client.close()


@pytest.mark.parametrize("stage", ["validate", "lock", "writing"])
async def test_cancel_save_is_ordered_with_revoke(
    stage, entry, hass_admin_user, login, monkeypatch
):
    import asyncio

    rt = entry.runtime_data
    owner = hass_admin_user.id

    async def send(action, **fields):
        return await rt.login.request(owner, {"action": action, "revision": "", **fields})

    started = await send("start")
    current = rt.login.pending[owner]
    await send("poll", session=started["session"])
    calls = []

    async def revoke(token):
        calls.append(("revoke", current.channel._closed))

    monkeypatch.setattr(current.channel, "revoke", revoke)
    enter, release = asyncio.Event(), asyncio.Event()
    client = rt.accounts._factory("token")

    async def validate():
        if stage != "writing":
            enter.set()
        if stage == "validate":
            await release.wait()
        return "123"

    client.validate.side_effect = validate

    async def write(*args):
        enter.set()
        await release.wait()

    if stage == "writing":
        monkeypatch.setattr(type(rt.accounts.store), "async_save", write)
    if stage == "lock":
        await rt.accounts._write.acquire()
    task = asyncio.create_task(send("poll", session=started["session"]))
    try:
        async with asyncio.timeout(3):
            await enter.wait()
            if stage == "writing":
                cancel = asyncio.create_task(send("cancel", session=started["session"]))
                await asyncio.sleep(0)
                release.set()
                with pytest.raises(AccountError, match="account_changed"):
                    await cancel
                assert (await rt.accounts.public_status(owner))["connected"]
            else:
                await send("cancel", session=started["session"])
    finally:
        release.set()
        if stage == "lock":
            rt.accounts._write.release()
        result = (await asyncio.gather(task, return_exceptions=True))[0]
    if stage == "writing":
        assert result["connected"] and not calls
    else:
        assert isinstance(result, AccountError)
        assert not (await rt.accounts.status(owner))["connected"]
        assert calls == [("revoke", False)]
    assert current.channel._closed
