"""One disposable browser confirmation per HA user. Tokens stay on the server."""

from __future__ import annotations

import asyncio
import base64
import io
from contextlib import suppress
from dataclasses import dataclass, field
from uuid import uuid4

import qrcode
from homeassistant.util.ssl import get_default_context
from zvuk_client import DeviceLogin

from .music_account import AccountError


def _png(url):
    buf = io.BytesIO()
    qrcode.make(url, box_size=5, border=4).save(buf, format="PNG")
    return "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode("ascii")


@dataclass(slots=True)
class Pending:
    session: str
    revision: str
    channel: DeviceLogin
    timer: asyncio.TimerHandle | None = None
    polling: bool = False
    committing: bool = False
    settled: asyncio.Event = field(default_factory=asyncio.Event)


class SignIn:
    def __init__(self, hass, accounts, device_id):
        self.hass = hass
        self.accounts = accounts
        self.device_id = device_id
        self.pending = {}
        self.closed = False

    async def close(self):
        self.closed = True
        for owner, pending in list(self.pending.items()):
            await self._end(owner, pending)

    async def _end(self, owner, pending, *, completed=False):
        if pending.committing and not completed:
            # The browser refreshes the profile after a lost cancellation race.
            # Do not let this response overtake the atomic account write.
            await pending.settled.wait()
            return False
        if self.pending.get(owner) is pending:
            self.pending.pop(owner)
            if pending.timer:
                pending.timer.cancel()
            pending.channel.cancel()
        # The in-flight poll still needs a working channel to revoke a late token.
        if not pending.polling:
            await pending.channel.aclose()
        return True

    def _expire(self, owner, pending):
        self.hass.async_create_task(self._end(owner, pending))

    async def request(self, owner, msg):
        if self.closed or not isinstance(msg.get("revision"), str):
            raise AccountError("invalid_request")
        action = msg.get("action")
        revision = msg["revision"]
        if action == "start" and set(msg) == {"action", "revision"}:
            if (await self.accounts.status(owner))["revision"] != revision:
                raise AccountError("account_changed")
            if self.closed:
                raise AccountError("login_expired")
            old = self.pending.get(owner)
            if old and old.committing:
                await old.settled.wait()
                raise AccountError("account_changed")
            channel = DeviceLogin(
                device_id=self.device_id,
                language=self.hass.config.language,
                ssl_context=get_default_context(),
            )
            pending = Pending(uuid4().hex, revision, channel)
            if old:
                await self._end(owner, old)
            if self.closed or owner in self.pending:
                await channel.aclose()
                raise AccountError("login_expired")
            self.pending[owner] = pending
            try:
                challenge = await channel.start()
                pending.timer = asyncio.get_running_loop().call_later(
                    challenge.expires_in, self._expire, owner, pending
                )
                image = await self.hass.async_add_executor_job(_png, challenge.url)
                if self.pending.get(owner) is not pending:
                    raise AccountError("login_expired")
                return {
                    "session": pending.session,
                    "url": challenge.url,
                    "interval": challenge.interval,
                    "expires_in": challenge.expires_in,
                    "image": image,
                }
            except BaseException:
                await self._end(owner, pending)
                raise
        if action not in ("poll", "cancel") or set(msg) != {"action", "session", "revision"}:
            raise AccountError("invalid_request")
        current = self.pending.get(owner)
        if current is None or current.revision != revision or msg["session"] != current.session:
            raise AccountError("login_expired")
        if action == "cancel":
            if not await self._end(owner, current):
                raise AccountError("account_changed")
            return {"pending": False}
        if current.polling:
            return {"pending": True}

        def begin_save():
            # Invoked under both the account lock and the storage lock.
            if self.closed or self.pending.get(owner) is not current:
                raise AccountError("login_expired")
            current.committing = True

        current.polling = True
        keep = False
        try:
            token = await current.channel.poll()
            if token is None:
                keep = self.pending.get(owner) is current
                if not keep:
                    raise AccountError("login_expired")
                return {"pending": True}
            try:
                return await self.accounts.connect(owner, token, revision, begin_save=begin_save)
            except BaseException:
                with suppress(Exception):
                    await current.channel.revoke(token)
                raise
        finally:
            current.polling = False
            if not keep:
                current.settled.set()
                await self._end(owner, current, completed=True)
