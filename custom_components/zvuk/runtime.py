"""One catalogue, private account manager and playback runtime per loaded entry."""

from __future__ import annotations

from homeassistant.core import HomeAssistant
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.util.ssl import get_default_context

from .const import DOMAIN
from .debug import Catalogue, Journal
from .music_account import AccountError, MusicAccounts
from .queue import Queues
from .signin import SignIn
from .stream import Streams


class Runtime:
    """Manage network resources, playback grants and listeners together."""

    def __init__(self, hass: HomeAssistant, *, device_id: str) -> None:
        self.hass = hass
        self.journal = Journal()
        self.catalogue = Catalogue(language=hass.config.language, ssl_context=get_default_context())
        self.accounts = MusicAccounts(hass, device_id=device_id, on_change=self._invalidate)
        self.login = SignIn(hass, self.accounts, device_id)
        self.streams = Streams(hass, self.accounts)
        self.queues = Queues(hass, self.streams)
        self.closed = False

    def _invalidate(self, owner):
        self.queues.detach(owner)
        self.streams.revoke(owner)
        async_dispatcher_send(self.hass, "zvuk_account_changed", owner)

    async def close(self, _event=None):
        """Stop all background work on unload and shutdown."""
        if self.closed:
            return
        self.closed = True
        self.journal.close()
        self.hass.data.pop("zvuk.journal", None)
        self.hass.data.pop("zvuk.trace_native", None)
        self.hass.data.pop("zvuk_account_api", None)
        await self.login.close()
        await self.queues.async_close()
        await self.streams.close()
        await self.accounts.close()
        await self.catalogue.aclose()
        self.hass.data.pop(f"{DOMAIN}.music", None)


def runtime(hass: HomeAssistant) -> Runtime:
    """WS and HTTP remain registered while an entry may be disabled."""
    entries = hass.config_entries.async_loaded_entries(DOMAIN)
    if not entries or entries[0].runtime_data.closed:
        raise AccountError("not_loaded")
    return entries[0].runtime_data
