"""One speculative download, owned by one list and never by the browser."""

from __future__ import annotations

import asyncio

from .music_account import AccountError


class Prefetch:
    """Hold only the next known item. Playback always goes through Queues._send."""

    def __init__(self, hass, streams, queue):
        self.streams = streams
        self.track_id = queue.tracks[queue.index + 1]
        self.ticket = None
        self.task = hass.async_create_task(self._load(queue.ticket, queue.transcode))

    async def _load(self, source, transcode):
        try:
            self.ticket = await self.streams.prepare(
                source.owner,
                source.revision,
                source.destination,
                self.track_id,
                transcode=transcode,
            )
        except AccountError:
            # One attempt per item. The normal foreground request decides whether
            # to retry this track or skip an explicitly unavailable recording.
            return

    def close(self):
        if not self.task.done():
            self.task.cancel()
        if self.ticket:
            self.streams.discard(self.ticket.key)
            self.ticket = None

    async def take(self, queue, track_id):
        """Revalidate ownership, expiry and delivery preferences before handing off."""
        if self.track_id != track_id:
            return None
        if not self.task.done():
            try:
                await asyncio.shield(self.task)
            except asyncio.CancelledError:
                if self.task.cancelled() and not asyncio.current_task().cancelling():
                    raise AccountError("queue_changed") from None
                raise
        ticket = self.ticket
        if not ticket or ticket.key not in self.streams.tickets:
            return None
        try:
            await self.streams.file(ticket.key)
            if ticket.destination.platform == "yandex_station":
                mode = await self.streams.accounts.station_delivery(
                    ticket.owner, ticket.destination
                )
                if (mode == "direct") != ("&filename=" in ticket.url):
                    self.close()
                    return None
        except AccountError as error:
            if str(error) == "expired":
                return None
            raise
        if queue.prefetch is not self or self.ticket is not ticket:
            raise AccountError("queue_changed")
        self.ticket = None
        queue.prefetch = None
        return ticket
