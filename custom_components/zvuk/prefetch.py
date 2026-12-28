"""One speculative download, owned by one list and never by the browser."""

from __future__ import annotations

import asyncio

from .music_account import AccountError


class Prefetch:
    """Hold only the next known item. Playback always goes through Queues._send."""

    def __init__(self, hass, streams, queue, *, early=False):
        self.hass = hass
        self.streams = streams
        self.track_id = queue.tracks[queue.index + 1]
        self.entry_id = queue.entry_ids[queue.index + 1]
        self.ticket = None
        self.task = None
        self.closed = False
        self.warm = None
        if early:
            source = queue.ticket
            self.warm = hass.async_create_task(
                streams.preload(source.owner, source.revision, self.track_id)
            )
        else:
            self.prepare(queue)

    def prepare(self, queue):
        """Only download and validate the full file once the transition is close."""
        if not self.closed and self.task is None:
            self.task = self.hass.async_create_task(self._load(queue.ticket, queue.transcode))

    async def _load(self, source, transcode):
        try:
            if self.warm:
                await self.warm
                if self.closed:
                    return
            ticket = await self.streams.prepare(
                source.owner,
                source.revision,
                source.destination,
                self.track_id,
                transcode=transcode,
            )
            if self.closed:
                self.streams.discard(ticket.key)
            else:
                self.ticket = ticket
        except AccountError:
            # One attempt per item. The normal foreground request decides whether
            # to retry this track or skip an explicitly unavailable recording.
            return

    def close(self):
        """Revoke stale results even if a transport finishes after cancellation."""
        self.closed = True
        for task in (self.warm, self.task):
            if task and not task.done():
                task.cancel()
        if self.ticket:
            self.streams.discard(self.ticket.key)
            self.ticket = None

    async def take(self, queue, track_id):
        """Revalidate ownership, expiry and delivery preferences before handing off."""
        if (
            self.closed
            or self.track_id != track_id
            or self.entry_id != queue.entry_ids[queue.index + 1]
        ):
            return None
        self.prepare(queue)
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
