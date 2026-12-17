"""Confirm a Zvuk handoff before interrupting the previous player."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from datetime import UTC, datetime
from math import isfinite

from homeassistant.components.media_player import MediaPlayerEntityFeature as Feature
from homeassistant.helpers import entity_registry as er

from .access import target
from .music_account import AccountError


def _position(state, *, paused=False):
    """Use the measurement clock only while the player is running."""
    if not state or state.state != ("paused" if paused else "playing"):
        return None
    attrs = state.attributes
    seconds = attrs.get("media_position")
    if type(seconds) not in (int, float) or not isfinite(seconds) or seconds < 0:
        return None
    updated = attrs.get("media_position_updated_at")
    if isinstance(updated, str):
        with suppress(ValueError):
            updated = datetime.fromisoformat(updated)
    if not paused and isinstance(updated, datetime) and updated.tzinfo:
        seconds += max(0, (datetime.now(UTC) - updated).total_seconds())
    duration = attrs.get("media_duration")
    if isinstance(duration, (int, float)) and duration > 0 and seconds >= duration:
        return None
    return seconds


def _independent(state):
    attrs = state.attributes
    return not attrs.get("stereo_pair_active") or bool(attrs.get("pair_id"))


def _native(state, track, *, paused=False):
    return bool(
        state
        and state.state == ("paused" if paused else "playing")
        and _independent(state)
        and state.attributes.get("provider") == "zvuk"
        and state.attributes.get("media_source", "MUSIC") == "MUSIC"
        and str(state.attributes.get("media_content_id")) == track
    )


class Transfer:
    """One attempt while both output locks are held. No retry on an uncertain stop."""

    def __init__(self, queues, context, origin, destination, msg):
        self.queues = queues
        self.hass = queues.hass
        self.context = context
        self.origin = origin
        self.destination = destination
        self.source = origin.entity_id
        self.player = destination.entity_id
        self.queue = queues.active.get(self.source)
        self.ticket = None
        self.original = None
        self.track = msg.get("track_id")
        if self.queue:
            if self.queue.revision != msg.get("revision"):
                raise AccountError("queue_changed")
            self.original = self.queue.ticket
            self.track = self.queue.tracks[self.queue.index]
        elif not origin.native:
            # Browser media can have an owned, resolved ticket without a queue.
            self.original = next(
                (
                    t
                    for t in queues.streams.tickets.values()
                    if t.destination == origin
                    and t.owner == context.user_id
                    and str(t.track["id"]) == self.track
                    and queues._playing(self.source, t)
                ),
                None,
            )
        if not origin.native and (
            not self.original
            or self.original.owner != context.user_id
            or self.original.destination != origin
        ):
            raise AccountError("queue_changed")
        if not self.track or not str(self.track).isdigit():
            raise AccountError("queue_changed")

    def _active(self, output):
        if output.native:
            return _native(self.hass.states.get(output.entity_id), self.track)
        ticket = self.original if output == self.origin else self.ticket
        return bool(ticket and self.queues._playing(output.entity_id, ticket))

    def _stop_service(self, output):
        state = self.hass.states.get(output.entity_id)
        flags = state.attributes.get("supported_features", 0) if state else 0
        for bit, service in ((Feature.STOP, "media_stop"), (Feature.PAUSE, "media_pause")):
            if flags & bit and self.hass.services.has_service("media_player", service):
                return service
        return None

    def _mirrored(self, output):
        if output.platform != "music_assistant":
            return False
        registry = er.async_get(self.hass)
        entry = registry.async_get(output.entity_id)
        return bool(
            entry
            and entry.unique_id.startswith("media_player.")
            and registry.async_get(entry.unique_id)
        )

    async def _check(self, *, ready=False):
        if (
            await target(self.hass, self.context, self.player) != self.destination
            or await target(self.hass, self.context, self.source) != self.origin
            or self.queues.active.get(self.source) is not self.queue
            or not self._active(self.origin)
        ):
            raise AccountError("queue_changed")
        if (
            not self._stop_service(self.origin)
            or _position(self.hass.states.get(self.source)) is None
        ):
            raise AccountError("transfer_unsupported")
        if ready:
            if not self._active(self.destination):
                raise AccountError("transfer_unconfirmed")
            return
        dest = self.hass.states.get(self.player)
        busy = self.queues.active.get(self.player)
        if (
            self.origin.device_id
            and self.origin.device_id == self.destination.device_id
            or self._mirrored(self.destination)
            or self._mirrored(self.origin)
            or not _independent(dest)
            or dest.attributes.get("stereo_playback_blocked")
            or busy
            and (
                busy.ticket.owner != self.context.user_id
                or busy.ticket.destination != self.destination
            )
            or dest.state not in ("idle", "paused", "off", "standby")
        ):
            raise AccountError("transfer_busy")
        if (
            not self.hass.services.has_service("media_player", "media_seek")
            or not dest.attributes.get("supported_features", 0) & Feature.SEEK
            and self.destination.platform not in ("cast", "yandex_station")
        ):
            raise AccountError("transfer_unsupported")

    def _aligned(self):
        if not self._active(self.origin) or not self._active(self.destination):
            return False
        old = _position(self.hass.states.get(self.source))
        new = _position(self.hass.states.get(self.player))
        return old is not None and new is not None and abs(old - new) <= 2

    async def _stop(self, output):
        service = self._stop_service(output)
        if not service or not self._active(output):
            raise AccountError("transfer_uncertain")
        await self.hass.services.async_call(
            "media_player",
            service,
            {"entity_id": output.entity_id},
            blocking=True,
            context=self.context,
        )

    async def _start(self):
        if self.destination.native:
            await self.hass.services.async_call(
                "sboom_ha",
                "play_music",
                {"device_id": self.destination.device_id, "kind": "track", "id": self.track},
                blocking=True,
                context=self.context,
            )
        else:
            await self.queues._send(self.context, self.destination, self.ticket)
        # A Station may first announce the stream and only then enable seek.
        await self.queues._wait_state(
            self.player,
            lambda: (
                self._active(self.destination)
                and self.hass.states.get(self.player).attributes.get("supported_features", 0)
                & Feature.SEEK
            ),
        )
        await self._check(ready=True)
        # Sample after preparing the stream and starting the receiver.
        await self._seek(_position(self.hass.states.get(self.source)))
        await self.queues._wait_state(self.player, self._aligned)
        await self._check(ready=True)
        if not self._aligned():
            raise AccountError("transfer_unconfirmed")

    async def _seek(self, position):
        await self.hass.services.async_call(
            "media_player",
            "media_seek",
            {"entity_id": self.player, "seek_position": position},
            blocking=True,
            context=self.context,
        )

    async def _reconcile_pause(self, before):
        # On reconnect SBoom can replay a stale position. Its pause event
        # reports the real playhead. Only correct our own unchanged playback.
        paused = self.hass.states.get(self.source)
        if not self.origin.native or not _native(paused, self.track, paused=True):
            return
        final = _position(paused, paused=True)
        if final is None or final == before.attributes.get("media_position"):
            return
        if (
            await target(self.hass, self.context, self.source) != self.origin
            or await target(self.hass, self.context, self.player) != self.destination
            or self.hass.states.get(self.source) is not paused
            or not self._active(self.destination)
        ):
            return
        current = _position(self.hass.states.get(self.player))
        expected = _position(before)
        if (
            current is None
            or expected is None
            or abs(current - expected) > 2
            or abs(current - final) <= 2
        ):
            return
        await self._seek(final)

        def confirmed():
            position = _position(self.hass.states.get(self.player))
            return (
                self._active(self.destination)
                and position is not None
                and abs(position - final) <= 2
            )

        await self.queues._wait_state(self.player, confirmed)

    async def _rollback(self):
        # Never stop unrelated playback or send a command to a replaced entity.
        with suppress(Exception):
            if await target(
                self.hass, self.context, self.player
            ) == self.destination and self._active(self.destination):
                await self._stop(self.destination)
        if self.ticket and not self._active(self.destination):
            self.queues.streams.discard(self.ticket.key)

    async def run(self):
        """Return the new external ticket, or None for a native receiver."""
        await self._check()
        kind = self.original.track.get("kind", "track") if self.original else "track"
        if not self.origin.native or not self.destination.native:
            account = await self.queues.streams.accounts.status(self.context.user_id)
            if not account["connected"] or account["expired"]:
                raise AccountError("not_connected")
            if self.original and self.original.revision != account["revision"]:
                raise AccountError("account_changed")
            if not self.destination.native:
                self.ticket = await self.queues.streams.prepare(
                    self.context.user_id,
                    account["revision"],
                    self.destination,
                    self.track,
                    transcode=self.queue.transcode if self.queue else False,
                    kind=kind,
                )
            elif kind != "track":
                raise AccountError("transfer_unsupported")
        try:
            await self._check()
        except BaseException:
            if self.ticket:
                self.queues.streams.discard(self.ticket.key)
            raise
        try:
            await self._start()
        except (Exception, asyncio.CancelledError) as err:
            await self._rollback()
            if isinstance(err, asyncio.CancelledError):
                raise
            raise AccountError("transfer_unconfirmed") from None
        try:
            before = self.hass.states.get(self.source)
            await self._stop(self.origin)
            await self.queues._wait_state(
                self.source,
                lambda: bool(
                    (current := self.hass.states.get(self.source))
                    and current.state in ("idle", "paused", "off", "standby")
                ),
            )
            if not self._active(self.destination):
                raise AccountError("transfer_uncertain")
            await self._reconcile_pause(before)
        except Exception:
            if self.queue and self.queues.active.get(self.source) is self.queue:
                self.queues._remove(self.source, revoke=False)
            raise AccountError("transfer_uncertain") from None
        self.queues._remove(self.source)
        return self.ticket
