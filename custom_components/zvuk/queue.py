"""One private playback queue per confirmed external HA output."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import UTC, datetime
from time import monotonic
from uuid import uuid4

from homeassistant.components.media_player import MediaPlayerEntityFeature
from homeassistant.core import Context, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.event import async_call_later, async_track_state_change_event

from .access import Target, target
from .music_account import AccountError
from .stream import Ticket

_STATION_RESET_SECONDS = 10
"""Allow a brief delay between the final pause and Station metadata cleanup."""


@dataclass(slots=True)
class Queue:
    """Track list and the exact profile and stream that own the current session."""

    tracks: list[str]
    index: int
    ticket: Ticket
    personal: bool
    transcode: bool
    revision: str = field(default_factory=lambda: uuid4().hex)
    unsubscribe: Callable[[], None] = field(init=False, repr=False)
    started: float | None = None
    position: float = 0.0
    station_end: float | None = None
    completion: Completion | None = None
    sleep_until: float | None = None
    cancel_sleep: Callable[[], None] | None = None

    def snapshot(self):
        """Project explicit public fields, keeping the player capability private."""
        return {
            "track_ids": self.tracks.copy(),
            "index": self.index,
            "revision": self.revision,
            "personal": self.personal,
        }


def _station_reset(state):
    """The Station clears its media fields a few seconds after the final pause."""
    attrs = state.attributes
    return (
        state.state == "paused"
        and not attrs.get("media_content_id")
        and attrs.get("media_duration") in (None, 0)
        and attrs.get("media_position") == 0
    )


@dataclass(slots=True, eq=False)
class Completion:
    """One observed end. Any intervening playback invalidates this exact event."""

    queue: Queue
    state: str

    def matches(self, state):
        """Check the latest player report, including changes while preparing audio."""
        if state is None or state.state != self.state:
            return False
        if self.state == "paused":
            return _station_reset(state)
        content = state.attributes.get("media_content_id")
        return not content or content == self.queue.ticket.url


def _metadata(track):
    title = track.get("title") or "Zvuk"
    artist = ", ".join(track.get("artists", []))
    data = {"metadataType": 3, "title": title, "artist": artist, "subtitle": artist}
    if cover := track.get("cover_url"):
        data["images"] = [{"url": cover}]
        data["imageUrl"] = cover
    if duration := track.get("duration"):
        data["duration"] = duration
    return data


class Queues:
    """Serialize explicit commands and ignore repeated or stale completion events."""

    def __init__(self, hass, streams):
        self.hass = hass
        self.streams = streams
        self.streams.on_discard = self._discarded
        self.active: dict[str, Queue] = {}
        self._locks = [asyncio.Lock() for _ in range(32)]

    def _discarded(self, ticket):
        if ticket.destination:
            player = ticket.destination.entity_id
            q = self.active.get(player)
            if q and q.ticket is ticket:
                self._remove(player, revoke=False)

    def _remove(self, player, *, revoke=True):
        if q := self.active.pop(player, None):
            q.unsubscribe()
            if q.cancel_sleep:
                q.cancel_sleep()
            if revoke:
                self.streams.discard(q.ticket.key)

    def detach(self, owner):
        """Cancel continuation when a profile is revoked or replaced."""
        for player, q in list(self.active.items()):
            if owner == q.ticket.owner:
                self._remove(player)

    def close(self):
        """Unsubscribe all state listeners."""
        for player in list(self.active):
            self._remove(player)

    async def request(self, context, msg, *, completed=None, grant=None):
        """Handle a user command, or advance once from the exact prior session."""
        player = msg["player"]
        if msg["action"] == "transfer":
            return await self._transfer(context, msg)
        async with self._locks[hash(player) % len(self._locks)]:
            destination = await target(self.hass, context, player)
            if destination.native or not context.user_id:
                raise AccountError("invalid_player")
            user = context.user_id
            q = self.active.get(player)
            if completed is not None and not self._still_finished(player, completed):
                return None
            mine = q and q.ticket.owner == user and q.ticket.destination == destination
            action = msg["action"]
            if action == "status":
                return (
                    q.snapshot()
                    if mine
                    else {
                        "track_ids": [],
                        "index": -1,
                        "revision": "",
                        "personal": False,
                    }
                )
            if action in ("start", "personal"):
                state = await self.streams.accounts.status(user)
                if not state["connected"]:
                    raise AccountError("not_connected")
                revision = state["revision"]
                if grant and grant != (destination, revision):
                    raise AccountError("account_changed")
                personal = action == "personal"
                ids = (
                    await self._flow(user, revision) if personal else list(msg.get("track_ids", []))
                )
                index = msg.get("index", 0)
                transcode = msg.get("transcode", False)
            else:
                if not mine or msg.get("revision") != q.revision:
                    raise AccountError("queue_changed")
                if action == "clear":
                    self._remove(player, revoke=False)
                    return {"track_ids": [], "index": -1, "revision": "", "personal": False}
                if q.ticket.track.get("kind") in ("chapter", "episode"):
                    raise AccountError("invalid_args")
                if action in ("enqueue", "move", "remove"):
                    return self._edit(q, msg)
                revision, personal, transcode = q.ticket.revision, q.personal, q.transcode
                ids = q.tracks.copy()
                index = q.index + (1 if action == "next" else -1)
                if action == "select":
                    index = msg.get("index", -1)
                if index == len(ids) and personal and action == "next":
                    more = await self._flow(user, revision)
                    ids = [i for i in more if i != ids[-1]]
                    index = 0
            if not 0 <= index < len(ids) <= 2000:
                raise AccountError("invalid_args")
            if completed is not None and not self._still_finished(player, completed):
                return None
            ticket = await self.streams.prepare(
                user,
                revision,
                destination,
                ids[index],
                transcode=transcode,
                kind=msg.get("spoken_kind", "track"),
            )
            try:
                if not await self._send(context, destination, ticket, completed=completed):
                    self.streams.discard(ticket.key)
                    return None
                if ticket.key not in self.streams.tickets:
                    raise AccountError("account_changed")
            except BaseException:
                self.streams.discard(ticket.key)
                raise
            next_queue = Queue(ids, index, ticket, personal, transcode)
            if mine and action not in ("start", "personal"):
                next_queue.sleep_until = q.sleep_until
                next_queue.cancel_sleep, q.cancel_sleep = q.cancel_sleep, None
            return self._attach(player, next_queue)

    def _attach(self, player, queue):
        self._remove(player)
        self.active[player] = queue

        @callback
        def changed(event):
            self._observe(player, queue, event.data["new_state"])

        queue.unsubscribe = async_track_state_change_event(self.hass, player, changed)
        state = self.hass.states.get(player)
        if state and state.attributes.get("media_content_id") == queue.ticket.url:
            self._observe(player, queue, state)
        return queue.snapshot()

    async def current(self, context, player):
        """Return a rateable track only for the caller's verified active stream."""
        destination = await target(self.hass, context, player)
        if destination.native or not context.user_id:
            return {}
        account = await self.streams.accounts.status(context.user_id)
        state = self.hass.states.get(player)
        if (
            not account["connected"]
            or account["expired"]
            or not state
            or state.state not in ("playing", "paused")
        ):
            return {}
        # Media browser resolves a ticket before (or without) playing anything.
        # Only the URL actually reported by its designated player identifies it.
        for ticket in self.streams.tickets.values():
            if (
                ticket.owner == context.user_id
                and ticket.destination == destination
                and ticket.revision == account["revision"]
                and state.attributes.get("media_content_id") == ticket.url
            ):
                if (kind := ticket.track.get("kind")) in ("chapter", "episode"):
                    return {"kind": kind, "content_id": ticket.track["id"]}
                return {"track_id": str(ticket.track["id"]), "revision": ticket.revision}
        return {}

    async def sleep(self, context, player, minutes=None):
        """Keep a timer through automatic advances, but never pause unrelated media."""
        async with self._locks[hash(player) % len(self._locks)]:
            if not await self.current(context, player):
                return {"active": False, "until": None}
            q = self.active.get(player)
            if (
                not q
                or self.hass.states.get(player).attributes.get("media_content_id") != q.ticket.url
            ):
                return {"active": False, "until": None}
            features = self.hass.states.get(player).attributes.get("supported_features", 0)
            if not features & MediaPlayerEntityFeature.PAUSE:
                return {"active": False, "until": None}
            if minutes is None:
                return {"active": True, "until": q.sleep_until}
            if q.cancel_sleep:
                q.cancel_sleep()
            q.sleep_until = q.cancel_sleep = None
            if minutes:

                async def pause(_now):
                    async with self._locks[hash(player) % len(self._locks)]:
                        active = self.active.get(player)
                        if not active or active.cancel_sleep is not cancel:
                            return
                        active.cancel_sleep = active.sleep_until = None
                        try:
                            if await self.current(context, player) and self._playing(
                                player, active.ticket
                            ):
                                await self.hass.services.async_call(
                                    "media_player",
                                    "media_pause",
                                    {"entity_id": player},
                                    blocking=True,
                                    context=context,
                                )
                        except HomeAssistantError:
                            # The player or permission can disappear while the timer runs.
                            return

                q.sleep_until = datetime.now(UTC).timestamp() + minutes * 60
                cancel = q.cancel_sleep = async_call_later(self.hass, minutes * 60, pause)
            return {"active": True, "until": q.sleep_until}

    def _playing(self, player, ticket):
        state = self.hass.states.get(player)
        return bool(
            state
            and state.state == "playing"
            and state.attributes.get("media_content_id") == ticket.url
            and ticket.key in self.streams.tickets
        )

    async def _wait_state(self, player, condition):
        event = asyncio.Event()

        @callback
        def changed(_):
            if condition():
                event.set()

        unsubscribe = async_track_state_change_event(self.hass, player, changed)
        try:
            if not condition():
                async with asyncio.timeout(8):
                    await event.wait()
            if not condition():
                raise TimeoutError
        finally:
            unsubscribe()

    async def _transfer(self, context, msg):
        source, player = msg["player"], msg.get("destination")
        if not player or source == player or not context.user_id:
            raise AccountError("invalid_player")
        # Always acquire locks in the same order, including for opposite transfers.
        async with AsyncExitStack() as stack:
            for index in sorted({hash(key) % len(self._locks) for key in (player, source)}):
                await stack.enter_async_context(self._locks[index])
            origin = await target(self.hass, context, source)
            destination = await target(self.hass, context, player)
            q = self.active.get(source)
            if (
                not q
                or q.ticket.owner != context.user_id
                or q.ticket.destination != origin
                or q.revision != msg.get("revision")
                or not self._playing(source, q.ticket)
            ):
                raise AccountError("queue_changed")
            if (
                origin.native
                or destination.native
                or player in self.active
                or origin.device_id
                and origin.device_id == destination.device_id
                or not self.hass.states.get(source).attributes.get("supported_features", 0)
                & MediaPlayerEntityFeature.STOP
                or not self.hass.services.has_service("media_player", "media_stop")
            ):
                raise AccountError("invalid_player")

            ticket = await self.streams.prepare(
                context.user_id,
                q.ticket.revision,
                destination,
                q.tracks[q.index],
                transcode=q.transcode,
                kind=q.ticket.track.get("kind", "track"),
            )
            if self.active.get(source) is not q or not self._playing(source, q.ticket):
                self.streams.discard(ticket.key)
                raise AccountError("queue_changed")
            try:
                await self._send(context, destination, ticket)
                await self._wait_state(player, lambda: self._playing(player, ticket))
                await self._check_transfer(context, origin, q, destination, ticket)
                old = self.hass.states.get(source)
                new = self.hass.states.get(player)
                position = old.attributes.get("media_position")
                if (
                    isinstance(position, (int, float))
                    and position > 0
                    and new.attributes.get("supported_features", 0) & MediaPlayerEntityFeature.SEEK
                    and self.hass.services.has_service("media_player", "media_seek")
                ):
                    measured = old.attributes.get("media_position_updated_at")
                    if isinstance(measured, datetime) and measured.tzinfo:
                        position += max(0, (datetime.now(UTC) - measured).total_seconds())
                    await self.hass.services.async_call(
                        "media_player",
                        "media_seek",
                        {
                            "entity_id": player,
                            "seek_position": position,
                        },
                        blocking=True,
                        context=context,
                    )
                    await self._check_transfer(context, origin, q, destination, ticket)
            except Exception:
                # The destination may already be playing: leave its ticket valid.
                raise AccountError("transfer_unconfirmed") from None
            try:
                await self.hass.services.async_call(
                    "media_player",
                    "media_stop",
                    {
                        "entity_id": source,
                    },
                    blocking=True,
                    context=context,
                )
                await self._wait_state(
                    source,
                    lambda: bool(
                        (current := self.hass.states.get(source))
                        and current.state in ("idle", "off", "standby")
                    ),
                )
                if not self._playing(player, ticket):
                    raise AccountError("transfer_uncertain")
            except Exception:
                # Never retry a stop when the player may have switched sessions.
                if self.active.get(source) is q:
                    self._remove(source, revoke=False)
                raise AccountError("transfer_uncertain") from None
            self._remove(source)
            return self._attach(
                player, Queue(q.tracks.copy(), q.index, ticket, q.personal, q.transcode)
            )

    async def _check_transfer(self, context, origin, q, destination, ticket):
        source, player = origin.entity_id, destination.entity_id
        if (
            await target(self.hass, context, player) != destination
            or await target(self.hass, context, source) != origin
            or self.active.get(source) is not q
            or not self._playing(source, q.ticket)
            or not self._playing(player, ticket)
        ):
            raise AccountError("queue_changed")

    async def _flow(self, owner, revision):
        result = await self.streams.accounts.request(
            owner, {"action": "flow", "revision": revision}
        )
        return [str(track["id"]) for track in result["tracks"]]

    async def _send(self, context, destination: Target, ticket, *, completed=None) -> bool:
        player = destination.entity_id
        if await target(self.hass, context, player) != destination:
            raise AccountError("invalid_player")
        if ticket.key not in self.streams.tickets:
            raise AccountError("account_changed")
        if completed is not None and not self._still_finished(player, completed):
            return False
        await self.hass.services.async_call(
            "media_player",
            "play_media",
            {
                "entity_id": player,
                "media_content_id": ticket.url,
                "media_content_type": "stream.mp3"
                if destination.platform == "yandex_station"
                else "music",
                "extra": {"metadata": _metadata(ticket.track)},
            },
            blocking=True,
            context=context,
        )
        return True

    @staticmethod
    def _edit(q, msg):
        ids = q.tracks
        if msg["action"] == "enqueue":
            items = msg.get("track_ids", [])
            if not items or len(ids) + len(items) > 2000:
                raise AccountError("invalid_args")
            ids.extend(items)
        else:
            index, dest = msg.get("index", -1), msg.get("to_index", -1)
            if not q.index < index < len(ids):
                raise AccountError("invalid_args")
            if msg["action"] == "move":
                if not q.index < dest < len(ids):
                    raise AccountError("invalid_args")
                ids.insert(dest, ids.pop(index))
            else:
                ids.pop(index)
        q.revision = uuid4().hex
        return q.snapshot()

    def _still_finished(self, player, completed):
        q = self.active.get(player)
        return (
            q is completed.queue
            and q.completion is completed
            and completed.matches(self.hass.states.get(player))
        )

    def _finish(self, player, q, state):
        if q.index + 1 < len(q.tracks) or q.personal:
            q.completion = Completion(q, state.state)
            self.hass.async_create_task(self._advance(player, q.completion))

    def _observe(self, player, q, state):
        if self.active.get(player) is not q:
            return
        if state is None or state.state in ("off", "unavailable", "unknown"):
            self._remove(player)
            return
        if q.completion is not None:
            if q.completion.matches(state):
                return
            q.completion = None
        content = state.attributes.get("media_content_id")
        if content and content != q.ticket.url:
            self._remove(player)
            return
        if q.ticket.destination.platform == "yandex_station":
            if self._station_pause(player, q, state):
                return
        if state.state == "playing":
            if content != q.ticket.url:
                q.started = None
                return
            measured = state.attributes.get("media_position")
            if isinstance(measured, (int, float)):
                q.position = measured
                updated = state.attributes.get("media_position_updated_at")
                if isinstance(updated, datetime) and updated.tzinfo:
                    q.position += max(0, (datetime.now(UTC) - updated).total_seconds())
                q.started = monotonic()
            elif q.started is None:
                q.started = monotonic()
        elif state.state in ("paused", "buffering") and q.started is not None:
            q.position += monotonic() - q.started
            q.started = None
        elif state.state == "idle" and q.started is not None:
            elapsed = q.position + monotonic() - q.started
            q.started = None
            # An early stop must not restart the player's queue.
            duration = q.ticket.track["duration"]
            if elapsed < duration - min(4, duration * 0.1):
                self._remove(player)
            else:
                self._finish(player, q, state)

    def _station_pause(self, player, q, state):
        """Require confirmed playback, a final pause, then the metadata reset."""
        end = q.station_end
        q.station_end = None
        if state.state != "paused":
            return False
        if end is not None and _station_reset(state):
            if monotonic() - end <= _STATION_RESET_SECONDS:
                self._finish(player, q, state)
            return True
        attrs = state.attributes
        duration = attrs.get("media_duration")
        position = attrs.get("media_position")
        if (
            (q.started is not None or end is not None)
            and attrs.get("media_content_id") == q.ticket.url
            and type(duration) in (float, int)
            and duration > 0
            and type(position) in (float, int)
            # Station reports fractional progress but duration in whole seconds
            # (e.g. 153.92/154). A mid-song empty pause must never advance.
            and abs(position - duration) <= 0.5
            and abs(duration - q.ticket.track["duration"]) <= 1
        ):
            # A repeated last frame must not extend the confirmation window.
            q.station_end = end if end is not None else monotonic()
        return False

    async def _advance(self, player, completed):
        queue = completed.queue
        try:
            await self.request(
                Context(user_id=queue.ticket.owner),
                {"player": player, "action": "next", "revision": queue.revision},
                completed=completed,
            )
        except Exception:
            # No retries or alternate targets when ownership or playback is uncertain.
            if self._still_finished(player, completed):
                self._remove(player)
