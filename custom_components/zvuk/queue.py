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
from homeassistant.const import EVENT_CALL_SERVICE
from homeassistant.core import Context, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import target as target_helpers
from homeassistant.helpers.event import async_call_later, async_track_state_change_event

from .access import Target, target
from .music_account import AccountError
from .prefetch import Prefetch
from .stream import Ticket
from .transfer import Transfer, _position

# A Station can hold the final frame for 47s. Do not wait for metadata cleanup.
_STATION_HOLD_SECONDS = 1.5
_STATION_GAP_SECONDS = 3.5
_STATION_RESET_SECONDS = 20  # Reject stale callbacks if the event loop was suspended.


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
    station_gap: float | None = None
    cancel_end: Callable[[], None] | None = None
    interrupted: bool = False
    stop_count: int = 0
    resume_sample: float | None = None
    sending: str | None = field(default=None, repr=False)
    predecessor: str | None = field(default=None, repr=False)
    sent_at: float = 0
    prefetch: Prefetch | None = field(default=None, repr=False)
    completion: Completion | None = None
    sleep_until: float | None = None
    cancel_sleep: Callable[[], None] | None = None

    def cancel_prefetch(self):
        if self.prefetch:
            self.prefetch.close()
            self.prefetch = None

    def cancel_station_end(self):
        """Invalidate the pending final frame even if its callback is already queued."""
        if self.cancel_end:
            self.cancel_end()
            self.cancel_end = None
        self.station_end = None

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


_STOP_COMMANDS = {"media_pause", "media_play_pause", "media_stop", "turn_off"}


def _targets_player(hass, event, player, services):
    """Match Home Assistant service targets, including device, area and group calls."""
    data = event.data
    if data.get("domain") != "media_player" or data.get("service") not in services:
        return False
    selection = target_helpers.TargetSelection(data.get("service_data", {}))
    if "all" in selection.entity_ids:
        return True
    targets = target_helpers.async_extract_referenced_entity_ids(hass, selection)
    return player in targets.referenced or player in targets.indirectly_referenced


def _near_end(position, duration, window):
    """Allow the Station's whole final second, e.g. 281.501 of 281 seconds."""
    return duration - window < position < duration + 1 and (
        position <= duration + 0.5 or int(position) == int(duration)
    )


def _station_final(q, state):
    """Match the owned stream's last fractional second, not a generic pause."""
    attrs = state.attributes
    duration = attrs.get("media_duration")
    position = attrs.get("media_position")
    return (
        state.state == "paused"
        and attrs.get("media_content_id") == q.ticket.url
        and type(duration) in (float, int)
        and duration > 0
        and type(position) in (float, int)
        # Observed 386.713 -> 386.469 -> paused 386.469 of 387.
        and _near_end(position, duration, 1)
        and abs(duration - q.ticket.track["duration"]) <= 1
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
            return _station_reset(state) or _station_final(self.queue, state)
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
            q.cancel_prefetch()
            q.cancel_station_end()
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

    def _watch_start(self, player, scope):
        """Cancel an in-flight start if the listener chooses another source or stops."""
        current = self.hass.states.get(player)
        initial = current.attributes.get("media_content_id") if current else None
        changed = False

        @callback
        def command(event):
            nonlocal changed
            if _targets_player(self.hass, event, player, _STOP_COMMANDS | {"play_media"}):
                changed = True

        def valid():
            state = self.hass.states.get(player)
            return bool(
                state
                and not changed
                and state.attributes.get("media_content_id") in (initial, None, "")
            )

        scope.callback(self.hass.bus.async_listen(EVENT_CALL_SERVICE, command))
        return valid

    async def request(self, context, msg, *, completed=None, grant=None):
        """Handle a user command, or advance once from the exact prior session."""
        player = msg["player"]
        if msg["action"] == "transfer":
            return await self._transfer(context, msg)
        async with AsyncExitStack() as scope:
            # Even a command queued behind an in-flight download must yield
            # to a later stop. Subscribe before waiting for the player lock.
            start_valid = None
            if completed is None and msg["action"] in (
                "start",
                "personal",
                "next",
                "previous",
                "select",
                "resume",
            ):
                start_valid = self._watch_start(player, scope)
            await scope.enter_async_context(self._locks[hash(player) % len(self._locks)])
            destination = await target(self.hass, context, player)
            if destination.native or not context.user_id:
                raise AccountError("invalid_player")
            if start_valid is not None and not start_valid():
                raise AccountError("queue_changed")
            user = context.user_id
            q = self.active.get(player)
            if completed is not None and not self._still_finished(player, completed):
                return None
            mine = q and q.ticket.owner == user and q.ticket.destination == destination
            action = msg["action"]
            if action == "resume":
                return await self._resume_station(context, destination, msg)
            manual = None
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
                if completed is None:
                    manual = (q, q.stop_count)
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
            # Only automatic continuation may skip up to three tracks with
            # no stream. Manual selection, network and auth errors must stop.
            last = min(index + 3, len(ids) - 1) if completed else index
            while True:
                try:
                    ticket = None
                    if action == "next" and q.prefetch:
                        ticket = await q.prefetch.take(q, ids[index])
                    if ticket is not None:
                        break
                    ticket = await self.streams.prepare(
                        user,
                        revision,
                        destination,
                        ids[index],
                        transcode=transcode,
                        kind=msg.get("spoken_kind", "track"),
                    )
                    break
                except AccountError as error:
                    if str(error) != "track_unavailable" or index >= last:
                        raise
                    if not self._still_finished(player, completed):
                        return None
                    index += 1
            if q:
                q.sending = ticket.url
            try:
                if not await self._send(
                    context,
                    destination,
                    ticket,
                    completed=completed,
                    manual=manual,
                    start_valid=start_valid,
                ):
                    self.streams.discard(ticket.key)
                    return None
                if ticket.key not in self.streams.tickets:
                    raise AccountError("account_changed")
            except BaseException:
                self.streams.discard(ticket.key)
                raise
            finally:
                if q:
                    q.sending = None
            next_queue = Queue(ids, index, ticket, personal, transcode)
            if q and destination.platform == "yandex_station":
                next_queue.predecessor = q.ticket.url
                next_queue.sent_at = monotonic()
            if mine and action not in ("start", "personal"):
                next_queue.sleep_until = q.sleep_until
                next_queue.cancel_sleep, q.cancel_sleep = q.cancel_sleep, None
            return self._attach(player, next_queue)

    def _attach(self, player, queue):
        self._remove(player)
        self.active[player] = queue

        @callback
        def changed(event):
            self._observe(player, queue, event.data["new_state"], event.data.get("old_state"))

        queue.unsubscribe = async_track_state_change_event(self.hass, player, changed)
        if queue.ticket.destination.platform == "yandex_station":
            stop_state = queue.unsubscribe

            @callback
            def command(event):
                if not _targets_player(self.hass, event, player, _STOP_COMMANDS):
                    return
                queue.stop_count += 1
                queue.interrupted = True
                queue.resume_sample = None
                queue.completion = None
                queue.cancel_station_end()
                queue.cancel_prefetch()

            stop_commands = self.hass.bus.async_listen(EVENT_CALL_SERVICE, command)

            def unsubscribe():
                stop_commands()
                stop_state()

            queue.unsubscribe = unsubscribe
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
                result = {"track_id": str(ticket.track["id"]), "revision": ticket.revision}
                result["can_next"] = False
                queue = self.active.get(player)
                if queue and queue.ticket is ticket:
                    result["index"] = queue.index
                    result["can_next"] = queue.personal or queue.index + 1 < len(queue.tracks)
                return result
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
                        active.interrupted = True
                        active.resume_sample = active.completion = None
                        active.cancel_station_end()
                        active.cancel_prefetch()
                        state = self.hass.states.get(player)
                        if (
                            state
                            and state.state == "paused"
                            and state.attributes.get("media_content_id") == active.ticket.url
                        ):
                            return
                        try:
                            # The next play_media may have returned without its
                            # first state. Never pause the preceding or foreign URL.
                            await self._wait_state(
                                player,
                                lambda: (
                                    self.active.get(player) is not active
                                    or self._playing(player, active.ticket)
                                ),
                            )
                            if (
                                self.active.get(player) is active
                                and await self.current(context, player)
                                and self._playing(player, active.ticket)
                            ):
                                await self.hass.services.async_call(
                                    "media_player",
                                    "media_pause",
                                    {"entity_id": player},
                                    blocking=True,
                                    context=context,
                                )
                        except (HomeAssistantError, TimeoutError):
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

    async def _resume_station(self, context, destination, msg):
        """A Station replays local URLs from zero on media_play. Reconcile only our stream."""
        player = destination.entity_id
        if destination.platform != "yandex_station":
            raise AccountError("invalid_player")
        queue = self.active.get(player)
        if queue:
            if msg.get("revision") != queue.revision:
                raise AccountError("queue_changed")
            ticket = queue.ticket
        else:
            url = self.hass.states.get(player).attributes.get("media_content_id")
            ticket = next(
                (
                    t
                    for t in self.streams.tickets.values()
                    if t.url == url and str(t.track["id"]) == msg.get("track_id")
                ),
                None,
            )
        if not ticket or ticket.owner != context.user_id or ticket.destination != destination:
            raise AccountError("queue_changed")
        stops = queue.stop_count if queue else 0

        interrupted = False
        commands = _STOP_COMMANDS | {"media_seek", "media_play", "play_media"}

        @callback
        def command(event):
            nonlocal interrupted
            if event.context.id != context.id and _targets_player(
                self.hass, event, player, commands
            ):
                interrupted = True

        def cancelled():
            current = self.hass.states.get(player)
            return (
                interrupted
                or not current
                or current.state in ("idle", "off", "unavailable", "unknown")
                or current.attributes.get("media_content_id") not in (None, "", ticket.url)
                or self.streams.tickets.get(ticket.key) is not ticket
                or self.active.get(player) is not queue
                or (queue is not None and queue.stop_count != stops)
            )

        await self.streams.file(ticket.key)
        state = self.hass.states.get(player)
        if cancelled() or state.attributes.get("media_content_id") != ticket.url:
            raise AccountError("queue_changed")
        position = _position(state, paused=True)
        if (
            position is None
            or not state.attributes.get("supported_features", 0) & MediaPlayerEntityFeature.SEEK
        ):
            raise AccountError("resume_unconfirmed")

        def measured():
            if not self._playing(player, ticket):
                return None
            state = self.hass.states.get(player)
            if not state.attributes.get("supported_features", 0) & MediaPlayerEntityFeature.SEEK:
                return None
            return _position(state)

        def aligned():
            now = measured()
            return now is not None and abs(now - position) <= 2

        async def check_position():
            await self._wait_state(player, lambda: cancelled() or measured() is not None)
            await self.streams.file(ticket.key)
            if cancelled() or (now := measured()) is None:
                raise AccountError("queue_changed")
            return now

        unsubscribe = self.hass.bus.async_listen(EVENT_CALL_SERVICE, command)
        try:
            await self.hass.services.async_call(
                "media_player", "media_play", {"entity_id": player}, blocking=True, context=context
            )
            # A stale frame can echo the paused position just before restarting at
            # zero. Accept a stable acknowledgement and allow one corrective retry.
            attempts = 0
            while True:
                now = await check_position()
                if aligned():
                    # Station normally updates every second. Allow for the
                    # next report and time elapsed while audio was playing.
                    stamp = monotonic()
                    await asyncio.sleep(1.5)
                    now = await check_position()
                    if -2 <= now - position <= 2 + monotonic() - stamp:
                        return {"success": True}
                if now > 4 or attempts >= 2:
                    raise AccountError("resume_unconfirmed")
                attempts += 1
                await self.hass.services.async_call(
                    "media_player",
                    "media_seek",
                    {"entity_id": player, "seek_position": position},
                    blocking=True,
                    context=context,
                )
                await self._wait_state(player, lambda: cancelled() or aligned())
        except TimeoutError:
            raise AccountError("resume_unconfirmed") from None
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
            transfer = Transfer(self, context, origin, destination, msg)
            # A native source has no HA queue. Accept its confirmed remaining
            # order only if it starts at the track we are about to transfer.
            remaining = list(msg.get("track_ids", [transfer.track]))
            if "track_ids" in msg and (
                not origin.native
                or destination.native
                or not remaining
                or len(remaining) > 2000
                or remaining[0] != transfer.track
            ):
                raise AccountError("queue_changed")
            ticket = await transfer.run()
            if ticket is None:
                return {"success": True}
            q = transfer.queue
            moved = (
                Queue(q.tracks.copy(), q.index, ticket, q.personal, q.transcode)
                if q
                else Queue(remaining, 0, ticket, False, False)
            )
            return self._attach(player, moved)

    async def _flow(self, owner, revision):
        result = await self.streams.accounts.request(
            owner, {"action": "flow", "revision": revision}
        )
        return [str(track["id"]) for track in result["tracks"]]

    async def _send(
        self, context, destination: Target, ticket, *, completed=None, manual=None, start_valid=None
    ) -> bool:
        player = destination.entity_id
        if await target(self.hass, context, player) != destination:
            raise AccountError("invalid_player")
        if ticket.key not in self.streams.tickets:
            raise AccountError("account_changed")
        if completed is not None and not self._still_finished(player, completed):
            return False
        if start_valid is not None and not start_valid():
            raise AccountError("queue_changed")
        if manual is not None:
            # A pause that preceded the skip is fine. One issued during download
            # or a player that has switched to a different source wins.
            previous, stop_count = manual
            current = self.hass.states.get(player)
            content = current.attributes.get("media_content_id") if current else None
            if (
                self.active.get(player) is not previous
                or previous.stop_count != stop_count
                or (content and content != previous.ticket.url)
            ):
                raise AccountError("queue_changed")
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
        q.cancel_prefetch()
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

    def _observe(self, player, q, state, previous=None):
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
        if content == q.ticket.url:
            q.predecessor = None
        elif content:
            # HA can publish the new URL before play_media returns, or the
            # Station can echo the old URL before acknowledging the new stream.
            if content == q.sending or (content == q.predecessor and monotonic() - q.sent_at <= 3):
                return
            self._remove(player)
            return
        if q.ticket.destination.platform == "yandex_station":
            if self._station_pause(player, q, state, previous):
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
                remaining = q.ticket.track["duration"] - q.position
                if remaining > 30:
                    q.cancel_prefetch()
                elif (
                    not q.interrupted
                    and not q.prefetch
                    and 2 <= remaining <= 25
                    and q.index + 1 < len(q.tracks)
                    and q.ticket.track.get("kind", "track") == "track"
                    and self.streams.can_prefetch()
                ):
                    q.prefetch = Prefetch(self.hass, self.streams, q)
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
            if q.interrupted or elapsed < duration - min(4, duration * 0.1):
                self._remove(player)
            else:
                self._finish(player, q, state)

    def _wait_empty_end(self, player, q, previous):
        """Confirm a sustained reset directly after a fresh sample of our stream."""
        if (
            not previous
            or previous.state != "playing"
            or q.index + 1 >= len(q.tracks)
            and not q.personal
        ):
            return
        attrs = previous.attributes
        duration = attrs.get("media_duration")
        position = attrs.get("media_position")
        elapsed = q.station_gap - q.started
        if not (
            attrs.get("media_content_id") == q.ticket.url
            and type(duration) in (float, int)
            and type(position) in (float, int)
            and duration > 2
            and abs(duration - q.ticket.track["duration"]) <= 1
            and 0 <= elapsed <= 2.5
            and _near_end(position, duration, 2)
            and position + elapsed >= duration - 0.6
        ):
            return

        @callback
        def confirm(_now):
            if self.active.get(player) is not q or q.cancel_end is not cancel:
                return
            q.cancel_end = None
            current = self.hass.states.get(player)
            if (
                current
                and not q.interrupted
                and q.station_gap is not None
                and monotonic() - q.station_gap <= _STATION_RESET_SECONDS
                and _station_reset(current)
            ):
                self._finish(player, q, current)

        # Real blank reports during playback lasted up to 2.08 seconds.
        cancel = q.cancel_end = async_call_later(self.hass, _STATION_GAP_SECONDS, confirm)

    def _station_pause(self, player, q, state, previous):
        """Advance on reset or a stable final pause, whichever comes first."""
        if q.interrupted:
            # One stale playing report after a stop must not re-arm continuation.
            sample = state.attributes.get("media_position")
            if (
                state.state == "playing"
                and state.attributes.get("media_content_id") == q.ticket.url
                and type(sample) in (float, int)
            ):
                if q.resume_sample is not None and sample > q.resume_sample + 0.1:
                    q.interrupted = False
                q.resume_sample = sample
            else:
                q.resume_sample = None
        # The Station can also send the blank frame *before* the final
        # pause. Only bridge a short gap after a verified near-end report.
        gap = q.station_gap
        if gap is not None and _station_reset(state) and not q.interrupted:
            return False  # Duplicate empty frames must not extend the wait.
        if gap is not None:
            q.cancel_station_end()
        q.station_gap = None
        end = q.station_end
        if q.interrupted or not _station_final(q, state):
            q.cancel_station_end()
            if end is not None and _station_reset(state):
                if not q.interrupted and monotonic() - end <= _STATION_RESET_SECONDS:
                    self._finish(player, q, state)
                return True
            if not q.interrupted and _station_reset(state):
                if q.started is not None and abs(q.position - q.ticket.track["duration"]) <= 2:
                    q.station_gap = monotonic()
                    self._wait_empty_end(player, q, previous)
            return False
        recent_gap = gap is not None and monotonic() - gap <= _STATION_GAP_SECONDS
        if end is not None or (q.started is None and not recent_gap):
            return False
        if q.index + 1 >= len(q.tracks) and not q.personal:
            return False

        @callback
        def confirm(_now):
            if self.active.get(player) is not q or q.cancel_end is not cancel:
                return
            q.cancel_end = q.station_end = None
            current = self.hass.states.get(player)
            if (
                current
                and not q.interrupted
                and monotonic() - started <= _STATION_RESET_SECONDS
                and _station_final(q, current)
            ):
                self._finish(player, q, current)

        started = q.station_end = monotonic()
        # A reported whole-second match permits faster confirmation. Never
        # skip on an extrapolated playing position alone.
        attrs = state.attributes
        exact = int(attrs["media_position"]) == int(attrs["media_duration"])
        delay = 0.4 if exact else _STATION_HOLD_SECONDS
        cancel = q.cancel_end = async_call_later(self.hass, delay, confirm)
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
