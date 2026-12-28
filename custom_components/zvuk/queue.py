"""One private playback queue per confirmed external HA output."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from copy import deepcopy
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from math import isfinite
from time import monotonic
from uuid import uuid4

from homeassistant.components.media_player import MediaPlayerEntityFeature
from homeassistant.const import EVENT_CALL_SERVICE
from homeassistant.core import Context, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import target as target_helpers
from homeassistant.helpers.event import (
    async_call_later,
    async_track_state_change_event,
    async_track_time_interval,
)

from . import _playback_queue as playback
from .access import Target, target
from .debug import trace
from .music_account import AccountError
from .prefetch import Prefetch
from .queue_store import OPTIONS, SOURCE, Bookmarks, QueueStore
from .queue_wave import Wave
from .stream import Ticket
from .transfer import Transfer, _position

# A Station can hold the final frame for 47s. Do not wait for metadata cleanup.
_STATION_HOLD_SECONDS = playback.HOLD_SECONDS
_STATION_GAP_SECONDS = playback.GAP_SECONDS
# Reject stale callbacks if the event loop was suspended.
_STATION_RESET_SECONDS = playback.RESET_SECONDS


@dataclass(slots=True)
class Queue:
    """Track list and the exact profile and stream that own the current session."""

    tracks: list[str]
    index: int
    ticket: Ticket
    personal: bool
    transcode: bool
    source: dict
    entry_ids: list[str] = field(default_factory=list)
    wave: Wave | None = None
    refill: asyncio.Task | None = field(default=None, repr=False)
    revision: str = field(default_factory=lambda: uuid4().hex)
    unsubscribe: Callable[[], None] = field(init=False, repr=False)
    started: float | None = None
    position: float = 0.0
    seeking: bool = False
    heard_seconds: float = 0.0
    listening_since: float | None = None
    confirmed: bool = False
    station_end: float | None = None
    station_gap: float | None = None
    cancel_end: Callable[[], None] | None = None
    interrupted: bool = False
    transferring: bool = False
    stop_count: int = 0
    resume_sample: float | None = None
    sending: str | None = field(default=None, repr=False)
    predecessor: str | None = field(default=None, repr=False)
    sent_at: float = 0
    prefetch: Prefetch | None = field(default=None, repr=False)
    completion: Completion | None = None
    sleep_until: float | None = None
    cancel_sleep: Callable[[], None] | None = None

    run: int = 0
    fetch_sequence: int = 0

    def model(self):
        """Project the current session without its ticket, timers or account."""
        duration = self.ticket.track.get("duration") or 0
        position = playback.elapsed_position(self.position, self.started, monotonic(), duration)
        return playback.State(
            tuple(self.tracks),
            tuple(self.entry_ids),
            self.index,
            self.revision,
            position=position,
            personal=self.personal,
            run=self.run,
            sequence=self.fetch_sequence,
        )

    def __post_init__(self):
        self.entry_ids.extend(uuid4().hex for _ in range(len(self.tracks) - len(self.entry_ids)))
        self.trim_history()

    def trim_history(self):
        """Only roll played wave history at a command boundary, keeping 200 recent rows."""
        if offset := playback.history_offset(len(self.tracks), self.index, self.wave is not None):
            self.tracks = self.tracks[offset:]
            self.entry_ids = self.entry_ids[offset:]
            self.wave.manual.intersection_update(self.entry_ids)
            self.wave.reported.intersection_update(self.entry_ids)
            self.index -= offset

    def cancel_prefetch(self):
        if self.prefetch:
            self.prefetch.close()
            self.prefetch = None

    def cancel_refill(self):
        """Invalidate a previous wave page even if cancellation arrives late."""
        if self.refill and not self.refill.done() and self.refill is not asyncio.current_task():
            self.refill.cancel()
        self.refill = None

    def listened(self):
        """Return elapsed listening time without seek offsets or service latency."""
        if self.listening_since is None:
            return self.heard_seconds
        return self.heard_seconds + max(0.0, monotonic() - self.listening_since)

    def listen(self, playing):
        """Count wall time only between confirmed playback and pause/stop events."""
        self.heard_seconds = self.listened()
        self.listening_since = monotonic() if playing else None
        self.confirmed |= playing

    def freeze(self):
        """Stop extrapolating at a command even if the player acknowledgement is late."""
        self.listen(False)
        if self.started is not None:
            self.position += max(0, monotonic() - self.started)
            self.started = None

    def cancel_station_end(self):
        """Invalidate the pending final frame even if its callback is already queued."""
        if self.cancel_end:
            self.cancel_end()
            self.cancel_end = None
        self.station_end = None

    def snapshot(self):
        """Keep HA metadata separate from durable queue identifiers."""
        return {
            **playback.snapshot(self.model()),
            "source": self.source.copy(),
            "options": deepcopy(self.wave.options) if self.wave else {},
            "restorable": False,
        }


def _empty_snapshot():
    """Preserve the original empty response shared by status and clear."""
    return {"track_ids": [], "index": -1, "revision": "", "personal": False}


def _playback_report(q, state) -> playback.PlaybackReport:
    """Compare the player URL locally. The queue only needs source ownership."""
    attrs = state.attributes
    content = attrs.get("media_content_id")
    if content in (None, ""):
        source = "empty"
    elif content == q.ticket.url:
        source = "current"
    else:
        source = "other"
    return playback.PlaybackReport(
        state.state, source, attrs.get("media_position"), attrs.get("media_duration")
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


@dataclass(slots=True, eq=False)
class Completion:
    """One observed end. Any intervening playback invalidates this exact event."""

    queue: Queue
    state: str
    plan: playback.Plan

    def matches(self, state):
        """Check the latest player report, including changes while preparing audio."""
        return state is not None and _playback_report(self.queue, state).matches_end(
            self.state, self.queue.ticket.track["duration"]
        )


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
        self._storage = QueueStore(hass)
        self._books = Bookmarks(hass)
        self._cancel_save = None
        self._closed = False

    async def async_load(self):
        """Load dormant queues without reissuing tickets or sending player commands."""
        await self._storage.async_load()
        await self._books.async_load()

        @callback
        def checkpoint(_now):
            playing = [q for q in self.active.values() if q.started is not None]
            if playing:
                for queue in playing:
                    self._prefetch(queue)
                    self._books.update(queue)
                self._save()

        self._cancel_save = async_track_time_interval(self.hass, checkpoint, timedelta(seconds=15))

    def _save(self):
        if not self._closed:
            self._storage.store.async_delay_save(lambda: self._storage.dump(self.active), 1)

    async def async_close(self):
        """Checkpoint even a recently paused track before revoking any tickets."""
        data = self._storage.dump(self.active)
        self.close()
        await self._storage.store.async_save(data)
        await self._books.async_close()

    async def bookmark(self, owner, book_id):
        """Return the connected profile's chapter and seconds, never a playback URL."""
        state = await self.streams.accounts.status(owner)
        if not state["connected"] or state.get("expired"):
            return {}
        return self._books.get(owner, state["revision"], str(book_id))

    def _discarded(self, ticket):
        if ticket.destination:
            player = ticket.destination.entity_id
            q = self.active.get(player)
            if q and q.ticket is ticket:
                self._storage.park(player, q)
                self._remove(player, revoke=False)

    def _remove(self, player, *, revoke=True):
        if q := self.active.pop(player, None):
            self._books.update(q)
            q.unsubscribe()
            q.cancel_prefetch()
            q.cancel_refill()
            q.cancel_station_end()
            if q.cancel_sleep:
                q.cancel_sleep()
            if revoke:
                self.streams.discard(q.ticket.key)
            self._save()

    def detach(self, owner):
        """Cancel continuation when a profile is revoked or replaced."""
        for key in list(self._storage.saved):
            if key[0] == owner:
                del self._storage.saved[key]
                self._save()
        for player, q in list(self.active.items()):
            if owner == q.ticket.owner:
                self._remove(player)
        self._books.detach(owner)

    def close(self):
        """Unsubscribe all state listeners."""
        self._closed = True
        if self._cancel_save:
            self._cancel_save()
            self._cancel_save = None
        for player in list(self.active):
            self._remove(player)

    def _watch_start(self, player, scope, context):
        """Cancel an in-flight start if the listener chooses another source or stops."""
        current = self.hass.states.get(player)
        initial = current.attributes.get("media_content_id") if current else None
        changed = False

        @callback
        def command(event):
            nonlocal changed
            if event.context.id == context.id and event.data.get("service") in (
                "play_media",
                "media_seek",
            ):
                return
            if _targets_player(
                self.hass, event, player, _STOP_COMMANDS | {"play_media", "media_seek"}
            ):
                changed = True

        def valid(*, issued=False):
            state = self.hass.states.get(player)
            return bool(
                state
                and not changed
                and (issued or state.attributes.get("media_content_id") in (initial, None, ""))
            )

        scope.callback(self.hass.bus.async_listen(EVENT_CALL_SERVICE, command))
        return valid

    async def request(self, context, msg, *, completed=None, grant=None, verify=None):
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
                "restore",
            ):
                start_valid = self._watch_start(player, scope, context)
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
            if action in ("status", "clear", "restore"):
                if not mine:
                    return await self._saved_request(context, destination, msg, start_valid)
                if action == "status":
                    return {**q.snapshot(), "media_kind": q.ticket.track.get("kind", "track")}
                if action == "restore" or msg.get("revision") != q.revision:
                    raise AccountError("queue_changed")
                self._remove(player, revoke=False)
                return _empty_snapshot()
            if action == "resume":
                return await self._resume_station(context, destination, msg)
            manual = None
            listened = None
            if action in ("start", "personal"):
                state = await self.streams.accounts.status(user)
                if not state["connected"]:
                    raise AccountError("not_connected")
                revision = state["revision"]
                if grant and grant != (destination, revision):
                    raise AccountError("account_changed")
                if mine:
                    # The account serializes requests. Release the old wave's
                    # network slot before asking for the replacement source.
                    q.cancel_refill()
                    q.cancel_prefetch()
                personal = action == "personal"
                source = SOURCE(msg.get("source", {"kind": "personal" if personal else "queue"}))
                keys = []
                wave = Wave(OPTIONS(msg.get("options", {}))) if personal else None
                ids = (
                    await wave.fetch(self.streams.accounts, user, revision, [])
                    if wave
                    else list(msg.get("track_ids", []))
                )
                index = msg.get("index", 0)
                transcode = msg.get("transcode", False)
            else:
                # _still_finished already checked the pending plan under this lock.
                if not mine or (completed is None and msg.get("revision") != q.revision):
                    raise AccountError("queue_changed")
                if q.ticket.track.get("kind") in ("chapter", "episode"):
                    raise AccountError("invalid_args")
                if action in ("enqueue", "move", "remove", "configure"):
                    result = self._edit(q, msg)
                    self._save()
                    if (
                        action == "configure"
                        and self._playing(player, q.ticket)
                        and not q.interrupted
                    ):
                        self._refill(player, q)
                    return result
                if completed is None:
                    manual = (q, q.stop_count)
                revision, personal, transcode = q.ticket.revision, q.personal, q.transcode
                wave = q.wave
                if wave and action == "next" and q.confirmed:
                    listened = q.listened()
                if action == "next" and personal and q.index + 1 == len(q.tracks):
                    await self._wait_refill(player, q)
                ids = q.tracks.copy()
                keys = q.entry_ids.copy()
                source = q.source
                if completed and completed.plan.state.phase == "preparing":
                    index = completed.plan.state.index
                else:
                    index = q.index + (1 if action == "next" else -1)
                if action == "select":
                    index = msg.get("index", -1)
            if not 0 <= index < len(ids) <= 2000:
                raise AccountError("invalid_args")
            chapter = None
            if msg.get("resume_chapter"):
                chapter = self._books.get(user, revision, source.get("id"))

                def chapter_ready():
                    state = self.hass.states.get(player)
                    return (
                        start_valid()
                        and not self._closed
                        and self.active.get(player) is q
                        and (not q or mine)
                        and (
                            state.state in ("idle", "paused", "off", "standby")
                            or mine
                            and self._playing(player, q.ticket)
                        )
                        and self._books.get(user, revision, source["id"]) == chapter
                    )

                if (
                    action != "start"
                    or msg.get("spoken_kind") != "chapter"
                    or source["kind"] != "book"
                    or chapter.get("chapter_id") != ids[index]
                    or not chapter_ready()
                ):
                    raise AccountError("queue_changed")
                if (
                    not self.hass.states.get(player).attributes.get("supported_features", 0)
                    & MediaPlayerEntityFeature.SEEK
                ):
                    raise AccountError("resume_unconfirmed")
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
                if chapter and (
                    ticket.track.get("kind") != "chapter"
                    or str(ticket.track["id"]) != chapter["chapter_id"]
                    or chapter["position"] >= (ticket.track.get("duration") or 0) - 10
                ):
                    raise AccountError("queue_changed")
                if verify is not None:
                    await verify()
                if not await self._send(
                    context,
                    destination,
                    ticket,
                    completed=completed,
                    manual=manual,
                    start_valid=chapter_ready if chapter else start_valid,
                ):
                    self.streams.discard(ticket.key)
                    return None
                if ticket.key not in self.streams.tickets:
                    raise AccountError("account_changed")
                if chapter:
                    await self._seek_restored(
                        context, player, ticket, chapter["position"], start_valid
                    )
            except BaseException:
                self.streams.discard(ticket.key)
                raise
            finally:
                if q:
                    q.sending = None
            if wave and q and wave is q.wave:
                # A warm-up may have finished while preparing the known next item.
                ids, keys = q.tracks.copy(), q.entry_ids.copy()
                if listened is not None:
                    wave.heard(
                        q.entry_ids[q.index],
                        q.tracks[q.index],
                        q.ticket.track["duration"],
                        listened,
                        skipped=completed is None,
                    )
            next_queue = Queue(ids, index, ticket, personal, transcode, source, keys, wave)
            if q:
                next_queue.run = q.run + 1
            if q and destination.platform == "yandex_station":
                next_queue.predecessor = q.ticket.url
                next_queue.sent_at = monotonic()
            if mine and action not in ("start", "personal"):
                next_queue.sleep_until = q.sleep_until
                next_queue.cancel_sleep, q.cancel_sleep = q.cancel_sleep, None
            return self._attach(player, next_queue)

    async def _saved_request(self, context, destination, msg, start_valid):
        """A dormant queue is visible only to its original account and registry entry."""
        key = context.user_id, destination.entity_id
        saved = self._storage.saved.get(key)
        if saved and saved["destination"] == asdict(destination):
            account = await self.streams.accounts.status(context.user_id)
            matches = (
                account["connected"]
                and account["revision"] == saved["account_revision"]
                and self._storage.saved.get(key) is saved
            )
        else:
            matches = False
        if msg["action"] == "status":
            if matches:
                return {**deepcopy(saved["snapshot"]), "media_kind": saved["kind"]}
            return _empty_snapshot()
        if not matches or saved["snapshot"]["revision"] != msg.get("revision"):
            raise AccountError("queue_changed")
        if msg["action"] == "clear":
            del self._storage.saved[key]
            self._save()
            return _empty_snapshot()
        return await self._restore(context, destination, saved, start_valid)

    async def _restore(self, context, destination, saved, start_valid):
        """Only an explicit restore may play a saved row or seek its fresh ticket."""
        player = destination.entity_id
        snapshot = saved["snapshot"]
        saved_state = playback.restore(snapshot)
        tracks, index = list(saved_state.tracks), saved_state.index

        def idle():
            return (
                not self._closed
                and player not in self.active
                and self._storage.saved.get((context.user_id, player)) is saved
                and start_valid()
                and self.hass.states.get(player).state in ("idle", "paused", "off", "standby")
            )

        if not idle():
            raise AccountError("queue_changed")
        launch = playback.step(saved_state, playback.Event("restore", saved_state.run), monotonic())
        ticket = await self.streams.prepare(
            context.user_id,
            saved["account_revision"],
            destination,
            tracks[index],
            transcode=saved["transcode"],
            kind=saved["kind"],
        )
        try:
            ready = playback.step(
                launch.state, playback.Event("ready", launch.state.run), monotonic()
            )
            if not ready.actions or ready.actions[0].kind != "play":
                raise AccountError("queue_changed")
            await self._send(context, destination, ticket, start_valid=idle)
            if not start_valid(issued=True):
                raise AccountError("queue_changed")
            if self.streams.tickets.get(ticket.key) is not ticket:
                raise AccountError("account_changed")
            queue = Queue(
                tracks,
                index,
                ticket,
                snapshot["personal"],
                saved["transcode"],
                snapshot["source"],
                list(saved_state.keys),
                Wave(
                    options=snapshot["options"],
                    manual=set(saved["manual"]),
                    canonical=saved["canonical"],
                    reported=set(saved["reported"]),
                )
                if snapshot["personal"]
                else None,
            )
            queue.run = ready.state.run
            state = self.hass.states.get(player)
            can_seek = bool(
                state
                and saved_state.position < (ticket.track.get("duration") or 0)
                and state.attributes.get("supported_features", 0) & MediaPlayerEntityFeature.SEEK
            )
            started = playback.step(
                ready.state, playback.Event("started", queue.run, can_seek=can_seek), monotonic()
            )
            for effect in started.actions:
                if effect.kind == "seek":
                    await self._seek_restored(context, player, ticket, effect.position, start_valid)
        except BaseException:
            self.streams.discard(ticket.key)
            raise
        return self._attach(player, queue)

    async def _seek_restored(self, context, player, ticket, position, start_valid):
        """Never seek until this output reports the newly issued URL."""

        def confirmed():
            state = self.hass.states.get(player)
            if (
                not start_valid(issued=True)
                or state is None
                or state.state in ("off", "unavailable")
            ):
                return True
            return state.state == "playing" and state.attributes.get("media_content_id")

        def cancelled():
            return not start_valid(issued=True) or not self._playing(player, ticket)

        def aligned():
            measured = _position(self.hass.states.get(player))
            return measured is not None and abs(measured - position) <= 2

        try:
            await self._wait_state(player, confirmed)
            await self.streams.file(ticket.key)
            if cancelled():
                raise AccountError("queue_changed")
            await self.hass.services.async_call(
                "media_player",
                "media_seek",
                {"entity_id": player, "seek_position": position},
                blocking=True,
                context=context,
            )
            await self._wait_state(player, lambda: cancelled() or aligned())
            if cancelled():
                raise AccountError("queue_changed")
        except TimeoutError:
            raise AccountError("resume_unconfirmed") from None

    def _attach(self, player, queue):
        previous = self.active.get(player)
        if previous and previous.ticket.owner != queue.ticket.owner:
            self._storage.park(player, previous)
        self._remove(player)
        self._storage.saved.pop((queue.ticket.owner, player), None)
        self.active[player] = queue
        self._save()

        @callback
        def changed(event):
            self._observe(player, queue, event.data["new_state"], event.data.get("old_state"))

        @callback
        def command(event):
            if not _targets_player(self.hass, event, player, _STOP_COMMANDS | {"media_seek"}):
                return
            queue.seeking = event.data["service"] == "media_seek"
            queue.freeze()
            self._save()
            if not queue.seeking:
                queue.stop_count += 1
                queue.interrupted = True
            queue.resume_sample = None
            queue.completion = None
            queue.cancel_station_end()
            queue.cancel_prefetch()
            queue.cancel_refill()

        stop_state = async_track_state_change_event(self.hass, player, changed)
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
                    result["entry_id"] = queue.entry_ids[queue.index]
                    result["source"] = queue.source.copy()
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
                        active.cancel_refill()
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

    @contextmanager
    def _hold(self, player, queue):
        """Suspend the old session while another source is being confirmed."""
        if not queue:
            yield
            return
        queue.transferring = True
        queue.freeze()
        queue.completion = None
        queue.cancel_station_end()
        queue.cancel_refill()
        queue.cancel_prefetch()
        try:
            yield
        finally:
            queue.transferring = False
            if self.active.get(player) is queue:
                # The handoff failed. Recheck the latest report before enabling
                # any new continuation on this output.
                queue.started = None
                self._observe(player, queue, self.hass.states.get(player))

    @asynccontextmanager
    async def live_source(self, context, destination):
        """Serialize live playback with queue commands and disable finite-track advancement."""
        player = destination.entity_id
        async with AsyncExitStack() as scope:
            valid = self._watch_start(player, scope, context)
            await scope.enter_async_context(self._locks[hash(player) % len(self._locks)])
            if (
                self._closed
                or destination.native
                or not context.user_id
                or await target(self.hass, context, player) != destination
            ):
                raise AccountError("invalid_player")
            queue = self.active.get(player)
            if (
                not valid()
                or queue
                and (
                    queue.ticket.owner != context.user_id or queue.ticket.destination != destination
                )
            ):
                raise AccountError("queue_changed")
            with self._hold(player, queue):
                yield valid
                self._remove(player)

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
            source_info = SOURCE(msg.get("source", {"kind": "sboom" if origin.native else "queue"}))
            with self._hold(source, transfer.queue):
                ticket = await transfer.run()
            if ticket is None:
                return {"success": True}
            q = transfer.queue
            moved = (
                Queue(
                    q.tracks.copy(),
                    q.index,
                    ticket,
                    q.personal,
                    q.transcode,
                    q.source,
                    q.entry_ids.copy(),
                    q.wave,
                    heard_seconds=q.heard_seconds,
                )
                if q
                else Queue(remaining, 0, ticket, False, False, source_info)
            )
            return self._attach(player, moved)

    def _refill(self, player, q):
        """One speculative request per position. A late result belongs to no other list."""

        async def load():
            try:
                tracks = await q.wave.fetch(
                    self.streams.accounts, q.ticket.owner, q.ticket.revision, q.tracks
                )
            except Exception:
                # A failed warm-up must not interrupt playback of a known track.
                return
            if self.active.get(player) is not q or q.refill is not asyncio.current_task():
                return
            # Feedback can be sent while enough recommendations remain. Do not
            # let the list grow by a whole page for each song in that case.
            if len(q.tracks) - q.index > 3:
                return
            if q.fetch_sequence != pending.request or q.revision != pending.revision:
                return
            items = tuple((track, uuid4().hex) for track in tracks[: playback.MAX_TRACKS])
            loaded = playback.Event("loaded", q.run, request=pending.request, items=items)
            result = playback.step(pending, loaded, monotonic()).state
            if len(result.tracks) > len(q.tracks):
                q.tracks[:] = result.tracks
                q.entry_ids[:] = result.keys
                self._save()
                self._prefetch(q)

        pending = playback.step(q.model(), playback.Event("refill", q.run), monotonic()).state
        if pending.request is None:
            return
        q.fetch_sequence = pending.sequence
        q.refill = self.hass.async_create_task(load(), eager_start=False)

    async def _wait_refill(self, player, q):
        """Join pending work at the boundary, with one retry for an empty page."""
        for _ in range(2):
            if q.refill is None:
                self._refill(player, q)
            task = q.refill
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                if task.cancelled() and not asyncio.current_task().cancelling():
                    raise AccountError("queue_changed") from None
                raise
            if self.active.get(player) is not q or q.refill is not task:
                raise AccountError("queue_changed")
            if q.index + 1 < len(q.tracks):
                return
            q.refill = None
        raise AccountError("track_unavailable")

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
        content_type = "stream.mp3" if destination.platform == "yandex_station" else "music"
        with trace(
            self.hass,
            ticket.owner,
            "media_player.play_media",
            {
                "entity_id": player,
                "platform": destination.platform,
                "media_content_type": content_type,
                "content_id": ticket.track.get("id"),
                "kind": ticket.track.get("kind", "track"),
            },
        ) as span:
            await self.hass.services.async_call(
                "media_player",
                "play_media",
                {
                    "entity_id": player,
                    "media_content_id": ticket.url,
                    "media_content_type": content_type,
                    "extra": {"metadata": _metadata(ticket.track)},
                },
                blocking=True,
                context=context,
            )
            span["response"] = {"accepted": True}
        return True

    @staticmethod
    def _edit(q, msg):
        action = msg["action"]
        options = None
        if action == "configure":
            if not q.wave or "options" not in msg:
                raise AccountError("invalid_args")
            options = OPTIONS(msg["options"])
        items = msg.get("track_ids", []) if action == "enqueue" else []
        if len(items) > playback.MAX_TRACKS:
            raise AccountError("invalid_args")
        event = playback.Edit(
            action,
            msg.get("revision"),
            uuid4().hex,
            index=msg.get("index", -1),
            to=msg.get("to_index", -1),
            items=tuple((item, uuid4().hex) for item in items),
            keep=frozenset(q.wave.manual) if q.wave else frozenset(),
        )
        try:
            changed = playback.step(q.model(), event, monotonic()).state
        except playback.RevisionConflict as exc:
            raise AccountError("queue_changed") from exc
        except ValueError as exc:
            raise AccountError("invalid_args") from exc
        if q.wave:
            if options is not None:
                q.wave.options = options
            if action == "remove":
                q.wave.manual.discard(q.entry_ids[event.index])
            q.wave.manual.update(key for _, key in event.items)
        q.tracks[:] = changed.tracks
        q.entry_ids[:] = changed.keys
        q.revision = changed.revision
        q.cancel_prefetch()
        q.cancel_refill()
        q.trim_history()
        if q.completion is not None:
            # The same end event may be waiting for our player lock. Reuse its
            # task, but resolve the successor from the edited rows.
            plan = playback.step(q.model(), playback.Event("finished", q.run), monotonic())
            if plan.actions:
                q.completion.plan = plan
            else:
                q.completion = None
        return q.snapshot()

    def _still_finished(self, player, completed):
        q = self.active.get(player)
        return (
            q is completed.queue
            and q.completion is completed
            and completed.plan.state.revision == q.revision
            and completed.matches(self.hass.states.get(player))
        )

    def _finish(self, player, q, state):
        if q.completion is not None or q.interrupted:
            return
        plan = playback.step(q.model(), playback.Event("finished", q.run), monotonic())
        if plan.actions:
            q.completion = Completion(q, state.state, plan)
            self.hass.async_create_task(self._advance(player, q.completion))

    def _prefetch(self, q):
        """Warm the URL briefly, then download one verified track near the end."""
        if (
            q.interrupted
            or q.transferring
            or q.started is None
            or q.index + 1 >= len(q.tracks)
            or q.ticket.track.get("kind", "track") != "track"
        ):
            return
        duration = q.ticket.track["duration"]
        position = q.position + monotonic() - q.started
        remaining = duration - position
        if remaining > 40:
            q.cancel_prefetch()
        elif 2 <= remaining <= 40 and self.streams.can_prefetch():
            if not q.prefetch:
                early = remaining > 25
                if not early or position >= 8:
                    q.prefetch = Prefetch(self.hass, self.streams, q, early=early)
            elif remaining <= 25:
                q.prefetch.prepare(q)

    def _observe(self, player, q, state, previous=None):
        if self.active.get(player) is not q or q.transferring:
            return
        if state is None or state.state in ("off", "unavailable", "unknown"):
            self._storage.park(player, q)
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
            if q.interrupted and state.state == "playing" and not q.seeking:
                return
        if q.ticket.destination.platform == "yandex_station":
            if self._station_pause(player, q, state, previous):
                return
        if state.state != "playing" or content != q.ticket.url:
            q.listen(False)
        if state.state == "playing":
            if content != q.ticket.url:
                q.started = None
                return
            measured = state.attributes.get("media_position")
            if type(measured) in (int, float) and isfinite(measured) and measured >= 0:
                # The Station can echo a single zero after pausing. Only a
                # deliberate seek may replace the confirmed checkpoint with it.
                if not q.seeking and q.started is None and q.position > 1 and measured == 0:
                    return
                if q.seeking:
                    q.seeking = False
                    self._save()
                q.position = measured
                updated = state.attributes.get("media_position_updated_at")
                if isinstance(updated, datetime) and updated.tzinfo:
                    q.position += max(0, (datetime.now(UTC) - updated).total_seconds())
                q.started = monotonic()
                self._prefetch(q)
            elif q.started is None:
                q.started = monotonic()
            if not q.interrupted:
                q.listen(True)
                if q.wave and not q.refill and (q.wave.pending or len(q.tracks) - q.index <= 3):
                    self._refill(player, q)
        elif state.state in ("paused", "buffering"):
            q.freeze()
            if state.state == "paused":
                measured = _position(state, paused=True)
                if content == q.ticket.url and measured is not None and (measured or q.seeking):
                    q.position = measured
                    q.seeking = False
                self._save()
        elif state.state == "idle" and q.started is not None:
            elapsed = q.position + monotonic() - q.started
            q.started = None
            # An early stop must not restart the player's queue.
            duration = q.ticket.track["duration"]
            if q.ticket.track.get("kind") == "chapter":
                last = state.attributes.get("media_position")
                if content == q.ticket.url and type(last) in (float, int) and 0 < last <= duration:
                    elapsed = last
                q.position = elapsed
            if q.interrupted or not playback.idle_finished(elapsed, duration):
                self._remove(player)
            else:
                self._finish(player, q, state)
        self._books.update(q)

    def _wait_empty_end(self, player, q, previous):
        """Confirm a sustained reset directly after a fresh sample of our stream."""
        if not previous or (q.index + 1 >= len(q.tracks) and not q.personal):
            return
        before = _playback_report(q, previous)
        if not before.supports_gap(q.ticket.track["duration"], elapsed=q.station_gap - q.started):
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
                and _playback_report(q, current).pause_kind(q.ticket.track["duration"]) == "reset"
            ):
                self._finish(player, q, current)

        # Real blank reports during playback lasted up to 2.08 seconds.
        cancel = q.cancel_end = async_call_later(self.hass, _STATION_GAP_SECONDS, confirm)

    def _station_pause(self, player, q, state, previous):
        """Advance on reset or a stable final pause, whichever comes first."""
        # The Station can also send the blank frame *before* the final
        # pause. Only bridge a short gap after a verified near-end report.
        report = _playback_report(q, state)
        kind = report.pause_kind(q.ticket.track["duration"])
        gap = q.station_gap
        if gap is not None and kind == "reset" and not q.interrupted:
            return False  # Duplicate empty frames must not extend the wait.
        if gap is not None:
            q.cancel_station_end()
        q.station_gap = None
        end = q.station_end
        if q.interrupted or kind != "final":
            q.cancel_station_end()
            if end is not None and kind == "reset":
                if not q.interrupted and monotonic() - end <= _STATION_RESET_SECONDS:
                    self._finish(player, q, state)
                return True
            if not q.interrupted and kind == "reset":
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
                and _playback_report(q, current).pause_kind(q.ticket.track["duration"]) == "final"
            ):
                self._finish(player, q, current)

        started = q.station_end = monotonic()
        # A reported whole-second match permits faster confirmation. Never
        # skip on an extrapolated playing position alone.
        exact = int(report.position) == int(report.duration)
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
