"""Private queue checkpoints bound to a specific profile and registered player."""

from __future__ import annotations

from dataclasses import asdict
from uuid import uuid4

import voluptuous as vol
from homeassistant.helpers.storage import Store

from .const import DOMAIN


def _fraction(value):
    if type(value) not in (int, float) or not 0 <= value <= 1:
        raise vol.Invalid("A number from 0 to 1 is required")
    return float(value)


def _vocal(value):
    if type(value) is not int or value not in (0, 1):
        raise vol.Invalid("Expected 0 or 1")
    return value


OPTIONS = vol.Schema(
    {
        vol.Optional("energy"): _fraction,
        vol.Optional("mood"): _fraction,
        vol.Optional("popular"): _fraction,
        vol.Optional("language"): vol.In(("russian", "foreign")),
        vol.Optional("vocal"): _vocal,
        vol.Optional("genres"): vol.All(
            vol.Length(max=10), [vol.All(str, vol.Match(r"^[a-z0-9_]{1,48}\Z"))]
        ),
    }
)
"""Personal wave filters shared by the wire format and the private store."""

SOURCE = vol.Schema(
    {
        vol.Required("kind"): vol.All(str, vol.Match(r"^[a-z][a-z0-9_]{0,31}\Z")),
        vol.Optional("id"): vol.All(str, vol.Match(r"^[a-zA-Z0-9_.-]{1,128}\Z")),
        vol.Optional("title"): vol.All(
            str, vol.Length(max=200), vol.Match(r"^(?!.*://)[^\r\n]*\Z")
        ),
    }
)
"""Display metadata only. Never persist URLs, grants or request parameters."""

_ID = vol.All(str, vol.Match(r"^[1-9][0-9]{0,19}\Z"))
_KEY = vol.All(str, vol.Match(r"^[a-f0-9]{32}\Z"))
_ROW = vol.Schema(
    {
        "owner": str,
        "account_revision": _KEY,
        "destination": {
            "entity_id": str,
            "registry_id": str,
            "platform": str,
            "device_id": vol.Any(str, None),
        },
        "transcode": bool,
        "kind": vol.In(("track", "chapter", "episode")),
        "manual": vol.All(vol.Length(max=2000), [_KEY]),
        "reported": vol.All(vol.Length(max=2000), [_KEY]),
        "canonical": vol.Schema({_ID: vol.All(str, vol.Match(r"^[a-f0-9]{64}\Z"))}),
        "snapshot": {
            "track_ids": vol.All(vol.Length(min=1, max=2000), [_ID]),
            "entry_ids": vol.All(vol.Length(min=1, max=2000), [_KEY], vol.Unique()),
            "entry_id": _KEY,
            "index": vol.All(int, vol.Range(min=0, max=1999)),
            "source": SOURCE,
            "options": OPTIONS,
            "position": vol.All(int, vol.Range(min=0)),
            "personal": bool,
            "revision": _KEY,
            "restorable": bool,
        },
    },
    required=True,
)


class QueueStore:
    """Save only explicit fields. Loaded rows cannot start playback or acquire a ticket."""

    def __init__(self, hass):
        self.store = Store(hass, 1, f"{DOMAIN}.queues", private=True, atomic_writes=True)
        self.saved = {}

    async def async_load(self):
        """Discard malformed records and invalidate commands from previous sessions."""
        rows = await self.store.async_load()
        if not isinstance(rows, list):
            return
        for row in rows:
            try:
                entry = _ROW(row)
            except vol.Invalid:
                continue
            snapshot = entry["snapshot"]
            if not snapshot["index"] < len(snapshot["track_ids"]) == len(snapshot["entry_ids"]):
                continue
            if snapshot["entry_id"] != snapshot["entry_ids"][snapshot["index"]]:
                continue
            snapshot.update(restorable=True, revision=uuid4().hex)
            self.saved[entry["owner"], entry["destination"]["entity_id"]] = entry

    @staticmethod
    def record(queue):
        """Represent one live queue without any audio or account secrets."""
        ticket = queue.ticket
        return {
            "owner": ticket.owner,
            "account_revision": ticket.revision,
            "destination": asdict(ticket.destination),
            "kind": ticket.track.get("kind", "track"),
            "transcode": queue.transcode,
            "manual": sorted(queue.wave.manual) if queue.wave else [],
            "reported": sorted(queue.wave.reported) if queue.wave else [],
            "canonical": queue.wave.canonical.copy() if queue.wave else {},
            "snapshot": queue.snapshot(),
        }

    def dump(self, active):
        """Return independent records for active and previously saved queues."""
        return [*self.saved.values(), *(self.record(queue) for queue in active.values())]

    def park(self, player, queue):
        """A missing output or expired ticket cannot erase its owner's checkpoint."""
        row = self.record(queue)
        row["snapshot"].update(restorable=True, revision=uuid4().hex)
        self.saved[queue.ticket.owner, player] = row


_BOOKMARK = vol.Schema(
    {
        "owner": str,
        "revision": _KEY,
        "book_id": _ID,
        "chapter_id": _ID,
        "position": vol.All(int, vol.Range(min=2)),
    },
    required=True,
)


class Bookmarks:
    """One local bookmark per owner and book, independent of any output ticket."""

    def __init__(self, hass):
        self.store = Store(hass, 1, f"{DOMAIN}.bookmarks", private=True, atomic_writes=True)
        self.rows = {}
        self.pending = False

    def _dump(self):
        self.pending = False
        return list(self.rows.values())

    async def async_close(self):
        """Flush the last observed position on integration unload."""
        await self.store.async_save(self._dump())

    async def async_load(self):
        """Read only validated identifiers and positions."""
        rows = await self.store.async_load()
        if isinstance(rows, list):
            for row in rows:
                try:
                    record = _BOOKMARK(row)
                except vol.Invalid:
                    continue
                self.rows[record["owner"], record["book_id"]] = record

    def get(self, owner, revision, book_id):
        """Expose only the chapter and position of the same connected account."""
        row = self.rows.get((owner, book_id))
        if not row or row["revision"] != revision:
            return {}
        return {"chapter_id": row["chapter_id"], "position": row["position"]}

    def update(self, queue):
        """Keep a confirmed chapter position, excluding the opening and closing seconds."""
        source, ticket = queue.source, queue.ticket
        if source["kind"] != "book" or ticket.track.get("kind") != "chapter":
            return
        book_id, chapter_id = source.get("id"), str(ticket.track["id"])
        duration = ticket.track.get("duration") or 0
        if not book_id or not book_id.isdecimal() or not duration:
            return
        position = queue.snapshot()["position"]
        key = ticket.owner, book_id
        if position < 2:
            return
        if position >= duration - 10:
            if self.rows.get(key, {}).get("chapter_id") != chapter_id:
                return
            del self.rows[key]
        else:
            row = {
                "owner": ticket.owner,
                "revision": ticket.revision,
                "book_id": book_id,
                "chapter_id": chapter_id,
                "position": position,
            }
            if self.rows.get(key) == row:
                return
            self.rows[key] = row
        if queue.started is None:
            self.store.async_delay_save(self._dump, 1)
        elif not self.pending:
            self.pending = True
            self.store.async_delay_save(self._dump, 15)

    def detach(self, owner):
        """Drop all positions when a profile is disconnected or replaced."""
        for key in list(self.rows):
            if key[0] == owner:
                del self.rows[key]
                self.store.async_delay_save(self._dump, 1)
