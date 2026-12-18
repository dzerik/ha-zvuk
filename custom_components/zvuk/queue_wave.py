"""One listener's personal wave, scoped to a single playback queue."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from hashlib import sha256


def _recording(track):
    """A canonical ID alone can group alternate mixes and live performances."""
    canonical = str(track.get("canonical_id") or "")
    title = track.get("title")
    duration = track.get("duration")
    if (
        not re.fullmatch(r"[1-9][0-9]{0,19}", canonical)
        or not isinstance(title, str)
        or not title.strip()
        or type(duration) not in (int, float)
        or duration <= 0
    ):
        return None
    # Keep only a compact comparison key, never free-form metadata from the API.
    signature = f"{canonical}:{duration}:{title.strip().casefold()}"
    return sha256(signature.encode()).hexdigest()


@dataclass(slots=True)
class Wave:
    """Retain the original playback ID but filter recent canonical recordings."""

    options: dict = field(default_factory=dict)
    manual: set[str] = field(default_factory=set)
    canonical: dict[str, str] = field(default_factory=dict)
    reported: set[str] = field(default_factory=set)
    pending: list[dict] = field(default_factory=list)

    def heard(self, key, track_id, duration, seconds, skipped):
        """Each occurrence emits at most one completion or explicit skip."""
        if key in self.reported or duration <= 0:
            return
        self.reported.add(key)
        self.pending.append(
            {
                "trackId": track_id,
                "trackDuration": int(duration),
                "playDuration": min(int(seconds), int(duration)),
                "isSkipped": skipped,
            }
        )

    async def fetch(self, accounts, owner, revision, recent):
        """Return a bounded page with no duplicates of the last 200 entries."""
        request = {"action": "flow", "revision": revision}
        if self.options:
            request["options"] = self.options
        if self.pending:
            request["feedback"] = self.pending[0]
        response = await accounts.request(owner, request)
        if self.pending and request.get("feedback") is self.pending[0]:
            self.pending.pop(0)
        recent = recent[-200:]
        seen = set(recent)
        seen.update(self.canonical[tid] for tid in recent if tid in self.canonical)
        identities = {tid: self.canonical[tid] for tid in recent if tid in self.canonical}
        tracks = []
        for track in response["tracks"]:
            tid = str(track.get("id", ""))
            canonical = _recording(track)
            if not re.fullmatch(r"[1-9][0-9]{0,19}", tid) or tid in seen or canonical in seen:
                continue
            seen.add(tid)
            if canonical:
                seen.add(canonical)
                identities[tid] = canonical
            tracks.append(tid)
            if len(tracks) == 2000:
                break
        self.canonical = identities
        return tracks
