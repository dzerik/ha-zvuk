"""Resolve repeatable playback requests inside HA without sending commands."""

from __future__ import annotations

import random
import re
from typing import Any

from homeassistant.util import dt as dt_util

from .music_account import AccountError

MAX_TRACKS = 2000
MAX_PARTS = 20
_FLAGS = """query MusicFlags($ids: [ID!]!) {
 getTracks(ids: $ids) { id explicit childParam }
}"""
_KIDS = """query KidsSelection { kidsWaveContent { id explicit childParam } }"""
_RADIO = """query RadioSelection($id: ID!, $type: RecommenderRadioEntityType!) {
 recommenderRadio(onEntity:{id:$id,type:$type},first:25,cursor:0) {
  tracks { id explicit childParam }
 }
}"""
_WAVES = """query AutomationCatalogue {
 wave { availableWaves { id title } }
 popularSearches(limit:10) { items { text } }
}"""
_NAMED = """query NamedWave($input: WaveContentInput!) {
 wave { waveContent(contentInput:$input) { content { __typename ... on Track { id } } } }
}"""


def _ids(rows):
    return [
        str(r["id"])
        for r in rows
        if isinstance(r, dict) and re.fullmatch(r"[1-9][0-9]{0,19}", str(r.get("id", "")))
    ]


def _allowed(row, policy):
    return row.get("explicit") is False and (policy == "clean" or row.get("childParam") == "child")


async def _filtered(catalogue, ids, policy):
    """Use raw booleans. Some card formats normalize missing flags to False."""
    allowed = set()
    unique = list(dict.fromkeys(ids))
    for pos in range(0, len(unique), 100):
        batch = unique[pos : pos + 100]
        data = await catalogue.catalogue(_FLAGS, ids=batch)
        rows = data.get("getTracks")
        if not isinstance(rows, list):
            raise AccountError("section_unavailable")
        allowed.update(_ids([r for r in rows if isinstance(r, dict) and _allowed(r, policy)]))
    return [tid for tid in ids if tid in allowed]


async def _playlist(catalogue, cid):
    offset = 0
    tracks = []
    # A full 2000-track list normally takes 42 pages. Bound sparse responses too.
    for _ in range(64):
        page = await catalogue.get_playlist(cid, offset)
        if not page or not isinstance(page.get("tracks"), list):
            raise AccountError("section_unavailable")
        tracks.extend(_ids(page["tracks"]))
        after = page.get("next_offset")
        if after is None or len(tracks) >= MAX_TRACKS:
            break
        if type(after) is not int or after <= offset or after > 100000:
            raise AccountError("invalid_args")
        offset = after
    else:
        raise AccountError("section_unavailable")
    return tracks[:MAX_TRACKS]


async def _read(service, owner, revision, part):
    c = service.catalogue

    async def account(action, **fields):
        return await service.accounts.request(
            owner, {"action": action, "revision": revision, **fields}
        )

    kind = part["source"]
    cid = part.get("content_id")
    opts = part.get("options", {})
    if kind == "track":
        return [cid]
    if kind == "tracks":
        return part["track_ids"]
    if kind in {"favorites", "history"}:
        await account("sync")
        return (await account("library", section=kind))["playback_ids"]
    if kind == "playlist":
        return await _playlist(c, cid)
    if kind in {"personal_playlist", "recommendations"}:
        if kind == "recommendations":
            cards = _ids((await account("recommendations")).get("playlists", []))
            if not cards or (cid and cid not in cards):
                raise AccountError("empty_selection")
            cid = cid or cards[0]
        return (await account("playlist", content_id=cid))["playback_ids"]
    if kind == "related":
        return _ids(await c.discover.related(cid))
    if kind == "kids":
        data = await c.catalogue(_KIDS)
        rows = data.get("kidsWaveContent") or []
        return _ids([r for r in rows if isinstance(r, dict) and _allowed(r, "kids")])
    if kind == "release":
        page = await c.get_release(cid)
    elif kind == "artist":
        page = await c.get_artist(cid)
    elif kind == "search":
        page = await c.search(part["query"], limit=100)
    elif kind == "named_wave":
        raw = await c.catalogue(
            _NAMED, input={"waveId": cid, "localtime": dt_util.now().isoformat()}
        )
        return _ids(
            [
                row["content"]
                for row in (raw.get("wave") or {}).get("waveContent") or []
                if (row.get("content") or {}).get("__typename") == "Track"
            ]
        )
    elif kind == "personal":
        page = await account("flow", options=opts)
    elif kind == "wave":
        page = await c.get_radio("wave", **opts)
    elif kind in {"radio_artist", "radio_track"}:
        page = await c.get_radio(kind.removeprefix("radio_"), cid)
    elif kind in {"radio_release", "radio_playlist"}:
        data = await c.catalogue(_RADIO, id=cid, type=kind.removeprefix("radio_").upper())
        page = data.get("recommenderRadio")
    else:
        raise AccountError("invalid_args")
    return _ids((page or {}).get("tracks", []))


async def resolve_tracks(service, owner: str, revision: str, data: dict[str, Any]) -> list[str]:
    """Collect bounded source lists. Preserve repeats through filtering and ordering."""
    tracks = []
    for part in data.get("sources", [data]):
        for cid in part.get("content_ids", [part.get("content_id")]):
            ids = await _read(service, owner, revision, {**part, "content_id": cid})
            if not ids:
                raise AccountError("empty_selection")
            if not all(isinstance(t, str) and re.fullmatch(r"[1-9][0-9]{0,19}", t) for t in ids):
                raise AccountError("invalid_args")
            if len(tracks) + len(ids) > MAX_TRACKS:
                raise AccountError("playlist_too_large")
            tracks.extend(ids)
    policy = data.get("content_filter", "default")
    if policy != "default":
        tracks = await _filtered(service.catalogue, tracks, policy)
    if not tracks:
        raise AccountError("empty_selection")
    if data.get("shuffle"):
        random.shuffle(tracks)
    return tracks[: data.get("limit", MAX_TRACKS)]


async def automation_catalogue(service, user):
    """Expose public selectors and the current administrator's own grant only."""
    data = await service.catalogue.catalogue(_WAVES)
    waves = (data.get("wave") or {}).get("availableWaves") or []
    searches = (data.get("popularSearches") or {}).get("items") or []
    return {
        "waves": [
            {"id": str(w["id"]), "title": w["title"][:150]}
            for w in waves
            if _ids([w]) and isinstance(w.get("title"), str)
        ],
        "searches": [
            s["text"][:200]
            for s in searches
            if isinstance(s, dict) and isinstance(s.get("text"), str)
        ],
        "player": await service.accounts.automation_player(user.id) if user.is_admin else None,
    }
