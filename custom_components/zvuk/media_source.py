"""Home Assistant media browser with request-scoped access to Zvuk."""

from __future__ import annotations

import re

from homeassistant.components.media_player import BrowseError, MediaClass, SearchMedia
from homeassistant.components.media_source import (
    BrowseMediaSource,
    MediaSource,
    PlayMedia,
    Unresolvable,
)
from homeassistant.core import Context

from .access import current_user, target
from .const import DOMAIN
from .debug import trace
from .runtime import runtime

_SECTIONS = {
    "discover": "Подборки Zvuk",
    "favorites": "Избранное",
    "history": "История прослушиваний",
    "playlists": "Мои плейлисты",
    "recommendations": "Рекомендации",
}


async def async_get_media_source(hass):
    """Keep only the domain globally. Loaded entry and identity are resolved per request."""
    return ZvukSource(DOMAIN)


def _node(identifier, title, *, playable=False, thumbnail=None, children=None):
    return BrowseMediaSource(
        domain=DOMAIN,
        identifier=identifier,
        title=title,
        thumbnail=thumbnail,
        media_class=MediaClass.TRACK if playable else MediaClass.DIRECTORY,
        media_content_type="audio/mpeg" if playable else "music",
        can_play=playable,
        can_expand=not playable,
        children=children,
        can_search=not playable,
        search_media_classes=[MediaClass.TRACK] if not playable else None,
    )


def _children(data, *, private=False):
    for kind in ("tracks", "artists", "releases", "playlists"):
        for item in data.get(kind, []):
            folder = "personal" if private and kind == "playlists" else kind[:-1]
            title = item.get("title") or "Zvuk"
            if kind == "tracks":
                artists = item.get("artists") or []
                if artists and all(isinstance(a, str) for a in artists):
                    title += " — " + ", ".join(artists)
            yield _node(
                f"{folder}/{item['id']}",
                title,
                thumbnail=item.get("cover_url"),
                playable=kind == "tracks",
            )


class ZvukSource(MediaSource):
    """Browse public pages without a profile and isolate personal pages by HA identity."""

    name = "Zvuk"

    async def async_browse_media(self, item):
        """Show public discovery or the signed-in user's selected page."""
        try:
            user = current_user()
            section = (item.identifier or "").split("/")[0]
            with trace(
                item.hass,
                user.id if user else None,
                "media_source.browse_media",
                {"section": section},
            ) as span:
                node = await self._browse(item)
                span["response"] = {"title": node.title, "count": len(node.children or [])}
                return node
        except Exception:
            raise BrowseError("Не удалось открыть раздел Zvuk.") from None

    async def _browse(self, item):
        service = runtime(item.hass)
        user = current_user()
        state = await service.accounts.status(user.id) if user else {}
        key = item.identifier or ""
        if not key:
            return _node(
                "",
                self.name,
                children=[
                    _node(name, title)
                    for name, title in _SECTIONS.items()
                    if name == "discover" or state.get("connected")
                ],
            )
        match = re.fullmatch(r"([a-z]+)(?:/([1-9][0-9]{0,19}))?(?:/offset/([0-9]{1,6}))?", key)
        if not match:
            raise ValueError
        section, cid, offset = match.groups()
        offset = int(offset or 0)
        client = service.catalogue
        private = False
        if section == "discover":
            page = await client.get_discover()
        elif section == "playlist" and cid:
            page = await client.get_playlist(cid, offset)
        elif section == "artist" and cid:
            page = await client.get_artist(cid)
        elif section == "release" and cid:
            page = await client.get_release(cid)
        elif state.get("connected") and section in (*_SECTIONS, "personal"):
            private = True
            if section == "personal" and cid:
                args = {"action": "playlist", "content_id": cid}
            elif section == "recommendations":
                args = {"action": "recommendations"}
            elif section in ("favorites", "history", "playlists"):
                args = {"action": "library", "section": section}
            else:
                raise ValueError
            page = await service.accounts.request(
                user.id, {**args, "revision": state["revision"], "offset": offset}
            )
        else:
            raise ValueError
        if not page:
            raise ValueError
        children = list(_children(page, private=private))
        if (pos := page.get("next_offset")) is not None and pos > offset:
            children.append(_node(f"{key.split('/offset/')[0]}/offset/{pos}", "Следующая страница"))
        return _node(key, page.get("title") or _SECTIONS.get(section, self.name), children=children)

    async def async_search_media(self, item, query):
        """Search the public catalogue without sharing profile-dependent results."""
        try:
            user = current_user()
            fields = {"query": query.search_query[:200], "limit": 25}
            with trace(
                item.hass, user.id if user else None, "media_source.search_media", fields
            ) as span:
                data = await runtime(item.hass).catalogue.search(fields["query"], limit=25)
                span["response"] = data
                return SearchMedia(result=list(_children(data)))
        except Exception:
            raise BrowseError("Не удалось выполнить поиск в Zvuk.") from None

    async def async_resolve_media(self, item):
        """Issue only one anonymous URL for a human's own track and explicit player."""
        user = current_user()
        match = re.fullmatch(r"track/([1-9][0-9]{0,19})", item.identifier or "")
        if not user or not match:
            raise Unresolvable("Войдите в Zvuk и выберите трек.")
        try:
            service = runtime(item.hass)
            destination = None
            if player := item.target_media_player:
                destination = await target(item.hass, Context(user_id=user.id), player)
                if destination.native:
                    raise ValueError
            state = await service.accounts.status(user.id)
            if not state["connected"]:
                raise ValueError
            ticket = await service.streams.prepare(
                user.id, state["revision"], destination, match[1]
            )
            return PlayMedia(ticket.url, "audio/mpeg")
        except Exception:
            raise Unresolvable("Проверьте подключение профиля и выбранный плеер.") from None
