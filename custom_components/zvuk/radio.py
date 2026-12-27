"""Play a public live station on one external player, outside the track queue."""

from __future__ import annotations

import asyncio
import socket

from yarl import URL

from .access import target
from .debug import trace
from .music_account import AccountError
from .stream import PublicResolver, _check_url

_PRIVATE_PARAMETERS = ("token", "sig", "signature", "key", "auth", "authorization", "password")


async def _public_source(sources: list[str]) -> str:
    """Check the initial URL. The player itself handles redirects and HLS segments."""
    resolver = PublicResolver()
    try:
        for value in sources[:5]:
            if not isinstance(value, str) or "\\" in value or any(ord(c) < 33 for c in value):
                continue
            try:
                url = URL(value, encoded=True)
                _check_url(url)
                # Player state and HA events can expose the direct URL to other users.
                if "@" in url.raw_authority or any(
                    key.casefold().endswith(_PRIVATE_PARAMETERS) for key in url.query
                ):
                    continue
                async with asyncio.timeout(3):
                    await resolver.resolve(url.raw_host, 443, family=socket.AF_UNSPEC)
            except (AccountError, ValueError, OSError):
                continue
            return value
    finally:
        await resolver.close()
    raise AccountError("invalid_stream")


async def play_station(
    hass, service, context, player: str, content_id: str, *, verify=None
) -> dict:
    """Resolve the selected station at play time without creating an audio ticket."""
    destination = await target(hass, context, player)
    if destination.native or not hass.services.has_service("media_player", "play_media"):
        raise AccountError("invalid_player")
    async with service.queues.live_source(context, destination) as valid:
        station = await service.catalogue.discover.station(content_id)
        if station.get("type") != "station" or station.get("id") != content_id:
            raise AccountError("not_found")
        source = await _public_source(station.get("source") or [])
        title = station.get("title") or "Zvuk"
        if await target(hass, context, player) != destination:
            raise AccountError("invalid_player")
        if verify:
            await verify()
        if service.closed or not valid():
            raise AccountError("queue_changed")
        with trace(
            hass,
            context.user_id,
            "media_player.play_media",
            {"player": player, "kind": "station", "content_id": content_id, "title": title},
        ) as span:
            await hass.services.async_call(
                "media_player",
                "play_media",
                {
                    "entity_id": player,
                    "media_content_id": source,
                    "media_content_type": "music",
                    "extra": {"metadata": {"metadataType": 3, "title": title}},
                },
                blocking=True,
                context=context,
            )
            span["response"] = {"accepted": True}
    return {"id": content_id, "type": "station", "title": title}
