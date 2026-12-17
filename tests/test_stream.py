"""Verify direct and redirected audio destinations without any live network requests."""

from __future__ import annotations

import asyncio
import shutil
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiohttp.resolver import ThreadedResolver
from yarl import URL

from custom_components.zvuk import stream
from custom_components.zvuk.music_account import AccountError


@pytest.mark.parametrize(
    "url",
    [
        "http://cdn.example/file.mp3",
        "https://127.0.0.1/test",
        "https://[::1]/file",
        "https://user@cdn.example/music",
        "https://cdn.example:8080/music",
        "file:///tmp/track.mp3",
        "https://localhost/",
        "https://2130706433/",
        "https://cdn.example/a#fragment",
    ],
)
def test_bad_stream_url(url):
    with pytest.raises(AccountError):
        stream._check_url(URL(url, encoded=True))


@pytest.mark.parametrize(
    "address",
    [
        "127.0.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "10.20.30.40",
        "::1",
        "fc00::10",
        "::ffff:127.0.0.1",
    ],
)
async def test_resolver_rejects_mixed_answers(address, monkeypatch):
    answers = [{"host": "1.1.1.1"}, {"host": address}]
    lookup = AsyncMock(return_value=answers)
    monkeypatch.setattr(ThreadedResolver, "resolve", lookup)
    with pytest.raises(OSError):
        await stream.PublicResolver().resolve("cdn.example", 443)
    lookup.assert_awaited_once()


@pytest.mark.parametrize(
    "destination", ["http://example.test/", "https://127.0.0.1/private", "https://cdn.example/ok"]
)
async def test_cdn_redirect_and_private_headers(destination, tmp_path, monkeypatch):
    calls = []

    @asynccontextmanager
    async def get(self, url, **kwargs):
        assert kwargs == {"allow_redirects": False}
        assert "X-Auth-Token" not in self.headers and "Authorization" not in self.headers
        calls.append(str(url))
        if len(calls) == 1:
            yield SimpleNamespace(status=302, headers={"Location": destination})
            return

        class Body:
            async def readexactly(self, n):
                return b"ID3"

            async def iter_chunked(self, n):
                yield b"12345"

        yield SimpleNamespace(
            status=200, content=Body(), content_type="audio/mpeg", content_length=8
        )

    monkeypatch.setattr(stream.aiohttp.ClientSession, "get", get)
    path = tmp_path / "track.mp3"
    source = "https://music.example/audio"
    if destination.endswith("/ok"):
        await stream._download(source, path)
        assert calls == [source, destination]
        assert path.read_bytes() == b"ID312345"
    else:
        with pytest.raises(AccountError):
            await stream._download(source, path)
        assert calls == [source] and not path.exists()


@pytest.mark.skipif(not shutil.which("ffmpeg"), reason="Для проверки перекодирования нужен FFmpeg")
async def test_ffmpeg_output_and_preview_duration(tmp_path):
    """Generate an original sine tone locally. No external files or streams."""
    path = tmp_path / "source.mp3"
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=550:duration=2",
        "-ar",
        "22050",
        "-ac",
        "1",
        "-q:a",
        "2",
        str(path),
    )
    assert await proc.wait() == 0
    await asyncio.to_thread(stream._verify_duration, path, 2)
    result = await stream._transcode(path)
    assert not path.exists() and result.is_file()
    await asyncio.to_thread(stream._verify_duration, result, 2)
    with pytest.raises(AccountError, match="short_stream"):
        await asyncio.to_thread(stream._verify_duration, result, 180)
