"""Импортировать список музыки или подключить личный Звук к своему профилю HA."""

from __future__ import annotations

import argparse
import asyncio
import getpass
import re
import sys
from contextlib import asynccontextmanager
from urllib.parse import urlsplit

import aiohttp

_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)
_QUERY = """query SBoomCollection {
  collection { tracks { id } artists { id } releases { id } playlists { id } }
  listeningHistory(limit: 100, offset: 0) { mediaContent { ... on Track { id } } }
}"""


def endpoint(address: str) -> str:
    """Permit cleartext only via a local loopback endpoint such as an SSH tunnel."""
    parts = urlsplit(address)
    local = parts.hostname in {"localhost", "127.0.0.1", "::1"}
    if (
        not parts.hostname
        or parts.username is not None
        or parts.query
        or parts.fragment
        or parts.path not in ("", "/")
        or parts.scheme not in ("http", "https")
        or (parts.scheme == "http" and not local)
    ):
        raise ValueError("Укажите корневой HTTPS-адрес HA или локальный порт туннеля.")
    return ("wss" if parts.scheme == "https" else "ws") + "://" + parts.netloc + "/api/websocket"


def extract(response):
    """Reject partial responses instead of wiping a previous working snapshot."""
    data = response.get("data") or {}
    collection = data.get("collection")
    if response.get("errors") or not isinstance(collection, dict):
        raise ValueError("Звук не вернул полную коллекцию.")
    result = {}
    for key in ("tracks", "releases", "artists", "playlists", "history"):
        history = key == "history"
        rows = data.get("listeningHistory") if history else collection.get(key)
        if not isinstance(rows, list):
            raise ValueError("Не все разделы доступны для чтения.")
        ids = {}
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError("Повреждён ответ Звука.")
            if history:
                row = row.get("mediaContent")
            value = str((row or {}).get("id", ""))
            if re.fullmatch("[0-9]{1,20}", value):
                ids[value] = None
            elif not history:
                raise ValueError("Некорректная запись в коллекции Звука.")
        result[key] = list(ids)[: 100 if history else 2000]
    return result


async def fetch(session, token):
    # Initialise the service cookie jar without auth. Never forward a token on redirects.
    async with session.get("https://zvuk.com/api/tiny/profile", allow_redirects=False) as response:
        response.raise_for_status()
    headers = {"X-Auth-Token": token}
    async with session.get(
        "https://zvuk.com/api/tiny/profile", headers=headers, allow_redirects=False
    ) as response:
        if 300 <= response.status < 400:
            raise ValueError("Звук вернул перенаправление. Синхронизация остановлена.")
        response.raise_for_status()
        profile = (await response.json()).get("result") or {}
        if profile.get("is_anonymous") is not False:
            raise ValueError("Нужен авторизованный личный профиль Звука.")
    async with session.post(
        "https://zvuk.com/api/v1/graphql",
        headers=headers,
        json={"query": _QUERY},
        allow_redirects=False,
    ) as response:
        if 300 <= response.status < 400:
            raise ValueError("Звук вернул перенаправление. Синхронизация остановлена.")
        response.raise_for_status()
        return extract(await response.json())


@asynccontextmanager
async def _authenticated(session, url, token):
    """Authenticate only to the configured endpoint and never forward a Zvuk token."""
    async with session.ws_connect(url) as ws:
        if (await ws.receive_json()).get("type") != "auth_required":
            raise ValueError("Неверный ответ WebSocket Home Assistant.")
        await ws.send_json({"type": "auth", "access_token": token})
        if (await ws.receive_json()).get("type") != "auth_ok":
            raise ValueError("Home Assistant отклонил вход.")
        yield ws


async def profile_action(session, url, ha_token, action):
    """Get the current revision, then apply one explicit owner-scoped operation."""
    async with _authenticated(session, url, ha_token) as ws:
        await ws.send_json({"id": 1, "type": "zvuk/account", "action": "status"})
        reply = await ws.receive_json()
        status = reply.get("result") or {}
        if (
            reply.get("id") != 1
            or not reply.get("success")
            or not isinstance(status.get("revision"), str)
        ):
            raise ValueError("HA не подтвердил состояние профиля.")
        if action == "replace":
            return status["revision"]
        if action == "import_sboom" and not status.get("can_import"):
            raise ValueError("Для текущего пользователя нет профиля, доступного для переноса.")
        if action not in ("import_sboom", "disconnect"):
            raise ValueError("Неизвестное действие.")
        await ws.send_json(
            {"id": 2, "type": "zvuk/account", "action": action, "revision": status["revision"]}
        )
        reply = await ws.receive_json()
        if (
            reply.get("id") != 2
            or not reply.get("success")
            or (reply.get("result") or {}).get("connected") is not (action == "import_sboom")
        ):
            raise ValueError("HA не подтвердил операцию с профилем.")
        return None


async def send(session, url, token, snapshot, revision=None):
    """Send only a personal library snapshot to HA."""
    async with _authenticated(session, url, token) as ws:
        request = {"id": 1, "type": "zvuk/music", "action": "sync_library", "collection": snapshot}
        if revision:
            request["revision"] = revision
        await ws.send_json(request)
        reply = await ws.receive_json()
        if (
            reply.get("id") != 1
            or not reply.get("success")
            or not (reply.get("result") or {}).get("connected")
        ):
            raise ValueError("HA не подтвердил обновление медиатеки.")
        return reply["result"].get("revision")


async def deny_redirect(*args):
    raise ValueError("Перенаправление недопустимо. Укажите конечный адрес HA.")


async def connect(session, url, zvuk_token, ha_token, revision=""):
    """Explicit opt-in. Never replace another binding or follow a redirect with credentials."""
    parts = urlsplit(url)
    scheme = "https" if parts.scheme == "wss" else "http"
    async with session.post(
        f"{scheme}://{parts.netloc}/api/zvuk/account",
        headers={"Authorization": f"Bearer {ha_token}"},
        json={"token": zvuk_token, "revision": revision},
        allow_redirects=False,
    ) as response:
        if response.status == 409:
            raise ValueError("Аккаунт уже привязан. Замените токен в настройках Zvuk.")
        if response.status == 401:
            raise ValueError("Проверьте токен доступа Home Assistant.")
        if response.status == 400:
            raise ValueError("Проверьте токен личного профиля Звука.")
        if response.status != 200:
            raise ValueError(f"Подключение отклонено (HTTP {response.status}).")
        data = await response.json()
        if not isinstance(data, dict) or data.get("connected") is not True:
            raise ValueError("HA не подтвердил подключение.")


async def sync(url, zvuk_token, ha_token, repeat, *, link=False, profile=None):
    trace = aiohttp.TraceConfig()
    trace.on_request_redirect.append(deny_redirect)
    async with (
        aiohttp.ClientSession(headers={"User-Agent": _USER_AGENT}) as music,
        aiohttp.ClientSession(
            trace_configs=[trace], cookie_jar=aiohttp.DummyCookieJar()
        ) as session,
    ):
        if profile in ("import_sboom", "disconnect"):
            async with asyncio.timeout(45):
                await profile_action(session, url, ha_token, profile)
            print(
                "Мой профиль перенесён." if profile == "import_sboom" else "Мой профиль отключён."
            )
            return
        if link or profile == "replace":
            async with asyncio.timeout(35):
                revision = (
                    await profile_action(session, url, ha_token, "replace")
                    if profile == "replace"
                    else ""
                )
                await connect(session, url, zvuk_token, ha_token, revision)
            print("Звук подключён. Библиотека доступна в Звуке.")
            return
        revision = None
        while True:
            async with asyncio.timeout(45):
                snapshot = await fetch(music, zvuk_token)
                revision = await send(session, url, ha_token, snapshot, revision)
                if repeat and not revision:
                    raise ValueError("Эта версия HA не поддерживает повторную синхронизацию.")
            print(
                "Медиатека обновлена.",
                ", ".join(f"{key}={len(ids)}" for key, ids in snapshot.items()),
            )
            if not repeat:
                return
            await asyncio.sleep(repeat * 60)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ha", help="https://ha.example.org")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--every", type=int, default=0, help="Повторять каждые N минут, минимум 15")
    mode.add_argument(
        "--connect", action="store_true", help="Сохранить токен Звука в HA для личных функций"
    )
    mode.add_argument(
        "--import-sboom",
        dest="profile",
        action="store_const",
        const="import_sboom",
        help="Перенести свой профиль из SBoom",
    )
    mode.add_argument(
        "--disconnect",
        dest="profile",
        action="store_const",
        const="disconnect",
        help="Отключить свой профиль",
    )
    mode.add_argument(
        "--replace",
        dest="profile",
        action="store_const",
        const="replace",
        help="Заменить токен своего профиля",
    )
    args = parser.parse_args()
    if args.every and args.every < 15:
        parser.error("Интервал должен быть не меньше 15 минут.")
    if not sys.stdin.isatty():
        parser.error("Запустите из интерактивного терминала.")
    try:
        url = endpoint(args.ha)
        if args.connect or args.profile == "replace":
            print(
                "Токен Звука будет сохранён в HA. Скопируйте token из https://zvuk.com/api/tiny/profile"
            )
        music_token = None
        if args.profile not in ("import_sboom", "disconnect"):
            music_token = getpass.getpass("Личный токен Звука (X-Auth-Token): ").strip()
            if not music_token:
                raise ValueError("Нужен токен Звука.")
        ha_token = getpass.getpass("Токен доступа вашего профиля HA: ")
        if not ha_token:
            raise ValueError("Нужен токен Home Assistant.")
        asyncio.run(
            sync(url, music_token, ha_token, args.every, link=args.connect, profile=args.profile)
        )
    except (ValueError, OSError, aiohttp.ClientError, TimeoutError) as exc:
        # Never echo HTTP response bodies or authentication headers.
        reason = str(exc) if type(exc) is ValueError else type(exc).__name__
        parser.exit(1, f"Синхронизация не завершена. {reason}\n")
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
