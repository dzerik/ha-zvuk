"""Разбор построчного и пословного текста Звука без обращения к другим источникам."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

# Таймстамп LRC: [MM:SS.cc] или [MM:SS.ccc]. Строка может начинаться с
# НЕСКОЛЬКИХ таймстампов подряд ([00:10.00][01:30.00]Припев) — одна строка
# текста на несколько моментов времени.
_LRC_TS = re.compile(r"\[(\d{1,2}):(\d{2})\.(\d{2,3})\]")
# Word-теги enhanced LRC внутри текста: <MM:SS.cc> — вычищаем.
_LRC_WORD_TAG = re.compile(r"<\d{1,2}:\d{2}\.\d{2,3}>")


@dataclass(slots=True)
class Lyrics:
    """Текст, построчная шкала времени и дополнительная дорожка слов."""

    plain: str | None
    synced: str | None
    instrumental: bool
    source: str
    # Распарсенные timestamps (sec → text); None если sync недоступен
    timeline: list[tuple[float, str]] | None
    yrc: str | None = None


def _split_lrc_line(line: str) -> tuple[list[float], str]:
    """Метки одной строки и остаток, включая разметку отдельных слов."""
    times = []
    end = 0
    while match := _LRC_TS.match(line, end):
        mm, ss, cc = match.groups()
        times.append(int(mm) * 60 + int(ss) + int(cc) / (1000 if len(cc) == 3 else 100))
        end = match.end()
    return times, line[end:].strip()


def _parse_lrc(synced: str) -> list[tuple[float, str]]:
    """Построчная шкала без меток отдельных слов."""
    out: list[tuple[float, str]] = []
    for line in synced.splitlines():
        times, body = _split_lrc_line(line)
        if times:
            text = _LRC_WORD_TAG.sub("", body).strip()
            out.extend((stamp, text) for stamp in times)
    out.sort(key=lambda x: x[0])
    return out


_CLOCK = re.compile(r"(?:[0-9]{1,3}:){0,2}[0-9]{1,6}(?:\.[0-9]{1,9})?(?:ms|s)?")
_YRC_LINE = re.compile(r"\[(\d{1,9}),\d{1,9}\]")
_YRC_WORD = re.compile(r"\((\d{1,9}),(\d{1,9}),\d{1,4}\)")
_MAX_SIZE = 256 * 1024
_MAX_LINES = 1000
_MAX_WORDS = 6000

Line = dict[str, Any]


def _seconds(value: str | None) -> float | None:
    if not value or not _CLOCK.fullmatch(value):
        return None
    if value.endswith("ms"):
        return float(value[:-2]) / 1000
    seconds = 0.0
    for part in value.removesuffix("s").split(":"):
        seconds = seconds * 60 + float(part)
    return seconds


def _word(start: float, end: float, text: str) -> Line:
    return {"start": start, "end": end, "text": text}


def _line(start: float | None, text: str, words: list[Line] | None = None) -> Line:
    return {"start": start, "text": text.strip(), "words": words or []}


def _tagged_lines(synced: str, duration: int | None) -> list[Line]:
    """YRC хранит пары начало/длительность в мс, Enhanced LRC — границы слов."""
    if len(synced) > _MAX_SIZE:
        return []
    rows = []
    for line in synced.splitlines():
        if match := _YRC_LINE.match(line):
            rows.append((int(match[1]) / 1000, line[match.end() :], _YRC_WORD))
        else:
            times, body = _split_lrc_line(line)
            # Метки припева могут повторяться. Не дублируем большие блоки
            # и не применяем абсолютные метки слов к другому времени.
            if len(times) > 1:
                body = _LRC_WORD_TAG.sub("", body)
                if len(times) * len(body) > _MAX_SIZE:
                    return []
            rows.extend((stamp, body, _LRC_WORD_TAG) for stamp in times)
        if len(rows) > _MAX_LINES:
            return []
    rows.sort(key=lambda row: row[0])
    lines = []
    count = 0
    for index, (start, body, pattern) in enumerate(rows):
        matches = list(pattern.finditer(body))
        words = []
        if pattern is _LRC_WORD_TAG and matches and matches[0].start():
            # В Enhanced LRC начало строки может быть меткой первого слова.
            end = _seconds(matches[0][0][1:-1])
            if end and end > start:
                words.append(_word(start, end, body[: matches[0].start()]))
        for i, marker in enumerate(matches):
            following = matches[i + 1] if i + 1 < len(matches) else None
            text = body[marker.end() : following.start() if following else None]
            if not text:
                continue
            if pattern is _YRC_WORD:
                begin = int(marker[1]) / 1000
                end = (int(marker[1]) + int(marker[2])) / 1000
            else:
                begin = _seconds(marker[0][1:-1])
                end = (
                    _seconds(following[0][1:-1])
                    if following
                    else (rows[index + 1][0] if index + 1 < len(rows) else duration)
                )
            if begin is None or end is None or begin >= end:
                words = []
                break
            words.append(_word(begin, end, text))
        text = pattern.sub("", body)
        if text.strip():
            if "".join(w["text"] for w in words).strip() != text.strip():
                words = []
            lines.append(_line(start, text, words))
            count += len(words)
            if count > _MAX_WORDS:
                return []
    return lines


def cached_lines(lyrics: Lyrics | None, duration: int | None) -> list[Line]:
    """Использовать метки слов, если они согласованы с текстом."""
    if not lyrics or lyrics.instrumental:
        return []
    for raw in (lyrics.yrc, lyrics.synced):
        if raw and ("<" in raw or _YRC_WORD.search(raw)):
            tagged = _tagged_lines(raw, duration)
            if any(row["words"] for row in tagged):
                return tagged
    if lyrics.timeline:
        rows = []
        remaining = _MAX_SIZE
        for t, text in lyrics.timeline[:_MAX_LINES]:
            remaining -= len(text)
            if remaining < 0:
                break
            if text.strip():
                rows.append(_line(t, text))
        return rows
    return [
        _line(None, line) for line in (lyrics.plain or "")[:_MAX_SIZE].splitlines() if line.strip()
    ][:_MAX_LINES]
