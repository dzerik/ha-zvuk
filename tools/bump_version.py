"""Synchronise the integration version in the manifest and the README."""

from __future__ import annotations

import json
import sys
from pathlib import Path


def bump(level: str) -> None:
    """Increment one SemVer component and reset lower components."""
    root = Path(__file__).resolve().parents[1]
    manifest = root / "custom_components/zvuk/manifest.json"
    readme = root / "README.md"
    current = json.loads(manifest.read_text())["version"]
    index = ("major", "minor", "patch").index(level)
    numbers = [int(value) for value in current.split(".")]
    numbers[index] += 1
    numbers[index + 1 :] = [0] * (2 - index)
    version = ".".join(map(str, numbers))
    for path in (manifest, readme):
        if path.read_text().count(current) != 1:
            raise ValueError(f"Проверьте версию в {path}")
    for path in (manifest, readme):
        path.write_text(path.read_text().replace(current, version))
    print(version)


if __name__ == "__main__":
    bump(sys.argv[1])
