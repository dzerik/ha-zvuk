"""Synchronise the integration version in the manifest and the README."""

from __future__ import annotations

import json
import sys
from pathlib import Path


def bump(level: str) -> None:
    """Increment a version, advance a beta or release candidate, or finalize it."""
    root = Path(__file__).resolve().parents[1]
    manifest = root / "custom_components/zvuk/manifest.json"
    readme = root / "README.md"
    current = json.loads(manifest.read_text())["version"]
    stable, kind, pre = current.partition("rc" if "rc" in current else "b")
    numbers = [int(value) for value in stable.split(".")]
    if level == "minor-beta":
        version = f"{numbers[0]}.{numbers[1] + 1}.0b1"
    elif level in ("beta", "rc"):
        if kind == "rc" and level == "beta":
            raise ValueError("Cannot go back to beta from a release candidate")
        if not pre:
            numbers[2] += 1
        suffix = "b" if level == "beta" else "rc"
        sequence = int(pre) + 1 if kind == suffix else 1
        version = ".".join(map(str, numbers)) + f"{suffix}{sequence}"
    elif level == "release" and pre:
        version = stable
    else:
        index = ("major", "minor", "patch").index(level)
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
