"""Verify the beta to RC to stable transition without touching the checkout."""

import json

import pytest

from tools import bump_version


def test_release_candidate_sequence(tmp_path, monkeypatch):
    monkeypatch.setattr(bump_version, "__file__", str(tmp_path / "tools/bump_version.py"))
    manifest = tmp_path / "custom_components/zvuk/manifest.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_text('{"version": "1.10.0b5"}')
    readme = tmp_path / "README.md"
    readme.write_text("Version 1.10.0b5")
    for action, expected in (("rc", "1.10.0rc1"), ("rc", "1.10.0rc2"), ("release", "1.10.0")):
        bump_version.bump(action)
        if action == "rc":
            with pytest.raises(ValueError, match="beta"):
                bump_version.bump("beta")
        assert json.loads(manifest.read_text())["version"] == expected
        assert readme.read_text() == f"Version {expected}"
