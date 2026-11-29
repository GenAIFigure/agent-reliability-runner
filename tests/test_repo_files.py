"""Checks on repository files: CI workflows and the image build inputs are pinned."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


# --- review finding 18: workflows run actions pinned by commit -------------------------------

_USES = re.compile(r"^\s*(?:-\s+)?uses:\s*(\S+)(.*)$")
_PINNED = re.compile(r"^[\w.-]+/[\w.-]+@[0-9a-f]{40}$")


def unpinned_actions(text: str) -> list[str]:
    """`uses:` lines of a workflow that do not name a full commit SHA with a version comment."""
    bad = []
    for line in text.splitlines():
        match = _USES.match(line)
        if match and not (_PINNED.match(match.group(1)) and "# v" in match.group(2)):
            bad.append(line.strip())
    return bad


@pytest.mark.parametrize("name", [".github/workflows/ci.yml", "examples/github-actions.yml"])
def test_workflows_pin_actions_and_uv(name: str) -> None:
    text = (ROOT / name).read_text()
    assert unpinned_actions(text) == []
    assert text.count("uses: astral-sh/setup-uv@") == text.count('version: "0.13.0"') >= 1


def test_image_build_inputs_are_pinned() -> None:
    # Review finding 19: the Dockerfile frontend and the isolated project build.
    root = ROOT
    first = (root / "Dockerfile").read_text().splitlines()[0]
    assert re.fullmatch(r"# syntax=docker/dockerfile:1@sha256:[0-9a-f]{64}", first)
    pyproject = (root / "pyproject.toml").read_text()
    assert 'requires = ["hatchling==1.33.0"]' in pyproject
    lock = (root / "uv.lock").read_text()
    assert '{ name = "hatchling", specifier = "==1.33.0" }' in lock
    for name in ("packaging", "pathspec", "pluggy", "tomlkit", "trove-classifiers"):
        assert f'{{ name = "{name}", specifier = "==' in lock, name
