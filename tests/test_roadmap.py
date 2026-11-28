"""Checks on ROADMAP.md and the build log.

The roadmap drives the build: one numbered step per commit, ticked in
order, each explained in docs/build-log.md. These tests keep the two files
consistent as steps are added.
"""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
ROADMAP = REPO_ROOT / "ROADMAP.md"
BUILD_LOG = REPO_ROOT / "docs" / "build-log.md"

# "- [x] 01. Project structure, ..." -> ("x", "01", "Project structure, ...")
_ITEM = re.compile(r"^- \[( |x)\] (\d{2})\. (.+)$", re.MULTILINE)


def roadmap_items(text: str) -> list[tuple[bool, int, str]]:
    """Return (done, number, title) for every roadmap line."""
    return [(mark == "x", int(num), title) for mark, num, title in _ITEM.findall(text)]


def test_roadmap_items_parses_ticked_and_open_items():
    text = "## Phase 1\n- [x] 01. First step\n- [ ] 02. Second step\nnot an item\n"
    assert roadmap_items(text) == [(True, 1, "First step"), (False, 2, "Second step")]


def test_items_are_numbered_without_gaps():
    numbers = [num for _, num, _ in roadmap_items(ROADMAP.read_text(encoding="utf-8"))]
    assert numbers == list(range(1, len(numbers) + 1))


def test_items_are_completed_in_order():
    # Once an open item appears, nothing after it may be ticked.
    done = [is_done for is_done, _, _ in roadmap_items(ROADMAP.read_text(encoding="utf-8"))]
    first_open = done.index(False) if False in done else len(done)
    assert not any(done[first_open:])


def test_every_completed_item_has_a_build_log_entry():
    log = BUILD_LOG.read_text(encoding="utf-8")
    logged = {int(n) for n in re.findall(r"^## (\d{2})\.", log, flags=re.MULTILINE)}
    done = {num for is_done, num, _ in roadmap_items(ROADMAP.read_text(encoding="utf-8")) if is_done}
    assert done and done <= logged
