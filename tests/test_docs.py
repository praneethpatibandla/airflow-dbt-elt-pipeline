"""Checks that keep the documentation in step with the code.

Docs go stale quietly: a file is renamed and a link breaks, or a model is
added and never documented. These are plain text checks; they need no
Docker, Airflow or dbt.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = REPO_ROOT / "dbt"
ARCHITECTURE = REPO_ROOT / "docs" / "architecture.md"
DOC_FILES = [REPO_ROOT / "README.md", REPO_ROOT / "ROADMAP.md", *sorted((REPO_ROOT / "docs").glob("*.md"))]

# [text](target) in Markdown. Images use the same syntax after a "!".
_LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")
# The name of a top-level service in docker-compose.yml: two spaces, a name, ":".
_SERVICE = re.compile(r"^  ([a-z][a-z0-9-]*):\s*$", re.MULTILINE)


def relative_links(markdown: str) -> list[str]:
    """Return link targets that point inside the repository.

    Web links and in-page anchors (#section) are skipped, and an anchor
    after a file name is dropped: `docs/build-log.md#20` -> the file.
    """
    targets = []
    for target in _LINK.findall(markdown):
        if re.match(r"^[a-z]+:", target) or target.startswith("#"):
            continue
        targets.append(target.split("#", 1)[0])
    return targets


def compose_services(text: str) -> list[str]:
    """Service names from docker-compose.yml, read without a YAML parser."""
    services = text.split("\nservices:\n", 1)[1].split("\nvolumes:\n", 1)[0]
    return _SERVICE.findall(services)


def test_relative_links_skips_web_links_and_anchors():
    text = "[a](docs/x.md) [b](https://example.org) [c](#top) [d](build-log.md#20-ci) ![e](img/arch.png)"
    assert relative_links(text) == ["docs/x.md", "build-log.md", "img/arch.png"]


def test_compose_services_reads_top_level_names_only():
    text = "x-common: &c\n  a: 1\nservices:\n  db:\n    image: postgres\n  web-ui:\n    ports: []\nvolumes:\n  data:\n"
    assert compose_services(text) == ["db", "web-ui"]


@pytest.mark.parametrize("doc", DOC_FILES, ids=lambda p: p.name)
def test_relative_links_point_at_existing_files(doc: Path):
    missing = [t for t in relative_links(doc.read_text(encoding="utf-8")) if not (doc.parent / t).exists()]
    assert not missing, f"{doc.name} links to missing files: {missing}"


def test_architecture_documents_every_table():
    text = ARCHITECTURE.read_text(encoding="utf-8")
    models = [p.stem for p in (DBT_DIR / "models").rglob("*.sql")]
    seeds = [f"reference.{p.stem}" for p in (DBT_DIR / "seeds").glob("*.csv")]
    tables = ["raw.weather_responses", *models, *seeds]
    assert models, "no dbt models found; has the project moved?"
    undocumented = sorted(t for t in tables if t not in text)
    assert not undocumented, f"Add these tables to docs/architecture.md: {undocumented}"


def test_architecture_documents_every_docker_service():
    services = compose_services((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    assert "warehouse" in services
    text = ARCHITECTURE.read_text(encoding="utf-8")
    undocumented = [s for s in services if s not in text]
    assert not undocumented, f"Add these services to docs/architecture.md: {undocumented}"


def test_architecture_diagrams_are_mermaid_blocks():
    # GitHub only renders ```mermaid fences; the page should have all three.
    assert ARCHITECTURE.read_text(encoding="utf-8").count("```mermaid") >= 3


def test_readme_is_no_longer_a_work_in_progress():
    roadmap = (REPO_ROOT / "ROADMAP.md").read_text(encoding="utf-8")
    if "- [ ]" not in roadmap:
        assert "work in progress" not in (REPO_ROOT / "README.md").read_text(encoding="utf-8").lower()
