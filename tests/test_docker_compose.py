"""Static checks on docker-compose.yml.

Docker is not needed to run these: they read the file and catch the
mistakes that are easy to make when editing it (a variable used in the
compose file but not documented in .env.example, or the pipeline data
ending up in Airflow's metadata database).
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
COMPOSE = REPO_ROOT / "docker-compose.yml"
ENV_EXAMPLE = REPO_ROOT / ".env.example"

# ${NAME}, ${NAME:-default}, ${NAME:?error}. "$${NAME}" is an escaped dollar
# (evaluated inside the container, not by compose), so it is skipped.
_COMPOSE_VAR = re.compile(r"(?<!\$)\$\{([A-Z0-9_]+)")
_ENV_LINE = re.compile(r"^([A-Z0-9_]+)=", re.MULTILINE)


def compose_variables(text: str) -> set[str]:
    """Names of the variables docker compose interpolates from .env."""
    return set(_COMPOSE_VAR.findall(text))


def test_compose_variables_skips_escaped_dollars():
    text = 'a: ${ONE:-1}\nb: "$${IN_CONTAINER}"\nc: ${TWO}\n'
    assert compose_variables(text) == {"ONE", "TWO"}


def test_every_compose_variable_is_documented_in_env_example():
    used = compose_variables(COMPOSE.read_text(encoding="utf-8"))
    documented = set(_ENV_LINE.findall(ENV_EXAMPLE.read_text(encoding="utf-8")))
    assert used, "expected docker-compose.yml to use variables from .env"
    assert used <= documented, f"missing from .env.example: {sorted(used - documented)}"


def test_warehouse_and_airflow_metadata_are_separate_databases():
    yaml = pytest.importorskip("yaml")
    services = yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))["services"]

    # Two PostgreSQL services, each with its own data volume.
    assert services["airflow-db"]["image"].startswith("postgres:")
    assert services["warehouse"]["image"].startswith("postgres:")
    volumes = {s: services[s]["volumes"][0].split(":")[0] for s in ("airflow-db", "warehouse")}
    assert volumes["airflow-db"] != volumes["warehouse"]

    # Airflow's metadata connection points at airflow-db, and the pipeline
    # code is told to use the warehouse.
    env = services["airflow-scheduler"]["environment"]
    assert "@airflow-db:" in env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]
    assert env["WAREHOUSE_HOST"] == "warehouse"
