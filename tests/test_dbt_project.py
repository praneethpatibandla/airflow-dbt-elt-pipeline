"""Static checks on the dbt project and how the containers run it.

dbt is not needed: these read the YAML files and catch wiring mistakes
(a profile name typo, an environment variable the containers never set, a
password written into a file) before `dbt debug` would.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = REPO_ROOT / "dbt"
PROFILES = DBT_DIR / "profiles.yml"

# env_var('NAME') or env_var('NAME', 'default')
_ENV_VAR = re.compile(r"env_var\(\s*'([A-Z0-9_]+)'")


def load_yaml(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def airflow_environment() -> dict:
    services = load_yaml(REPO_ROOT / "docker-compose.yml")["services"]
    return services["airflow-scheduler"]["environment"]


def test_env_var_pattern():
    text = "host: \"{{ env_var('WAREHOUSE_HOST', 'localhost') }}\"\nx: \"{{ env_var( 'A_B') }}\""
    assert _ENV_VAR.findall(text) == ["WAREHOUSE_HOST", "A_B"]


def test_project_uses_the_profile_defined_in_profiles_yml():
    project = load_yaml(DBT_DIR / "dbt_project.yml")
    profiles = load_yaml(PROFILES)
    assert project["profile"] in profiles
    profile = profiles[project["profile"]]
    assert profile["target"] in profile["outputs"]
    assert profile["outputs"][profile["target"]]["type"] == "postgres"


def test_every_profile_value_comes_from_the_environment():
    output = load_yaml(PROFILES)["weather"]["outputs"]["dev"]
    for key in ("host", "port", "dbname", "user", "password"):
        assert "env_var(" in str(output[key]), f"{key} should be read with env_var()"


def test_containers_set_every_variable_the_profile_reads():
    used = set(_ENV_VAR.findall(PROFILES.read_text(encoding="utf-8")))
    env = airflow_environment()
    assert used, "expected profiles.yml to read environment variables"
    assert used <= set(env), f"not set in docker-compose.yml: {sorted(used - set(env))}"
    # Inside Docker the warehouse is reached by service name and its own port.
    assert env["WAREHOUSE_HOST"] == "warehouse"
    assert env["WAREHOUSE_PORT"] == "5432"


def test_containers_mount_the_dbt_project_where_dbt_looks_for_it():
    services = load_yaml(REPO_ROOT / "docker-compose.yml")["services"]
    scheduler = services["airflow-scheduler"]
    mounts = dict(volume.split(":", 1) for volume in scheduler["volumes"])
    env = scheduler["environment"]
    assert mounts["./dbt"] == env["DBT_PROJECT_DIR"] == env["DBT_PROFILES_DIR"]
    # Every Airflow service runs the image that has dbt installed.
    assert scheduler["build"] == "."


def test_dbt_requirements_are_pinned():
    lines = [
        line.strip()
        for line in (REPO_ROOT / "requirements-dbt.txt").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.startswith("#")
    ]
    assert {line.split("==")[0] for line in lines} >= {"dbt-core", "dbt-postgres"}
    assert all("==" in line for line in lines), lines
