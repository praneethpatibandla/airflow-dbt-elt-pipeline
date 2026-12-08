"""Static checks on the GitHub Actions workflow.

CI only protects the project if it checks the same things we run: the
Airflow version of the Docker image, the pinned ruff, the dbt project.
These tests catch the workflow drifting away from the rest of the repo
(for example the Dockerfile moving to a new Airflow release while CI
keeps testing the DAG with the old one).
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = REPO_ROOT / ".github" / "workflows" / "ci.yml"


def load_workflow() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def job_commands(job: dict) -> str:
    """All `run:` scripts of a job, joined into one string."""
    return "\n".join(step.get("run", "") for step in job["steps"])


def dockerfile_airflow_version() -> str:
    match = re.search(r"^FROM apache/airflow:(\S+)", (REPO_ROOT / "Dockerfile").read_text(), re.MULTILINE)
    assert match, "Dockerfile should start from the official apache/airflow image"
    return match.group(1)


def test_dockerfile_airflow_version_is_found():
    assert re.fullmatch(r"\d+\.\d+\.\d+", dockerfile_airflow_version())


def test_workflow_has_the_four_jobs():
    assert set(load_workflow()["jobs"]) == {"lint", "test", "airflow", "dbt"}


def test_ci_uses_the_airflow_version_of_the_docker_image():
    assert load_workflow()["env"]["AIRFLOW_VERSION"] == dockerfile_airflow_version()


def test_airflow_job_installs_with_constraints_and_forbids_skips():
    job = load_workflow()["jobs"]["airflow"]
    commands = job_commands(job)
    assert "--constraint" in commands
    assert "tests/test_dags.py" in commands
    # Without this, a failed Airflow install would only skip the DAG tests.
    assert job["env"]["WEATHER_ELT_NO_SKIPS"] == "1"


def test_lint_and_test_jobs_use_the_pinned_dev_requirements():
    jobs = load_workflow()["jobs"]
    dev_requirements = (REPO_ROOT / "requirements-dev.txt").read_text(encoding="utf-8")
    assert re.search(r"^ruff==\S+$", dev_requirements, re.MULTILINE), "pin ruff in requirements-dev.txt"
    assert "requirements-dev.txt" in job_commands(jobs["lint"])
    assert "ruff check" in job_commands(jobs["lint"])
    assert "pip install -r requirements-dev.txt" in job_commands(jobs["test"])
    assert "pytest" in job_commands(jobs["test"])


def test_dbt_job_parses_the_project_with_its_own_requirements():
    commands = job_commands(load_workflow()["jobs"]["dbt"])
    assert "pip install -r requirements-dbt.txt" in commands
    assert "dbt parse --project-dir dbt --profiles-dir dbt" in commands
