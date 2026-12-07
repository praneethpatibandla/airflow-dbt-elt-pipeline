"""Tests for weather_elt.transform: building and running the dbt command.

dbt itself is never started: a fake Popen plays back canned output and an
exit code, so these run anywhere.
"""

from __future__ import annotations

import logging

import pytest

from weather_elt.transform import DEFAULT_DBT_DIR, DbtError, dbt_command, run_dbt, run_dbt_build


class FakePopen:
    """Stands in for subprocess.Popen: records the call, replays output."""

    def __init__(self, output: list[str], returncode: int):
        self.output = output
        self.returncode = returncode
        self.calls: list[dict] = []

    def __call__(self, args, **kwargs):
        self.calls.append({"args": args, **kwargs})
        self.stdout = iter(line + "\n" for line in self.output)
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def wait(self) -> int:
        return self.returncode


def test_dbt_command_uses_the_container_folders():
    env = {"DBT_PROJECT_DIR": "/opt/airflow/dbt", "DBT_PROFILES_DIR": "/opt/airflow/profiles"}
    assert dbt_command("build", env=env) == [
        "dbt",
        "build",
        "--project-dir",
        "/opt/airflow/dbt",
        "--profiles-dir",
        "/opt/airflow/profiles",
    ]


def test_dbt_command_defaults_to_the_repo_dbt_folder():
    cmd = dbt_command("test", extra_args=["--select", "source:open_meteo"], env={})
    assert cmd == [
        "dbt",
        "test",
        "--project-dir",
        str(DEFAULT_DBT_DIR),
        "--profiles-dir",
        str(DEFAULT_DBT_DIR),
        "--select",
        "source:open_meteo",
    ]


def test_profiles_dir_falls_back_to_the_project_dir():
    cmd = dbt_command(env={"DBT_PROJECT_DIR": "/somewhere/dbt"})
    assert cmd[cmd.index("--profiles-dir") + 1] == "/somewhere/dbt"


def test_run_dbt_returns_and_logs_the_output(caplog):
    popen = FakePopen(["Running with dbt=1.10.6", "Completed successfully"], returncode=0)
    with caplog.at_level(logging.INFO, logger="weather_elt.transform"):
        lines = run_dbt(["dbt", "build"], env={"PATH": "/usr/bin"}, popen=popen)

    assert lines == ["Running with dbt=1.10.6", "Completed successfully"]
    assert "dbt | Completed successfully" in caplog.text


def test_run_dbt_passes_the_environment_without_colors():
    popen = FakePopen([], returncode=0)
    run_dbt(["dbt", "build"], env={"WAREHOUSE_HOST": "warehouse"}, popen=popen)

    (call,) = popen.calls
    assert call["env"]["WAREHOUSE_HOST"] == "warehouse"
    assert call["env"]["DBT_USE_COLORS"] == "false"
    assert call["text"] is True


@pytest.mark.parametrize("returncode", [1, 2])
def test_run_dbt_raises_when_dbt_fails(returncode):
    popen = FakePopen(["Failure in test not_null_stg_weather_hourly_observed_at"], returncode)
    with pytest.raises(DbtError, match=f"exit code {returncode}") as caught:
        run_dbt(["dbt", "build"], env={}, popen=popen)
    # Kept on the exception so the DAG can tell a failed test (1) from a
    # dbt that could not run at all (2); see weather_elt.failures.
    assert caught.value.returncode == returncode


def test_run_dbt_build_runs_dbt_build():
    popen = FakePopen(["Done."], returncode=0)
    run_dbt_build(env={"DBT_PROJECT_DIR": "/opt/airflow/dbt"}, popen=popen)

    (call,) = popen.calls
    assert call["args"][:2] == ["dbt", "build"]
    assert "/opt/airflow/dbt" in call["args"]
