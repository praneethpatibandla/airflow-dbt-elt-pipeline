"""Checks on the Airflow DAG files.

The first test only reads the file, so it runs anywhere. The second loads
the DAGs with Airflow itself and is skipped when Airflow is not installed
(it is installed in the Docker image, and in CI from step 20).
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
DAG_FILE = DAGS_DIR / "weather_elt_daily.py"

# Modules a DAG file may import at the top level. Anything heavier (the
# pipeline code, requests, psycopg2) belongs inside a task, because the DAG
# processor re-imports every DAG file every few seconds.
ALLOWED_TOP_LEVEL = {"__future__", "pendulum", "airflow", "datetime"}


def top_level_imports(source: str) -> set[str]:
    modules = set()
    for node in ast.parse(source).body:
        if isinstance(node, ast.Import):
            modules.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module.split(".")[0])
    return modules


def test_top_level_imports_ignores_imports_inside_functions():
    source = "import pendulum\ndef f():\n    import psycopg2\n"
    assert top_level_imports(source) == {"pendulum"}


def test_dag_file_keeps_heavy_imports_inside_tasks():
    imports = top_level_imports(DAG_FILE.read_text(encoding="utf-8"))
    assert imports <= ALLOWED_TOP_LEVEL, f"move into a task: {sorted(imports - ALLOWED_TOP_LEVEL)}"


def test_dag_loads_with_extract_then_load_then_dbt():
    pytest.importorskip("airflow")
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    assert bag.import_errors == {}

    dag = bag.get_dag("weather_elt_daily")
    assert dag is not None
    assert set(dag.task_ids) == {"extract", "load", "dbt_build"}
    assert dag.get_task("load").upstream_task_ids == {"extract"}
    assert dag.get_task("dbt_build").upstream_task_ids == {"load"}
    # Step 18: past intervals are caught up, one run at a time.
    assert dag.catchup is True
    assert dag.max_active_runs == 1


def test_scheduled_run_covers_the_previous_utc_day():
    pytest.importorskip("airflow")
    import pendulum
    from airflow.models import DagBag
    from airflow.timetables.base import TimeRestriction

    from weather_elt.pipeline import window_from_interval

    dag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False).get_dag("weather_elt_daily")
    # The first scheduled run: fires at the start_date, covers the day before.
    info = dag.timetable.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=dag.start_date, latest=None, catchup=True),
    )
    assert info.run_after == pendulum.datetime(2026, 11, 2, 6, tz="UTC")
    interval = info.data_interval
    assert window_from_interval(interval.start, interval.end) == {
        "start_date": "2026-11-01",
        "end_date": "2026-11-01",
    }


def test_tasks_have_retries_timeouts_and_alerts():
    pytest.importorskip("airflow")
    from datetime import timedelta

    from airflow.models import DagBag

    dag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False).get_dag("weather_elt_daily")
    for task in dag.tasks:
        assert task.retries == 2, task.task_id
        assert task.execution_timeout is not None, task.task_id
        assert task.on_failure_callback, task.task_id
    assert dag.get_task("dbt_build").execution_timeout == timedelta(minutes=30)
