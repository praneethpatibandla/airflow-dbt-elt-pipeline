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
    assert dag.catchup is False
