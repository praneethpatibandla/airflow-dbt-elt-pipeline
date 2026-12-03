"""Static checks on the staging model stg_weather_hourly.

The model's SQL depends on things defined in Python (which hourly variables
the extractor requests) and on its YAML docs. dbt cannot check either
without a database, so these tests read the files and catch drift early.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from weather_elt.open_meteo import HOURLY_VARIABLES

yaml = pytest.importorskip("yaml")

STAGING_DIR = Path(__file__).resolve().parents[1] / "dbt" / "models" / "staging"
MODEL_SQL = STAGING_DIR / "stg_weather_hourly.sql"
MODELS_YML = STAGING_DIR / "_open_meteo__models.yml"


def sql_without_comments(text: str) -> str:
    """Drop Jinja {# #} blocks and -- line comments, keeping the SQL itself."""
    text = re.sub(r"\{#.*?#\}", "", text, flags=re.S)
    return re.sub(r"--[^\n]*", "", text)


def model_sql() -> str:
    return sql_without_comments(MODEL_SQL.read_text(encoding="utf-8"))


def documented_columns() -> list[str]:
    models = yaml.safe_load(MODELS_YML.read_text(encoding="utf-8"))["models"]
    (model,) = [m for m in models if m["name"] == MODEL_SQL.stem]
    return [column["name"] for column in model["columns"]]


def test_sql_without_comments():
    text = "{# block\ncomment #}select a -- note\nfrom b"
    assert sql_without_comments(text) == "select a \nfrom b"


def test_model_reads_the_raw_table_through_source():
    sql = model_sql()
    assert "{{ source('open_meteo', 'weather_responses') }}" in sql
    # A hard-coded table name would bypass lineage and freshness.
    assert "raw.weather_responses" not in sql


def test_every_requested_variable_is_flattened():
    sql = model_sql()
    picked = set(re.findall(r"hourly -> '([a-z0-9_]+)' ->> idx", sql))
    assert picked == set(HOURLY_VARIABLES)


def test_every_documented_column_is_selected():
    sql = model_sql()
    missing = [c for c in documented_columns() if not re.search(rf"\b{c}\b", sql)]
    assert not missing, f"documented but not in the SQL: {missing}"


def test_key_column_is_tested_for_uniqueness():
    models = yaml.safe_load(MODELS_YML.read_text(encoding="utf-8"))["models"]
    (model,) = [m for m in models if m["name"] == MODEL_SQL.stem]
    key = model["columns"][0]
    assert key["name"] == "weather_hour_id"
    assert {"unique", "not_null"} <= set(key["data_tests"])
