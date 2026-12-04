"""Static checks on the marts (dim_location, dim_date) and the locations seed.

Like tests/test_dbt_staging.py, these read the files instead of running
dbt, and catch drift between the SQL, its YAML docs, dbt_project.yml and the
Python config.
"""

from __future__ import annotations

import csv
import re
from datetime import date
from pathlib import Path

import pytest

from tests.test_dbt_staging import sql_without_comments
from weather_elt.config import DEFAULT_LOCATIONS

yaml = pytest.importorskip("yaml")

DBT_DIR = Path(__file__).resolve().parents[1] / "dbt"
MARTS_DIR = DBT_DIR / "models" / "marts"
MARTS_YML = MARTS_DIR / "_marts__models.yml"
LOCATIONS_SEED = DBT_DIR / "seeds" / "locations.csv"
DIMENSIONS = ["dim_location", "dim_date"]


def model_sql(name: str) -> str:
    return sql_without_comments((MARTS_DIR / f"{name}.sql").read_text(encoding="utf-8"))


def documented_models() -> dict[str, dict]:
    models = yaml.safe_load(MARTS_YML.read_text(encoding="utf-8"))["models"]
    return {model["name"]: model for model in models}


def seed_rows() -> list[dict[str, str]]:
    with LOCATIONS_SEED.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


@pytest.mark.parametrize("name", DIMENSIONS)
def test_marts_read_models_not_raw_tables(name):
    sql = model_sql(name)
    # Marts build on staging (ref), never on the raw JSON (source).
    assert "source(" not in sql
    assert "raw." not in sql


@pytest.mark.parametrize("name", DIMENSIONS)
def test_every_documented_column_is_selected(name):
    sql = model_sql(name)
    columns = [c["name"] for c in documented_models()[name]["columns"]]
    missing = [c for c in columns if not re.search(rf"\bas {c}\b|\.{c},?\n", sql)]
    assert not missing, f"documented but not selected in {name}: {missing}"


@pytest.mark.parametrize("name", DIMENSIONS)
def test_first_column_is_a_tested_key(name):
    key = documented_models()[name]["columns"][0]
    assert key["name"].endswith("_key")
    assert {"unique", "not_null"} <= set(key["data_tests"])


def test_dim_location_uses_staging_and_the_seed():
    sql = model_sql("dim_location")
    assert "{{ ref('stg_weather_hourly') }}" in sql
    assert "{{ ref('locations') }}" in sql
    # A left join keeps locations that are not in the seed yet.
    assert "left join reference" in sql


def test_seed_covers_the_default_locations():
    names = [row["location_name"] for row in seed_rows()]
    assert len(names) == len(set(names))
    assert {loc.name for loc in DEFAULT_LOCATIONS} <= set(names)


def test_seed_values_are_well_formed():
    for row in seed_rows():
        assert re.fullmatch(r"[A-Z]{2}", row["country_code"]), row
        assert row["city"].strip(), row


def test_seed_time_zones_exist():
    zoneinfo = pytest.importorskip("zoneinfo")
    try:
        zoneinfo.ZoneInfo("Europe/London")
    except zoneinfo.ZoneInfoNotFoundError:
        # Windows without the tzdata package has no time zone database.
        pytest.skip("no time zone database on this machine")
    for row in seed_rows():
        zoneinfo.ZoneInfo(row["timezone"])  # raises for a misspelled name


def test_seed_column_types_match_the_csv_header():
    project = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text(encoding="utf-8"))
    types = project["seeds"]["weather_elt"]["locations"]["+column_types"]
    with LOCATIONS_SEED.open(newline="", encoding="utf-8") as f:
        header = next(csv.reader(f))
    assert list(types) == header


def test_dim_date_range_comes_from_project_vars():
    project = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text(encoding="utf-8"))
    start = date.fromisoformat(project["vars"]["dim_date_start"])
    end = date.fromisoformat(project["vars"]["dim_date_end"])
    assert start < end
    sql = model_sql("dim_date")
    assert 'var("dim_date_start")' in sql and 'var("dim_date_end")' in sql
