"""Static checks on the marts (dimensions, facts) and the locations seed.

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
FACTS = ["fct_weather_hourly", "fct_weather_daily"]


def model_sql(name: str) -> str:
    return sql_without_comments((MARTS_DIR / f"{name}.sql").read_text(encoding="utf-8"))


def documented_models() -> dict[str, dict]:
    models = yaml.safe_load(MARTS_YML.read_text(encoding="utf-8"))["models"]
    return {model["name"]: model for model in models}


def seed_rows() -> list[dict[str, str]]:
    with LOCATIONS_SEED.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


@pytest.mark.parametrize("name", DIMENSIONS + FACTS)
def test_marts_read_models_not_raw_tables(name):
    sql = model_sql(name)
    # Marts build on staging (ref), never on the raw JSON (source).
    assert "source(" not in sql
    assert "raw." not in sql


def is_selected(column: str, sql: str) -> bool:
    """`... as col`, `table.col,` or a bare `col,` on its own line."""
    return bool(re.search(rf"\bas {column}\b|\.{column},?\n|^\s+{column},?$", sql, re.M))


def test_is_selected():
    sql = "select\n    a,\n    t.b,\n    x as c\nfrom t"
    assert all(is_selected(c, sql) for c in "abc")
    assert not is_selected("t", sql)


@pytest.mark.parametrize("name", DIMENSIONS + FACTS)
def test_every_documented_column_is_selected(name):
    sql = model_sql(name)
    columns = [c["name"] for c in documented_models()[name]["columns"]]
    missing = [c for c in columns if not is_selected(c, sql)]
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


# --- fct_weather_hourly ---------------------------------------------------


def fct_config() -> dict[str, str]:
    """The keyword arguments of the model's config(...) block, as raw text."""
    block = re.search(r"config\((.*?)\)\s*\}\}", model_sql("fct_weather_hourly"), re.S)
    assert block, "fct_weather_hourly has no config() block"
    return dict(re.findall(r"(\w+)=(\[[^\]]*\]|'[^']*')", block.group(1)))


def test_fact_is_incremental_with_delete_insert():
    config = fct_config()
    assert config["materialized"] == "'incremental'"
    assert config["incremental_strategy"] == "'delete+insert'"
    assert config["on_schema_change"] == "'fail'"


def test_fact_unique_key_columns_are_selected():
    sql = model_sql("fct_weather_hourly")
    keys = re.findall(r"'(\w+)'", fct_config()["unique_key"])
    assert keys == ["location_key", "date_key"]
    assert all(is_selected(k, sql) for k in keys)


def test_fact_incremental_filter_uses_loaded_at_and_a_lookback():
    sql = model_sql("fct_weather_hourly")
    branch = re.search(r"\{% if is_incremental\(\) %\}(.*?)\{% endif %\}", sql, re.S)
    assert branch, "no is_incremental() filter"
    assert "loaded_at >" in branch.group(1)
    assert "{{ this }}" in branch.group(1)
    assert 'var("fct_weather_hourly_lookback_hours")' in branch.group(1)
    project = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text(encoding="utf-8"))
    assert int(project["vars"]["fct_weather_hourly_lookback_hours"]) > 0


def test_fact_keys_match_the_dimension_keys():
    fact, location, calendar = (model_sql(n) for n in ("fct_weather_hourly", "dim_location", "dim_date"))
    # Same deterministic expressions on both sides, so the join needs no lookup.
    assert "md5(location_name) as location_key" in fact
    assert "md5(latest_coordinates.location_name) as location_key" in location
    assert "to_char(weather_date, 'YYYYMMDD')::integer as date_key" in fact
    assert "to_char(date_day, 'YYYYMMDD')::integer as date_key" in calendar


# --- fct_weather_daily ----------------------------------------------------


def test_daily_summary_builds_on_the_hourly_fact_and_location_time_zone():
    sql = model_sql("fct_weather_daily")
    assert "{{ ref('fct_weather_hourly') }}" in sql
    assert "{{ ref('dim_location') }}" in sql
    # Every location needs a zone, or its hours would vanish from the day.
    assert "coalesce(timezone, 'UTC')" in sql
    assert "at time zone locations.timezone)::date as local_date" in sql


def test_daily_summary_is_one_row_per_location_and_local_day():
    sql = model_sql("fct_weather_daily")
    assert re.search(r"group by location_key, timezone, local_date\b", sql)
    assert "to_char(local_date, 'YYYYMMDD')::integer as date_key" in sql
    # Full rebuild, not incremental (see the comment at the top of the model).
    assert "is_incremental" not in sql


def test_daily_summary_has_the_promised_measures():
    sql = model_sql("fct_weather_daily")
    for expression in (
        "min(temperature_c)",
        "max(temperature_c)",
        "avg(temperature_c)",
        "sum(precipitation_mm)",
    ):
        assert expression in sql


def test_completeness_uses_the_real_length_of_the_local_day():
    sql = model_sql("fct_weather_daily")
    # Not a hard-coded 24: daylight-saving days have 23 or 25 hours.
    assert "hours_with_temperature = expected_hours as is_complete_day" in sql
    assert "= 24" not in sql
