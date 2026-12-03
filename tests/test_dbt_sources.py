"""Static checks on the dbt source definition for the raw table.

The raw table is defined twice: as DDL in sql/raw_schema.sql (what the
loader creates) and as a dbt source (what dbt expects). These tests keep the
two in sync without needing dbt or a database.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from weather_elt.load import RAW_SCHEMA_SQL, RAW_TABLE

yaml = pytest.importorskip("yaml")

REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCES_YML = REPO_ROOT / "dbt" / "models" / "staging" / "_open_meteo__sources.yml"

# Hours per freshness period, to compare warn_after with error_after.
_PERIOD_HOURS = {"minute": 1 / 60, "hour": 1, "day": 24}


def ddl_columns(ddl: str, table: str) -> list[str]:
    """Column names of `create table if not exists <table> (...)`, in order."""
    match = re.search(
        rf"create table if not exists {re.escape(table)} \((.*?)\n\);", ddl, flags=re.S
    )
    if match is None:
        raise ValueError(f"no create table statement for {table}")
    columns = []
    for line in match.group(1).splitlines():
        line = line.split("--", 1)[0].strip()  # drop comments
        if line:
            columns.append(line.split()[0])
    return columns


def the_source() -> tuple[dict, dict]:
    """(source, table) for the single raw table dbt reads."""
    sources = yaml.safe_load(SOURCES_YML.read_text(encoding="utf-8"))["sources"]
    assert len(sources) == 1
    source = sources[0]
    assert len(source["tables"]) == 1
    return source, source["tables"][0]


def hours(threshold: dict) -> float:
    return threshold["count"] * _PERIOD_HOURS[threshold["period"]]


def test_ddl_columns_reads_names_and_skips_comments():
    ddl = (
        "create table if not exists raw.t (\n"
        "    -- a comment line\n"
        "    a   text not null,\n"
        "    b   int  default 1  -- trailing comment\n"
        ");\n"
    )
    assert ddl_columns(ddl, "raw.t") == ["a", "b"]


def test_source_points_at_the_table_the_loader_writes():
    source, table = the_source()
    assert f"{source['schema']}.{table['name']}" == RAW_TABLE


def test_source_columns_match_the_ddl():
    ddl = RAW_SCHEMA_SQL.read_text(encoding="utf-8")
    _, table = the_source()
    documented = [column["name"] for column in table["columns"]]
    assert documented == ddl_columns(ddl, RAW_TABLE)


def test_freshness_uses_a_load_timestamp_and_sensible_thresholds():
    source, table = the_source()
    config = source["config"]
    assert config["loaded_at_field"] in [c["name"] for c in table["columns"]]
    warn = hours(config["freshness"]["warn_after"])
    error = hours(config["freshness"]["error_after"])
    # The DAG runs every 24 hours: warn after more than one interval, and
    # only error once the warning has had time to be noticed.
    assert 24 < warn < error
