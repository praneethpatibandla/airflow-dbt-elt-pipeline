"""Tests for the loader. A fake connection records SQL instead of running it."""

from __future__ import annotations

import json
import re
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from weather_elt.config import Location, Settings, WarehouseSettings
from weather_elt.extract import build_record, landing_path, write_json_atomic
from weather_elt.load import (
    DELETE_WINDOW_SQL,
    INSERT_COLUMNS,
    INSERT_SQL,
    RAW_SCHEMA_SQL,
    LandingFileError,
    load,
    parse_landing_record,
    read_landing_files,
    replace_window,
)

OSLO = Location("oslo", 59.91, 10.75)
LIMA = Location("lima", -12.05, -77.04)
DAY = date(2026, 11, 27)
EXTRACTED_AT = datetime(2026, 11, 28, 6, 0, tzinfo=timezone.utc)


class FakeCursor:
    def __init__(self, conn: FakeConnection) -> None:
        self.conn = conn
        self.rowcount = -1

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> None:
        return None

    def execute(self, sql: str, params: tuple | None = None) -> None:
        if self.conn.fail_on and self.conn.fail_on in sql and params:
            raise RuntimeError("simulated database error")
        self.conn.pending.append((sql, params))
        # Pretend the delete found the rows a previous load stored.
        self.rowcount = self.conn.existing_rows if sql.startswith("delete") else 1


class FakeConnection:
    """Mimics the parts of a psycopg2 connection the loader uses."""

    def __init__(self, fail_on: str | None = None, existing_rows: int = 0) -> None:
        self.fail_on = fail_on
        self.existing_rows = existing_rows
        self.pending: list[tuple[str, tuple | None]] = []
        self.committed: list[tuple[str, tuple | None]] = []
        self.rollbacks = 0

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def commit(self) -> None:
        self.committed.extend(self.pending)
        self.pending = []

    def rollback(self) -> None:
        self.pending = []
        self.rollbacks += 1

    def inserts(self) -> list[tuple]:
        return [params for sql, params in self.committed if sql.startswith("insert")]

    def statements(self) -> list[str]:
        return [sql.split()[0] if not sql.startswith("--") else "ddl" for sql, _ in self.committed]


def make_settings(tmp_path: Path, start: date = DAY, end: date = DAY) -> Settings:
    return Settings(
        locations=(OSLO, LIMA),
        start_date=start,
        end_date=end,
        landing_dir=tmp_path / "landing",
        warehouse=WarehouseSettings(),
    )


def write_landing(settings: Settings, location: Location, day: date) -> None:
    record = build_record(
        location,
        day,
        response={"hourly": {"time": [f"{day}T00:00"], "temperature_2m": [1.5]}},
        source_url="https://api.open-meteo.com/v1/forecast",
        params={"start_date": day.isoformat(), "timezone": "UTC"},
        extracted_at=EXTRACTED_AT,
    )
    write_json_atomic(landing_path(settings.landing_dir, location.name, day), record)


def write_all(settings: Settings) -> None:
    for location in settings.locations:
        for day in settings.dates():
            write_landing(settings, location, day)


def test_insert_columns_exist_in_the_ddl():
    ddl = RAW_SCHEMA_SQL.read_text(encoding="utf-8")
    for column in INSERT_COLUMNS:
        assert re.search(rf"^\s+{column}\s", ddl, flags=re.MULTILINE), column
    assert INSERT_SQL.count("%s") == len(INSERT_COLUMNS)


def test_parse_landing_record_reads_the_envelope(tmp_path):
    settings = make_settings(tmp_path)
    write_landing(settings, OSLO, DAY)
    record = json.loads(landing_path(settings.landing_dir, "oslo", DAY).read_text("utf-8"))

    row = parse_landing_record(record, "oslo", DAY, "oslo/2026-11-27.json")
    assert row.location_name == "oslo"
    assert (row.latitude, row.longitude) == (59.91, 10.75)
    assert row.weather_date == DAY
    assert row.extracted_at == EXTRACTED_AT
    assert row.response["hourly"]["temperature_2m"] == [1.5]
    assert row.source_params["timezone"] == "UTC"


def test_file_in_the_wrong_folder_is_rejected(tmp_path):
    settings = make_settings(tmp_path)
    write_landing(settings, OSLO, DAY)
    record = json.loads(landing_path(settings.landing_dir, "oslo", DAY).read_text("utf-8"))
    with pytest.raises(LandingFileError, match="expected lima"):
        parse_landing_record(record, "lima", DAY, "lima/2026-11-27.json")


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r.pop("response"),
        lambda r: r["location"].pop("latitude"),
        lambda r: r.update(date="27/11/2026"),
        lambda r: r.update(extracted_at="2026-11-28T06:00:00"),  # no time zone
        lambda r: r.update(response=[1, 2, 3]),
    ],
)
def test_malformed_envelope_is_rejected(tmp_path, change):
    settings = make_settings(tmp_path)
    write_landing(settings, OSLO, DAY)
    record = json.loads(landing_path(settings.landing_dir, "oslo", DAY).read_text("utf-8"))
    change(record)
    with pytest.raises(LandingFileError):
        parse_landing_record(record, "oslo", DAY, "oslo/2026-11-27.json")


def test_missing_file_stops_before_the_database_is_touched(tmp_path):
    settings = make_settings(tmp_path)
    write_landing(settings, OSLO, DAY)  # lima is missing
    conn = FakeConnection()
    with pytest.raises(LandingFileError, match="lima/2026-11-27.json: not found"):
        load(settings, conn)
    assert conn.committed == [] and conn.pending == []


def test_invalid_json_is_reported_with_the_file_name(tmp_path):
    settings = make_settings(tmp_path)
    write_all(settings)
    landing_path(settings.landing_dir, "lima", DAY).write_text("{not json", encoding="utf-8")
    with pytest.raises(LandingFileError, match="lima/2026-11-27.json: not valid JSON"):
        read_landing_files(settings)


def test_load_inserts_one_row_per_location_and_day(tmp_path):
    settings = make_settings(tmp_path, date(2026, 11, 26), DAY)
    write_all(settings)
    conn = FakeConnection()

    assert load(settings, conn, load_id="run-1") == 4

    # DDL, then one delete for the window, then the inserts: one transaction.
    assert conn.statements() == ["ddl", "delete"] + ["insert"] * 4
    inserts = conn.inserts()
    assert len(inserts) == 4
    by_column = [dict(zip(INSERT_COLUMNS, params, strict=True)) for params in inserts]
    assert {(r["location_name"], r["weather_date"]) for r in by_column} == {
        ("oslo", date(2026, 11, 26)),
        ("oslo", DAY),
        ("lima", date(2026, 11, 26)),
        ("lima", DAY),
    }
    first = by_column[0]
    assert first["load_id"] == "run-1"
    assert first["source_file"] == "oslo/2026-11-26.json"  # relative, not absolute
    assert json.loads(first["response"])["hourly"]["temperature_2m"] == [1.5]
    assert json.loads(first["source_params"])["timezone"] == "UTC"


def test_database_error_rolls_back_the_whole_load(tmp_path):
    settings = make_settings(tmp_path)
    write_all(settings)
    conn = FakeConnection(fail_on="insert")
    with pytest.raises(RuntimeError, match="simulated"):
        load(settings, conn)
    assert conn.rollbacks == 1
    assert conn.committed == []


def test_unique_key_on_location_and_day_in_the_ddl():
    ddl = " ".join(RAW_SCHEMA_SQL.read_text(encoding="utf-8").split())
    assert (
        "create unique index if not exists weather_responses_location_date_key "
        "on raw.weather_responses (location_name, weather_date)"
    ) in ddl


def test_load_deletes_the_whole_window_before_inserting(tmp_path):
    settings = make_settings(tmp_path, date(2026, 11, 25), DAY)
    write_all(settings)
    conn = FakeConnection()
    load(settings, conn)

    deletes = [params for sql, params in conn.committed if sql == DELETE_WINDOW_SQL]
    assert deletes == [(["oslo", "lima"], date(2026, 11, 25), DAY)]


def test_rerun_replaces_rows_instead_of_appending(tmp_path, caplog):
    settings = make_settings(tmp_path)
    write_all(settings)

    first = FakeConnection(existing_rows=0)
    second = FakeConnection(existing_rows=2)  # the rows the first run stored
    with caplog.at_level("INFO", logger="weather_elt.load"):
        assert load(settings, first, load_id="run-1") == 2
        assert load(settings, second, load_id="run-2") == 2

    # Both runs issue the same statements: a rerun is not a special case.
    assert first.statements() == second.statements()
    assert "replaced 0" in caplog.records[0].getMessage()
    assert "replaced 2" in caplog.records[1].getMessage()
    assert {dict(zip(INSERT_COLUMNS, p, strict=True))["load_id"] for p in second.inserts()} == {"run-2"}


def test_failed_rerun_keeps_the_old_rows(tmp_path):
    # The delete and the inserts are rolled back together, so a rerun that
    # fails halfway leaves the previously loaded rows in place.
    settings = make_settings(tmp_path)
    write_all(settings)
    conn = FakeConnection(fail_on="insert", existing_rows=2)
    with pytest.raises(RuntimeError):
        load(settings, conn)
    assert conn.rollbacks == 1
    assert conn.committed == []


def test_rows_outside_the_window_are_refused(tmp_path):
    settings = make_settings(tmp_path)
    write_all(settings)
    rows = read_landing_files(settings)
    conn = FakeConnection()
    with pytest.raises(ValueError, match="outside the load window"):
        replace_window(conn, rows, "run-1", ["oslo"], DAY, DAY)  # lima not covered
    with pytest.raises(ValueError, match="outside the load window"):
        later = date(2026, 11, 28)
        replace_window(conn, rows, "run-1", ["oslo", "lima"], later, later)
    assert conn.committed == [] and conn.pending == []
