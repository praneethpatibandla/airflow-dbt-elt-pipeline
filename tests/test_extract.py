"""Tests for the extractor. A fake client replaces the API."""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from weather_elt.config import Location, Settings, WarehouseSettings
from weather_elt.extract import extract, landing_path, write_json_atomic
from weather_elt.open_meteo import FORECAST_URL, OpenMeteoClient, OpenMeteoError

NOW = datetime(2026, 11, 28, 6, 0, tzinfo=timezone.utc)
OSLO = Location("oslo", 59.91, 10.75)
LIMA = Location("lima", -12.05, -77.04)


class FakeClient(OpenMeteoClient):
    """Uses the real build_params, but returns canned data instead of calling the API."""

    def __init__(self, fail_on: tuple[str, date] | None = None) -> None:
        super().__init__(session=object())  # the session is never used
        self.fail_on = fail_on
        self.calls: list[tuple[str, date, date]] = []

    def fetch_hourly(self, location, start, end):
        self.calls.append((location.name, start, end))
        if (location.name, start) == self.fail_on:
            raise OpenMeteoError(f"{location.name}: HTTP 503")
        return {"hourly": {"time": [f"{start}T00:00"]}, "requested_for": location.name}


def make_settings(tmp_path: Path, start: date, end: date) -> Settings:
    return Settings(
        locations=(OSLO, LIMA),
        start_date=start,
        end_date=end,
        landing_dir=tmp_path / "landing",
        warehouse=WarehouseSettings(),
    )


def test_landing_path():
    path = landing_path(Path("/data/landing"), "oslo", date(2026, 11, 27))
    assert path == Path("/data/landing/oslo/2026-11-27.json")


def test_one_file_per_location_and_day(tmp_path):
    settings = make_settings(tmp_path, date(2026, 11, 26), date(2026, 11, 27))
    client = FakeClient()
    paths = extract(settings, client=client, now=NOW)

    landing = tmp_path / "landing"
    assert sorted(p.relative_to(landing).as_posix() for p in paths) == [
        "lima/2026-11-26.json",
        "lima/2026-11-27.json",
        "oslo/2026-11-26.json",
        "oslo/2026-11-27.json",
    ]
    # One request per location and day, each for a single day.
    assert len(client.calls) == 4
    assert all(start == end for _, start, end in client.calls)


def test_file_wraps_untouched_response_with_metadata(tmp_path):
    day = date(2026, 11, 27)
    extract(make_settings(tmp_path, day, day), client=FakeClient(), now=NOW)

    record = json.loads((tmp_path / "landing" / "oslo" / "2026-11-27.json").read_text("utf-8"))
    assert record["location"] == {"name": "oslo", "latitude": 59.91, "longitude": 10.75}
    assert record["date"] == "2026-11-27"
    assert record["extracted_at"] == "2026-11-28T06:00:00+00:00"
    assert record["source"]["url"] == FORECAST_URL
    assert record["source"]["params"]["start_date"] == "2026-11-27"
    assert record["source"]["params"]["timezone"] == "UTC"
    assert record["response"] == {
        "hourly": {"time": ["2026-11-27T00:00"]},
        "requested_for": "oslo",
    }


def test_rerun_replaces_files_instead_of_duplicating(tmp_path):
    day = date(2026, 11, 27)
    settings = make_settings(tmp_path, day, day)
    extract(settings, client=FakeClient(), now=NOW)
    later = datetime(2026, 11, 28, 9, 0, tzinfo=timezone.utc)
    extract(settings, client=FakeClient(), now=later)

    files = sorted((tmp_path / "landing").rglob("*"))
    assert [p.name for p in files if p.is_file()] == ["2026-11-27.json", "2026-11-27.json"]
    record = json.loads((tmp_path / "landing" / "lima" / "2026-11-27.json").read_text("utf-8"))
    assert record["extracted_at"] == later.isoformat()


def test_api_error_stops_the_extract(tmp_path):
    day = date(2026, 11, 27)
    client = FakeClient(fail_on=("lima", day))
    with pytest.raises(OpenMeteoError, match="lima"):
        extract(make_settings(tmp_path, day, day), client=client, now=NOW)
    # oslo was saved before the failure; lima was not.
    assert (tmp_path / "landing" / "oslo" / "2026-11-27.json").exists()
    assert not (tmp_path / "landing" / "lima").exists()


def test_atomic_write_keeps_old_file_when_writing_fails(tmp_path):
    path = tmp_path / "oslo" / "2026-11-27.json"
    write_json_atomic(path, {"version": 1})

    with pytest.raises(TypeError):
        write_json_atomic(path, {"version": 2, "bad": object()})  # not JSON serialisable

    assert json.loads(path.read_text("utf-8")) == {"version": 1}
    assert [p.name for p in path.parent.iterdir()] == ["2026-11-27.json"]  # no temp files left
