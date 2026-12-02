"""Tests for the task entry points in weather_elt.pipeline (no Airflow needed)."""

from __future__ import annotations

import json
from datetime import date

import pytest

from tests.test_extract import FakeClient
from tests.test_load import FakeConnection
from weather_elt.config import ConfigError
from weather_elt.pipeline import run_extract, run_load, settings_for_window

TODAY = date(2026, 12, 1)


def make_env(tmp_path, **extra: str) -> dict[str, str]:
    return {
        "WEATHER_LOCATIONS": "oslo:59.91:10.75;lima:-12.05:-77.04",
        "WEATHER_LANDING_DIR": str(tmp_path / "landing"),
        **extra,
    }


def test_run_extract_returns_the_window_it_used(tmp_path):
    client = FakeClient()
    window = run_extract(make_env(tmp_path), today=TODAY, client=client)

    assert window == {"start_date": "2026-11-30", "end_date": "2026-11-30"}
    assert sorted(call[0] for call in client.calls) == ["lima", "oslo"]
    # The window must survive Airflow's XCom serialisation (JSON).
    assert json.loads(json.dumps(window)) == window


def test_settings_for_window_overrides_the_environment_dates(tmp_path):
    env = make_env(tmp_path, WEATHER_START_DATE="2026-11-01")
    settings = settings_for_window(
        {"start_date": "2026-11-27", "end_date": "2026-11-28"}, env, today=TODAY
    )
    assert settings.dates() == [date(2026, 11, 27), date(2026, 11, 28)]
    assert [loc.name for loc in settings.locations] == ["oslo", "lima"]


def test_settings_for_window_rejects_a_bad_window(tmp_path):
    with pytest.raises(ConfigError, match="start_date and end_date"):
        settings_for_window({"start_date": "2026-11-27"}, make_env(tmp_path), today=TODAY)
    with pytest.raises(ConfigError, match="YYYY-MM-DD"):
        settings_for_window(
            {"start_date": "27/11/2026", "end_date": "2026-11-27"}, make_env(tmp_path), today=TODAY
        )


def test_load_uses_the_extract_window_even_on_a_later_day(tmp_path):
    env = make_env(tmp_path)
    window = run_extract(env, today=TODAY, client=FakeClient())

    conn = FakeConnection()
    connect_calls = []

    def fake_connect(**kwargs):
        connect_calls.append(kwargs)
        return conn

    closed = []
    conn.close = lambda: closed.append(True)

    # The load runs (or is retried) the next day: "yesterday" has moved on,
    # but the window passed from the extract has not.
    rows = run_load(window, env, today=date(2026, 12, 2), connect=fake_connect)

    assert rows == 2
    assert {params[3] for params in conn.inserts()} == {date(2026, 11, 30)}
    assert connect_calls[0]["host"] == "localhost"
    assert closed == [True]


def test_load_closes_the_connection_when_it_fails(tmp_path):
    env = make_env(tmp_path)
    conn = FakeConnection()
    closed = []
    conn.close = lambda: closed.append(True)

    # No extract ran, so the landing files are missing and the load fails.
    with pytest.raises(Exception, match="run the extract first"):
        run_load(
            {"start_date": "2026-11-30", "end_date": "2026-11-30"},
            env,
            today=TODAY,
            connect=lambda **_: conn,
        )
    assert closed == [True]
