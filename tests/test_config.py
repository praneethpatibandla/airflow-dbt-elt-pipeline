from datetime import date
from pathlib import Path

import pytest

from weather_elt.config import (
    DEFAULT_LOCATIONS,
    REPO_ROOT,
    ConfigError,
    Location,
    Settings,
    parse_locations,
    resolve_date_window,
)

TODAY = date(2026, 11, 28)


def test_defaults_when_nothing_is_set():
    settings = Settings.from_env({}, today=TODAY)
    assert settings.locations == DEFAULT_LOCATIONS
    assert settings.start_date == settings.end_date == date(2026, 11, 27)
    assert settings.landing_dir == REPO_ROOT / "data" / "landing"
    assert settings.warehouse.host == "localhost"
    assert settings.warehouse.port == 5433


def test_empty_values_mean_default():
    # docker compose passes unset ${VAR:-} as an empty string.
    settings = Settings.from_env({"WEATHER_LOCATIONS": "", "WAREHOUSE_PORT": " "}, today=TODAY)
    assert settings.locations == DEFAULT_LOCATIONS
    assert settings.warehouse.port == 5433


def test_values_from_env():
    env = {
        "WEATHER_LOCATIONS": "oslo:59.91:10.75; lima:-12.05:-77.04;",
        "WEATHER_START_DATE": "2026-11-01",
        "WEATHER_END_DATE": "2026-11-03",
        "WEATHER_LANDING_DIR": "/opt/airflow/data/landing",
        "WAREHOUSE_HOST": "warehouse",
        "WAREHOUSE_PORT": "5432",
        "WAREHOUSE_PASSWORD": "s3cret",
    }
    settings = Settings.from_env(env, today=TODAY)
    assert settings.locations == (Location("oslo", 59.91, 10.75), Location("lima", -12.05, -77.04))
    assert settings.dates() == [date(2026, 11, 1), date(2026, 11, 2), date(2026, 11, 3)]
    assert settings.landing_dir == Path("/opt/airflow/data/landing")
    assert settings.warehouse.connect_kwargs()["host"] == "warehouse"
    assert settings.warehouse.connect_kwargs()["port"] == 5432


def test_password_is_not_in_repr():
    settings = Settings.from_env({"WAREHOUSE_PASSWORD": "s3cret"}, today=TODAY)
    assert "s3cret" not in repr(settings)


@pytest.mark.parametrize(
    "text",
    [
        "portland:45.5",  # missing longitude
        "portland:north:-122.6",  # not a number
        "portland:95:-122.6",  # latitude out of range
        "Portland:45.5:-122.6",  # name is not a slug
        "a:1:1;a:2:2",  # duplicate name
        ";",  # nothing listed
    ],
)
def test_bad_locations_are_rejected(text):
    with pytest.raises(ConfigError):
        parse_locations(text)


def test_bad_port_is_rejected():
    with pytest.raises(ConfigError):
        Settings.from_env({"WAREHOUSE_PORT": "abc"}, today=TODAY)


def test_end_date_defaults_to_start_date():
    assert resolve_date_window("2026-11-10", None, TODAY) == (date(2026, 11, 10), date(2026, 11, 10))


@pytest.mark.parametrize(
    ("start", "end"),
    [
        ("2026-11-10", "2026-11-09"),  # end before start
        ("2026-11-27", "2026-11-28"),  # today is not complete yet
        ("2026-01-01", "2026-11-27"),  # window too long
        ("11/10/2026", None),  # wrong format
    ],
)
def test_bad_date_windows_are_rejected(start, end):
    with pytest.raises(ConfigError):
        resolve_date_window(start, end, TODAY)
