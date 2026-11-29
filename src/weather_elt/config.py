"""Central configuration for the pipeline, read from environment variables.

Everything that differs between the laptop and the Airflow containers
(where the warehouse is, where landing files go) or that a user may want to
change without editing code (which cities, which dates) is read here, in
one place. The rest of the code receives a `Settings` object and never
reads `os.environ` itself, which keeps it easy to test.

Environment variables (all optional):

    WEATHER_LOCATIONS     "name:lat:lon;name:lat:lon"  (default: DEFAULT_LOCATIONS)
    WEATHER_START_DATE    YYYY-MM-DD                   (default: yesterday, in UTC)
    WEATHER_END_DATE      YYYY-MM-DD                   (default: start date)
    WEATHER_LANDING_DIR   folder for raw API responses (default: <repo>/data/landing)
    WAREHOUSE_HOST / _PORT / _DB / _USER / _PASSWORD
                          warehouse connection (default: the Docker warehouse
                          as seen from the laptop, localhost:5433)
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

# Open-Meteo returns at most a few months of hourly data per request; a
# window longer than this is almost certainly a typo (2025 instead of 2026).
MAX_WINDOW_DAYS = 92


class ConfigError(ValueError):
    """A setting is missing or has an invalid value."""


@dataclass(frozen=True)
class Location:
    """A place to fetch weather for. `name` is a slug used in file paths and keys."""

    name: str
    latitude: float
    longitude: float

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[a-z0-9_]+", self.name):
            raise ConfigError(f"location name {self.name!r} must be lowercase letters, digits or _")
        if not -90 <= self.latitude <= 90:
            raise ConfigError(f"{self.name}: latitude {self.latitude} is outside -90..90")
        if not -180 <= self.longitude <= 180:
            raise ConfigError(f"{self.name}: longitude {self.longitude} is outside -180..180")


DEFAULT_LOCATIONS: tuple[Location, ...] = (
    Location("portland", 45.5152, -122.6784),
    Location("seattle", 47.6062, -122.3321),
    Location("new_york", 40.7128, -74.0060),
    Location("london", 51.5072, -0.1276),
    Location("hyderabad", 17.3850, 78.4867),
)


@dataclass(frozen=True)
class WarehouseSettings:
    host: str = "localhost"
    port: int = 5433
    dbname: str = "weather"
    user: str = "weather"
    # repr=False keeps the password out of logs when settings are printed.
    password: str = field(default="weather", repr=False)

    def connect_kwargs(self) -> dict[str, object]:
        """Keyword arguments for `psycopg2.connect(**kwargs)`."""
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.dbname,
            "user": self.user,
            "password": self.password,
        }


@dataclass(frozen=True)
class Settings:
    locations: tuple[Location, ...]
    start_date: date
    end_date: date
    landing_dir: Path
    warehouse: WarehouseSettings

    def dates(self) -> list[date]:
        """Every day in the window, inclusive of both ends."""
        days = (self.end_date - self.start_date).days
        return [self.start_date + timedelta(days=i) for i in range(days + 1)]

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None, today: date | None = None) -> Settings:
        """Build settings from environment variables (or any mapping, for tests)."""
        env = os.environ if env is None else env
        start, end = resolve_date_window(
            _get(env, "WEATHER_START_DATE"),
            _get(env, "WEATHER_END_DATE"),
            # "Today" in UTC, so the laptop and the containers agree on which
            # day is yesterday regardless of their local time zone.
            today=today or datetime.now(timezone.utc).date(),
        )
        locations_text = _get(env, "WEATHER_LOCATIONS")
        landing_dir = _get(env, "WEATHER_LANDING_DIR")
        defaults = WarehouseSettings()
        return cls(
            locations=parse_locations(locations_text) if locations_text else DEFAULT_LOCATIONS,
            start_date=start,
            end_date=end,
            landing_dir=Path(landing_dir) if landing_dir else REPO_ROOT / "data" / "landing",
            warehouse=WarehouseSettings(
                host=_get(env, "WAREHOUSE_HOST") or defaults.host,
                port=_parse_port(_get(env, "WAREHOUSE_PORT"), defaults.port),
                dbname=_get(env, "WAREHOUSE_DB") or defaults.dbname,
                user=_get(env, "WAREHOUSE_USER") or defaults.user,
                password=_get(env, "WAREHOUSE_PASSWORD") or defaults.password,
            ),
        )


def _get(env: Mapping[str, str], key: str) -> str | None:
    # docker compose turns an unset ${VAR:-} into an empty string, so empty
    # and missing must mean the same thing: "use the default".
    value = env.get(key, "").strip()
    return value or None


def _parse_port(text: str | None, default: int) -> int:
    if text is None:
        return default
    if not text.isdigit() or not 0 < int(text) < 65536:
        raise ConfigError(f"WAREHOUSE_PORT must be a port number, got {text!r}")
    return int(text)


def parse_locations(text: str) -> tuple[Location, ...]:
    """Parse "portland:45.52:-122.68;seattle:47.61:-122.33" into Locations."""
    locations = []
    for chunk in text.split(";"):
        if not chunk.strip():
            continue  # allow a trailing ";"
        parts = [p.strip() for p in chunk.split(":")]
        if len(parts) != 3:
            raise ConfigError(f"expected name:latitude:longitude, got {chunk.strip()!r}")
        name, lat, lon = parts
        try:
            latitude, longitude = float(lat), float(lon)
        except ValueError as exc:
            raise ConfigError(f"{name}: latitude and longitude must be numbers") from exc
        locations.append(Location(name, latitude, longitude))

    names = [loc.name for loc in locations]
    if not names:
        raise ConfigError("WEATHER_LOCATIONS is set but lists no locations")
    duplicates = sorted({n for n in names if names.count(n) > 1})
    if duplicates:
        # Names become file paths and table keys, so they must be unique.
        raise ConfigError(f"duplicate location names: {duplicates}")
    return tuple(locations)


def parse_date(text: str, setting: str) -> date:
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise ConfigError(f"{setting} must be YYYY-MM-DD, got {text!r}") from exc


def resolve_date_window(start: str | None, end: str | None, today: date) -> tuple[date, date]:
    """Return the (start, end) dates to extract, both inclusive.

    The default is yesterday only: the last *complete* day. Today's hourly
    data is still changing, so loading it would store a partial day.
    """
    start_date = parse_date(start, "WEATHER_START_DATE") if start else today - timedelta(days=1)
    end_date = parse_date(end, "WEATHER_END_DATE") if end else start_date
    if end_date < start_date:
        raise ConfigError(f"end date {end_date} is before start date {start_date}")
    if end_date >= today:
        raise ConfigError(f"end date {end_date} is not a complete day yet (today is {today})")
    if (end_date - start_date).days + 1 > MAX_WINDOW_DAYS:
        raise ConfigError(f"date window is longer than {MAX_WINDOW_DAYS} days")
    return start_date, end_date
