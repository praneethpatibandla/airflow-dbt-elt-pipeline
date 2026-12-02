"""Entry points the Airflow tasks call: one function per task.

The DAG file stays a thin description of *what runs when*; everything a
task actually does is here, in plain Python that the tests can call
without Airflow.

The two tasks must work on the *same* date window. If each task worked out
"yesterday" on its own, an extract that runs at 23:59 and a load that runs
(or is retried) after midnight would pick different days. So the extract
decides the window once and returns it, Airflow passes that small dict to
the load task (through XCom), and the load uses exactly that window.

    window = run_extract()      # {"start_date": "2026-11-30", "end_date": "2026-11-30"}
    rows = run_load(window)
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Mapping
from datetime import date
from typing import Any

from weather_elt.config import ConfigError, Settings
from weather_elt.extract import extract
from weather_elt.load import load

log = logging.getLogger(__name__)

# What the extract task hands to the load task. Plain strings, because
# Airflow stores task return values (XComs) as JSON in its database.
Window = dict[str, str]


def window_of(settings: Settings) -> Window:
    return {
        "start_date": settings.start_date.isoformat(),
        "end_date": settings.end_date.isoformat(),
    }


def settings_for_window(
    window: Mapping[str, str],
    env: Mapping[str, str] | None = None,
    today: date | None = None,
) -> Settings:
    """Settings from the environment, but with the date window fixed to `window`."""
    try:
        start, end = window["start_date"], window["end_date"]
    except (KeyError, TypeError) as exc:
        raise ConfigError(f"window must have start_date and end_date, got {window!r}") from exc
    merged = dict(os.environ if env is None else env)
    merged["WEATHER_START_DATE"] = start
    merged["WEATHER_END_DATE"] = end
    # from_env validates the dates again (format, order, complete days only).
    return Settings.from_env(merged, today=today)


def run_extract(
    env: Mapping[str, str] | None = None,
    today: date | None = None,
    client: Any | None = None,
) -> Window:
    """Extract task: fetch the configured window and return it for the load task."""
    settings = Settings.from_env(env, today=today)
    paths = extract(settings, client=client)
    log.info("Extract finished: %d file(s) for %s", len(paths), window_of(settings))
    return window_of(settings)


def run_load(
    window: Mapping[str, str],
    env: Mapping[str, str] | None = None,
    today: date | None = None,
    connect: Callable[..., Any] | None = None,
) -> int:
    """Load task: load the landing files of `window` into raw.weather_responses.

    `connect` defaults to `psycopg2.connect`; tests pass a fake.
    """
    settings = settings_for_window(window, env, today=today)
    if connect is None:
        # Imported here so this module (and the DAG file) can be imported
        # without the PostgreSQL driver, e.g. by the unit tests.
        import psycopg2

        connect = psycopg2.connect
    conn = connect(**settings.warehouse.connect_kwargs())
    try:
        return load(settings, conn)
    finally:
        conn.close()
