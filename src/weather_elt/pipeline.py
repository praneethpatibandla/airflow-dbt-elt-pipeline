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

Under Airflow, the window comes from the run itself: every DAG run has a
*data interval* (the slice of time it is responsible for), and
`window_from_interval` turns it into the UTC days to load. That is what
makes catchup and backfills work: a run for 2026-11-05 loads 2026-11-05's
weather, whenever it actually executes.

    window = window_from_interval(data_interval_start, data_interval_end)
    run_extract(window=window)
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Mapping
from datetime import date, datetime, timedelta, timezone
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


def window_from_interval(start: datetime, end: datetime) -> Window:
    """The UTC days a run's data interval [start, end) is responsible for.

    The days loaded are those from `start`'s date up to, but not including,
    `end`'s date, both taken in UTC. With the DAG's schedule (06:00 UTC,
    one-day intervals) the run that starts at 2026-12-02 06:00 has the
    interval [2026-12-01 06:00, 2026-12-02 06:00) and loads 2026-12-01.
    An interval aligned on midnight, [2026-12-01 00:00, 2026-12-02 00:00),
    loads the same day, so the rule does not depend on the time of day the
    DAG runs at.
    """
    if start.tzinfo is None or end.tzinfo is None:
        # Airflow always passes time zone aware datetimes; a naive one here
        # would silently mean "server local time", so refuse it.
        raise ConfigError("data interval bounds must be time zone aware")
    first = start.astimezone(timezone.utc).date()
    last = end.astimezone(timezone.utc).date() - timedelta(days=1)
    if last < first:
        raise ConfigError(
            f"data interval {start.isoformat()} - {end.isoformat()} does not cover a whole UTC day"
        )
    return {"start_date": first.isoformat(), "end_date": last.isoformat()}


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
    window: Mapping[str, str] | None = None,
) -> Window:
    """Extract task: fetch a window of days and return it for the load task.

    `window` is the run's window (see `window_from_interval`). Without one,
    for example when run by hand, the window comes from the environment
    (WEATHER_START_DATE / WEATHER_END_DATE, default yesterday).
    """
    if window is None:
        settings = Settings.from_env(env, today=today)
    else:
        settings = settings_for_window(window, env, today=today)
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
