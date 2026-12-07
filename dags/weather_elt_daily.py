"""
### weather_elt_daily

Once a day: fetch one UTC day of hourly weather from Open-Meteo for every
configured location (`extract`), load the raw responses into
`raw.weather_responses` in the warehouse (`load`), then build and test the
dbt models on top of them (`dbt_build`).

Which day? The one in the run's **data interval**: the run that starts at
06:00 UTC on 2026-12-02 covers [2026-12-01 06:00, 2026-12-02 06:00) and
loads 2026-12-01. Catchup runs and backfills of past days therefore load
their own day, not "yesterday".

The tasks only call functions in `src/weather_elt/pipeline.py`; all the
logic, and its tests, live there. The extract returns the date window it
used, and the load receives it, so both tasks always work on the same days.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task
from airflow.timetables.trigger import CronTriggerTimetable


@dag(
    dag_id="weather_elt_daily",
    # 06:00 UTC every day, a few hours after midnight so the source has
    # finished the previous day. A plain cron string in Airflow 3 gives runs
    # a zero-length data interval (start == end); `interval` makes each run
    # cover the 24 hours before it, which the tasks turn into one UTC day.
    schedule=CronTriggerTimetable("0 6 * * *", timezone="UTC", interval=timedelta(days=1)),
    # The first run covers 2026-11-01 06:00 - 2026-11-02 06:00 (loads Nov 1).
    start_date=pendulum.datetime(2026, 11, 2, 6, tz="UTC"),
    # When the DAG is switched on, create a run for every interval since
    # start_date that has not run yet. Safe because every step is idempotent
    # (a rerun replaces a day instead of duplicating it).
    catchup=True,
    # One run at a time: catchup runs go through oldest first, and two runs
    # never load the same raw table or build dbt concurrently.
    max_active_runs=1,
    tags=["weather", "elt"],
    doc_md=__doc__,
)
def weather_elt_daily():
    # The pipeline code is imported *inside* each task, not at the top of the
    # file. The DAG processor re-parses this file every few seconds, and
    # should only see the cheap DAG structure, not import requests, psycopg2
    # and the rest every time.

    @task
    def extract(data_interval_start=None, data_interval_end=None) -> dict[str, str]:
        # Airflow fills in arguments named after context variables, here the
        # run's data interval.
        from weather_elt.pipeline import run_extract, window_from_interval

        window = None
        if data_interval_start is not None and data_interval_end is not None:
            window = window_from_interval(data_interval_start, data_interval_end)
        # No interval (e.g. a manual run without a logical date): fall back to
        # the configured window, yesterday by default.
        # The returned dict is stored as an XCom and passed to `load`.
        return run_extract(window=window)

    @task
    def load(window: dict[str, str]) -> int:
        from weather_elt.pipeline import run_load

        return run_load(window)

    @task
    def dbt_build() -> None:
        from weather_elt.transform import run_dbt_build

        # `dbt build` runs and tests every model in dependency order; any
        # failed model or test raises, which fails this task (and the run).
        run_dbt_build()

    # Passing extract's output into load also sets the order: extract >> load.
    # dbt_build needs no data from load, only for it to have finished.
    load(extract()) >> dbt_build()


weather_elt_daily()
