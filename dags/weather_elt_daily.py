"""
### weather_elt_daily

Once a day: fetch yesterday's hourly weather from Open-Meteo for every
configured location (`extract`), then load the raw responses into
`raw.weather_responses` in the warehouse (`load`).

The tasks only call functions in `src/weather_elt/pipeline.py`; all the
logic, and its tests, live there. The extract returns the date window it
used, and the load receives it, so both tasks always work on the same days.
"""

from __future__ import annotations

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="weather_elt_daily",
    # 06:00 UTC every day. The pipeline loads *yesterday* (UTC), and a few
    # hours after midnight give the source time to finish yesterday's data.
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    # Only the latest run is scheduled for now; running past days
    # (catchup and backfills) is step 18.
    catchup=False,
    # Two runs at once would load the same raw table concurrently.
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
    def extract() -> dict[str, str]:
        from weather_elt.pipeline import run_extract

        # The returned dict is stored as an XCom and passed to `load`.
        return run_extract()

    @task
    def load(window: dict[str, str]) -> int:
        from weather_elt.pipeline import run_load

        return run_load(window)

    # Passing extract's output into load also sets the order: extract >> load.
    load(extract())


weather_elt_daily()
