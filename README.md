# airflow-dbt-elt-pipeline

[![CI](https://github.com/praneethpatibandla/airflow-dbt-elt-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/praneethpatibandla/airflow-dbt-elt-pipeline/actions/workflows/ci.yml)

A batch **ELT** pipeline for weather data, built with **Apache Airflow**,
**PostgreSQL** and **dbt**, all running locally with Docker Compose.

Every day Airflow pulls hourly weather for a list of cities from the free
[Open-Meteo](https://open-meteo.com/) API (no API key needed), loads the raw
JSON into PostgreSQL, and runs dbt to turn it into tested staging models and
analytics marts. No cloud account is needed.

## Highlights

- **ELT with a replayable raw layer:** API responses are stored untouched
  as JSONB with load metadata, and all transformation happens in SQL with
  dbt, so a fixed model is rebuilt from raw without calling the API again.
- **Idempotent at every step:** reruns overwrite landing files, replace the
  loaded window in one transaction, and replace whole location-days in an
  incremental fact table. Loading a day twice never duplicates it.
- **Airflow done properly:** a thin DAG over tested Python functions; each
  run loads the day of its data interval, so catchup and backfills work;
  retries only for transient errors, timeouts on every task, and failure
  alerts to a chat webhook.
- **dbt modelling:** a source with freshness checks, a staging view, a star
  schema (dimensions, an incremental hourly fact, a daily summary by local
  time zone), a seed for reference data, docs and an exposure.
- **Data tests:** unique / not-null keys, relationships, accepted values,
  a custom range test and singular tests that reconcile the facts.
- **Tested and automated:** about 190 unit tests, ruff, and GitHub Actions
  CI that also loads the DAG with real Airflow and parses the dbt project.

## Architecture

```
Open-Meteo API (hourly weather, JSON)
        |
        v   extract   (Python, scheduled by Airflow)
landing files  data/landing/<location>/<date>.json
        |
        v   load      (Python -> PostgreSQL, raw JSONB + load metadata)
raw schema      raw.weather_responses
        |
        v   transform (dbt, SQL inside the database)
staging         stg_weather_hourly     typed, one row per location and hour
marts           dim_location, dim_date, fct_weather_hourly, fct_weather_daily
```

ELT, not ETL: the data is loaded into the warehouse first, exactly as the
API returned it, and transformed there with SQL. If a transformation has a
bug, it can be fixed and re-run from the raw table without calling the API
again.

[docs/architecture.md](docs/architecture.md) has the full diagrams (data
flow, what happens in one daily run including retries and alerts, and the
Docker services) and a reference of every table with its grain and refresh
pattern. [docs/build-log.md](docs/build-log.md) explains, step by step, why
each part is built the way it is.

## Quick start

Needs Docker Desktop (or Docker Engine with Compose v2).

```bash
cp .env.example .env              # Linux: also set AIRFLOW_UID=$(id -u) in .env
mkdir -p logs
docker compose up -d --build      # first build takes a few minutes
docker compose exec airflow-scheduler airflow dags unpause weather_elt_daily
```

Open http://localhost:8080: the DAG catches up on every day since its start
date, one run at a time. Then query the marts:

```bash
docker compose exec warehouse psql -U weather -d weather \
  -c "select * from marts.fct_weather_daily where is_complete_day order by local_date desc limit 10;"
```

The sections below explain each part in detail.

## Project layout

```
dags/             Airflow DAGs (orchestration only, no business logic)
src/weather_elt/  Python extract and load code, imported by the DAGs
dbt/              dbt project: sources, staging models, marts, tests, docs
Dockerfile        Airflow image with dbt installed
sql/              DDL for the raw schema
tests/            unit tests (pytest)
.github/          CI workflow (GitHub Actions)
docs/             architecture diagrams and build log
data/             raw API responses, written at runtime (not committed)
```

## Tech stack

Python 3.10+, Apache Airflow 3, PostgreSQL 16, dbt (dbt-postgres), Docker
Compose, pytest, ruff, GitHub Actions, Mermaid (diagrams).

## Setup

Requires Python 3.10+ for the tests, and Docker Desktop (or Docker Engine
with Compose v2) for running the pipeline.

```bash
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## Start the stack

```bash
cp .env.example .env           # optional on macOS / Windows, defaults work
mkdir -p logs                  # Linux: also set AIRFLOW_UID=$(id -u) in .env
docker compose up -d --build   # --build: (re)build the Airflow image with dbt
docker compose ps              # wait until the services are "healthy"
```

| Service | What it is | From the laptop |
| --- | --- | --- |
| `airflow-apiserver` | Airflow UI and API | http://localhost:8080 (no login, local only) |
| `airflow-scheduler`, `airflow-dag-processor` | schedule and parse DAGs | - |
| `airflow-db` | PostgreSQL for Airflow's own metadata | not exposed |
| `warehouse` | PostgreSQL for the pipeline's data | `localhost:5433`, user / password / db `weather` |

```bash
docker compose exec warehouse psql -U weather -d weather   # SQL shell
docker compose down            # stop (add -v to delete both databases)
```

## Configuration

All settings are environment variables, read in one place:
[`src/weather_elt/config.py`](src/weather_elt/config.py). Everything has a
default, so nothing must be set to get started.

| Variable | Default | Meaning |
| --- | --- | --- |
| `WEATHER_LOCATIONS` | portland, seattle, new_york, london, hyderabad | `name:lat:lon;name:lat:lon` |
| `WEATHER_START_DATE` / `WEATHER_END_DATE` | yesterday (UTC) | inclusive date window, `YYYY-MM-DD` |
| `WEATHER_LANDING_DIR` | `data/landing` | where raw API responses are saved |
| `WAREHOUSE_HOST` / `_PORT` / `_DB` / `_USER` / `_PASSWORD` | `localhost` / `5433` / `weather` / `weather` / `weather` | warehouse connection |
| `ALERT_WEBHOOK_URL` | empty (log only) | chat webhook for failure alerts |

Inside the Airflow containers, `docker-compose.yml` points the warehouse
settings at the `warehouse` service and the landing folder at the mounted
`data/` folder.

```bash
python -c "from weather_elt.config import Settings; print(Settings.from_env())"
```
(run from `src/`, or with `PYTHONPATH=src`)

## Extract raw weather data

The extractor calls Open-Meteo once per location and day and saves each
response, untouched, inside a small metadata envelope:

```
data/landing/<location>/<YYYY-MM-DD>.json
```

```bash
PYTHONPATH=src python -m weather_elt.extract                 # yesterday (UTC)
WEATHER_START_DATE=2026-11-20 WEATHER_END_DATE=2026-11-22 \
  PYTHONPATH=src python -m weather_elt.extract               # a date window
docker compose exec airflow-scheduler python -m weather_elt.extract   # inside Docker
```

Requests time out, temporary failures (429, 5xx, dropped connections) are
retried with backoff, and every response is validated before it is saved
([`open_meteo.py`](src/weather_elt/open_meteo.py)). Re-running for the same
dates replaces the files instead of adding duplicates.

## Load into the warehouse

The loader reads the landing files for the same locations and date window
and inserts one row per location and day into `raw.weather_responses`: the
untouched API response as `jsonb`, plus load metadata (`extracted_at`,
`loaded_at`, `load_id`, `source_file`). It creates the `raw` schema and
table on first use ([`sql/raw_schema.sql`](sql/raw_schema.sql)).

```bash
docker compose up -d warehouse                               # only the database is needed
PYTHONPATH=src python -m weather_elt.load                    # yesterday (UTC)
docker compose exec airflow-scheduler python -m weather_elt.load   # inside Docker
docker compose exec warehouse psql -U weather -d weather \
  -c "select location_name, weather_date, loaded_at from raw.weather_responses;"
```

All files are read and checked before anything is written. Then, in one
transaction, the loader deletes the rows already stored for those
locations and dates and inserts the new ones. So:

- **Reruns are safe.** Loading the same day twice leaves one row per
  location and day, not two (a unique index on `location_name, weather_date`
  enforces it).
- **A failed load changes nothing.** The delete is rolled back together
  with the inserts, so the previous rows stay in place.

```bash
WEATHER_START_DATE=2026-11-20 WEATHER_END_DATE=2026-11-22 \
  PYTHONPATH=src python -m weather_elt.load                  # reload a window
```

## Run it with Airflow

The DAG [`dags/weather_elt_daily.py`](dags/weather_elt_daily.py) runs the
extract, the load and then dbt every day at 06:00 UTC. Each run loads one
UTC day: the one in its data interval, which for a scheduled run is the
day before it fires (see [Backfills](#backfills-and-catchup) below).

```bash
docker compose up -d
docker compose exec airflow-scheduler airflow dags list            # weather_elt_daily
docker compose exec airflow-scheduler airflow dags unpause weather_elt_daily
docker compose exec airflow-scheduler airflow dags trigger weather_elt_daily
```

Or open http://localhost:8080, switch the DAG on, and press the trigger
button. New DAGs start paused, so nothing runs until you switch them on.

Each run has three tasks: `extract >> load >> dbt_build`. The last one runs
`dbt build`, which builds every dbt model (see below) and runs its tests in
dependency order; a failed model or test fails the task, so a red run in the
UI means the data in the marts should not be trusted yet. The dbt output is
in that task's log.

The extract task works out the date window from the run and returns it;
the load task receives that window, so both tasks always work on the same
days, even if the load is retried after midnight. The task code lives in
[`src/weather_elt/pipeline.py`](src/weather_elt/pipeline.py) and
[`src/weather_elt/transform.py`](src/weather_elt/transform.py); the DAG file
only wires it together.

### Backfills and catchup

Every run has a **data interval**, the 24 hours before it fires: the run at
2026-12-02 06:00 covers `[12-01 06:00, 12-02 06:00)` and loads 2026-12-01.
The day comes from the run, not from the clock, so a run for an old day
loads that old day, whenever it executes.

- **Catchup:** the DAG has `catchup=True` and starts on 2026-11-01. When you
  switch it on, Airflow creates a run for every missed day since then and
  works through them oldest first, one at a time (`max_active_runs=1`).
- **Backfill:** to (re)load a range of past days on purpose, create a
  backfill. Runs are named by the time they *fire*, so to load Nov 10 to
  Nov 12, ask for the runs of Nov 11 to Nov 13:

```bash
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id weather_elt_daily --from-date 2026-11-11 --to-date 2026-11-13 \
  --max-active-runs 1 --reprocess-behavior completed --dry-run
# check the listed runs, then run the same command without --dry-run
```

Reruns are safe: the extract overwrites the landing files, the load replaces
those days in the raw table, and dbt's incremental fact picks the reloaded
days up by their new `loaded_at`. To clear and rerun a single day from the
UI: the run -> **Clear**.

Running `python -m weather_elt.extract` / `load` by hand still uses
`WEATHER_START_DATE` / `WEATHER_END_DATE` (default: yesterday).

### Retries, timeouts and alerts

Set in `DEFAULT_ARGS` in the DAG, with the logic in
[`src/weather_elt/failures.py`](src/weather_elt/failures.py):

- **Retries:** a failed task is retried twice, after about 2 and then 4
  minutes. Errors that would fail again in the same way (bad settings, a
  corrupt landing file, a failing dbt test) skip the retries and fail at
  once.
- **Timeouts:** `extract` 15 minutes, `load` 10, `dbt_build` 30. A task
  that runs longer is stopped and counts as failed.
- **Alerts:** when a task has failed for good, an alert with the task, the
  run, the error and a link to the log is written to the task log and, if
  `ALERT_WEBHOOK_URL` is set in `.env`, posted to that webhook (for example
  a Slack incoming webhook). Retries are only logged.

## Transform with dbt

The dbt project is in [`dbt/`](dbt/). dbt is installed in the Airflow image
(in its own virtual environment, see the [`Dockerfile`](Dockerfile)), and
[`dbt/profiles.yml`](dbt/profiles.yml) reads the same `WAREHOUSE_*`
variables as the Python code, so it connects to the warehouse both inside
the containers and from the laptop.

```bash
docker compose exec airflow-scheduler dbt debug     # "All checks passed!"
docker compose exec airflow-scheduler dbt build     # run models and tests
```

Models go to the `staging` and `marts` schemas of the warehouse.

The raw table is declared as a dbt source
([`_open_meteo__sources.yml`](dbt/models/staging/_open_meteo__sources.yml)),
with a freshness check: it warns when the newest load is more than 26 hours
old and errors after 50 hours (the DAG loads once a day).

```bash
docker compose exec airflow-scheduler dbt source freshness
docker compose exec airflow-scheduler dbt test --select source:open_meteo
```

The staging model
[`stg_weather_hourly`](dbt/models/staging/stg_weather_hourly.sql) flattens
each day's JSON arrays into typed rows, one per location and hour (UTC),
with units in the column names (`temperature_c`, `precipitation_mm`, ...):

```bash
docker compose exec airflow-scheduler dbt build --select stg_weather_hourly
docker compose exec warehouse psql -U weather -d weather \
  -c "select * from staging.stg_weather_hourly order by observed_at limit 5;"
```

The marts (schema `marts`) are built on top of staging:

| Model | Grain | Notes |
| --- | --- | --- |
| [`dim_location`](dbt/models/marts/dim_location.sql) | one row per loaded location | coordinates from the latest load; city, country and time zone from the seed [`dbt/seeds/locations.csv`](dbt/seeds/locations.csv) |
| [`dim_date`](dbt/models/marts/dim_date.sql) | one row per calendar day | generated from `dim_date_start` to `dim_date_end` in [`dbt_project.yml`](dbt/dbt_project.yml) |
| [`fct_weather_hourly`](dbt/models/marts/fct_weather_hourly.sql) | one row per location and hour (UTC) | incremental: each run only processes newly loaded raw rows |
| [`fct_weather_daily`](dbt/models/marts/fct_weather_daily.sql) | one row per location and local day | min / max / mean temperature, total precipitation, max wind; `is_complete_day` flags partial days |

When you add a city to `WEATHER_LOCATIONS`, also add a row for it to
`dbt/seeds/locations.csv` (it still appears in `dim_location` without one,
just with no country or time zone). `dbt build` loads the seed into
`reference.locations` before building the models.

```bash
docker compose exec airflow-scheduler dbt build --select +dim_location dim_date
docker compose exec warehouse psql -U weather -d weather -c "select * from marts.dim_location;"
```

`fct_weather_hourly` is an incremental model: after the first build, each
run reads only raw rows loaded since the last one (plus a 3 hour lookback)
and replaces those location-days. If you change its SQL, rebuild it from
scratch so old rows get the new logic:

```bash
docker compose exec airflow-scheduler dbt build --full-refresh --select fct_weather_hourly
```

`fct_weather_daily` groups hours by the *local* day of each location (time
zone from the seed). The pipeline loads UTC days, so the first and last
local days of what is loaded only have some of their hours; filter on
`is_complete_day` for figures you can trust:

```bash
docker compose exec warehouse psql -U weather -d weather -c "
  select l.city, d.local_date, d.min_temperature_c, d.max_temperature_c,
         d.mean_temperature_c, d.total_precipitation_mm
  from marts.fct_weather_daily d join marts.dim_location l using (location_key)
  where d.is_complete_day order by d.local_date, l.city;"
```

### Data tests

`dbt build` runs every test right after the model it checks, and skips
everything downstream of a failure:

- **Keys:** `unique` and `not_null` on every primary key, and a
  `relationships` test from each fact key (`location_key`, `date_key`) to
  its dimension.
- **Values:** `accepted_values` (WMO weather codes, ISO weekdays, 23 / 24 /
  25 hour days) and a custom generic test,
  [`accepted_range`](dbt/tests/generic/accepted_range.sql) (temperature,
  humidity, precipitation, wind).
- **Singular tests** in [`dbt/tests/`](dbt/tests/): every raw day flattens
  into 24 UTC hours, daily min <= mean <= max, and the daily fact's hours
  add up to the hourly fact's rows.

A location missing from the seed only *warns* (`dim_location.timezone`).

```bash
docker compose exec airflow-scheduler dbt test                        # all tests
docker compose exec airflow-scheduler dbt test --select fct_weather_daily
docker compose exec airflow-scheduler dbt test --select test_type:singular
docker compose exec airflow-scheduler dbt test --store-failures       # keep the failing rows
```

### Documentation and lineage

Every model, source, seed and column has a description in the YAML files
next to the models (longer, shared ones in
[`dbt/models/docs.md`](dbt/models/docs.md)). Generate the docs site with
the lineage graph:

```bash
docker compose exec airflow-scheduler dbt docs generate --static
# then open dbt/target/static_index.html in a browser (one self-contained file)
```

The descriptions are also written into PostgreSQL as comments
(`persist_docs`), so `\d+ marts.fct_weather_daily` in psql shows them.

The exposure [`daily_weather_report`](dbt/models/exposures.yml) records
who uses the marts: the query in
[`dbt/analyses/daily_weather_report.sql`](dbt/analyses/daily_weather_report.sql)
(the last 14 complete days per city). Build exactly what it needs, and get
runnable SQL for it, with:

```bash
docker compose exec airflow-scheduler dbt build --select +exposure:daily_weather_report
docker compose exec airflow-scheduler dbt compile --select daily_weather_report
# compiled SQL: dbt/target/compiled/weather_elt/analyses/daily_weather_report.sql
```

To run dbt on the laptop instead (against `localhost:5433`):

```bash
python -m venv .venv-dbt && .venv-dbt/bin/pip install -r requirements-dbt.txt
cd dbt && DBT_PROFILES_DIR=. ../.venv-dbt/bin/dbt debug
```

## Run the tests

```bash
pip install -r requirements-dev.txt   # adds ruff and PyYAML
ruff check .                          # lint
pytest -q                             # unit tests (Airflow tests skip without Airflow)
```

GitHub Actions ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs
on every push to `main` and every pull request, with no Docker or database:

| Job | What it checks |
| --- | --- |
| `lint` | `ruff check .` |
| `test` | `pytest` on Python 3.10 and 3.12 |
| `airflow` | installs the Airflow version from the `Dockerfile` and loads the DAG (import errors, task order, schedule, retries) |
| `dbt` | `dbt parse`: every model, ref, source, test and YAML file compiles |

## Taking it to the cloud

Everything runs on a laptop, but each piece has a managed equivalent, and
the code would not change much:

| Here | On Azure |
| --- | --- |
| Airflow in Docker Compose | a managed Airflow service (for example Apache Airflow jobs in Microsoft Fabric), or Airflow on AKS |
| `warehouse` PostgreSQL | Azure Database for PostgreSQL, or a warehouse such as Azure Synapse / Databricks SQL (dbt adapters exist for both) |
| `data/landing/` folder | Azure Data Lake Storage Gen2 container |
| `.env` secrets | Azure Key Vault, read through an Airflow secrets backend |
| chat webhook alerts | Teams / Slack webhook, or Azure Monitor alerts |
