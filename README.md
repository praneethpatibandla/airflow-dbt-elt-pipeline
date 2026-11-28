# airflow-dbt-elt-pipeline

A batch **ELT** pipeline for weather data, built with **Apache Airflow**,
**PostgreSQL** and **dbt**, all running locally with Docker Compose.

Every day Airflow pulls hourly weather for a list of cities from the free
[Open-Meteo](https://open-meteo.com/) API (no API key needed), loads the raw
JSON into PostgreSQL, and runs dbt to turn it into tested staging models and
analytics marts.

> Work in progress. See [ROADMAP.md](ROADMAP.md) for what is done and what is next.

## What it does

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
marts           dim_location, dim_date, fct_weather_hourly, daily summary
```

ELT, not ETL: the data is loaded into the warehouse first, exactly as the
API returned it, and transformed there with SQL. If a transformation has a
bug, it can be fixed and re-run from the raw table without calling the API
again.

## Project layout

```
dags/             Airflow DAGs (orchestration only, no business logic)
src/weather_elt/  Python extract and load code, imported by the DAGs
dbt/              dbt project: sources, staging models, marts, tests
sql/              DDL for the raw schema
tests/            unit tests (pytest)
docs/             build log and design notes
data/             raw API responses, written at runtime (not committed)
```

## Tech stack

Python, Apache Airflow, PostgreSQL, dbt (dbt-postgres), Docker Compose,
pytest, GitHub Actions.

## Setup

Requires Python 3.10+ for the tests, and Docker Desktop (or Docker Engine
with Compose) for running the pipeline, which is added in step 02.

```bash
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## Run the tests

```bash
pytest -q
```
