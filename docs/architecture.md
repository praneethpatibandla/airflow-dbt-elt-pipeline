# Architecture

This page shows how data moves through the pipeline, what happens during
one daily run, where each piece runs, and every table the pipeline writes.
The diagrams are written in [Mermaid](https://mermaid.js.org/), which GitHub
renders directly on this page.

## Data flow

```mermaid
flowchart LR
    api["Open-Meteo API<br/>hourly weather, JSON<br/>no API key"]

    subgraph landing["Landing files (data/landing)"]
        files["&lt;location&gt;/&lt;YYYY-MM-DD&gt;.json<br/>response + metadata envelope"]
    end

    subgraph raw["raw (Python loader)"]
        resp[("raw.weather_responses<br/>JSONB, one row per<br/>location and day")]
    end

    subgraph reference["reference (dbt seed)"]
        seed[("reference.locations<br/>city, country, time zone")]
    end

    subgraph staging["staging (dbt views)"]
        stg["stg_weather_hourly<br/>typed, one row per<br/>location and UTC hour"]
    end

    subgraph marts["marts (dbt tables)"]
        dl["dim_location"]
        dd["dim_date<br/>generated calendar"]
        fh["fct_weather_hourly<br/>incremental"]
        fd["fct_weather_daily<br/>local days"]
    end

    report["daily_weather_report<br/>(dbt exposure / analysis)"]

    api -- "extract" --> files
    files -- "load" --> resp
    resp -- "dbt source<br/>+ freshness" --> stg
    stg --> dl
    seed --> dl
    stg --> fh
    fh -. "keys tested<br/>(relationships)" .-> dl
    fh -. "keys tested<br/>(relationships)" .-> dd
    fh --> fd
    dl --> fd
    fd --> report
    dl --> report
    dd --> report
```

Read it left to right. Each arrow is one piece of code:

| Step | Code | What happens |
|------|------|--------------|
| API -> landing | `src/weather_elt/extract.py`, `open_meteo.py` | One request per location and day, with timeouts, retries and response validation. The response is saved untouched, with when and how it was requested, and a rerun overwrites the file. |
| landing -> raw | `src/weather_elt/load.py`, `sql/raw_schema.sql` | Every file is read and checked first, then one transaction deletes the window's old rows and inserts the new ones. A unique index keeps one row per location and day. |
| raw -> staging | `dbt/models/staging/` | The source has freshness checks and tests. The staging view flattens the JSON arrays into typed hourly rows, with units in the column names. |
| staging -> marts | `dbt/models/marts/` | Dimensions with surrogate keys, an incremental hourly fact (delete+insert per location-day), and a daily summary by local day. |
| every model | `dbt/models/**/*.yml`, `dbt/tests/` | Keys, relationships, accepted values and ranges, and singular tests. `dbt build` runs each test right after its model and skips everything downstream of a failure. |

## One daily run

```mermaid
flowchart TD
    sched["Scheduler: 06:00 UTC<br/>data interval = the previous UTC day"]
    ex["extract<br/>window from the data interval<br/>timeout 15 min"]
    ld["load<br/>same window, received from extract (XCom)<br/>timeout 10 min"]
    db["dbt_build<br/>dbt build: seed, models, tests<br/>timeout 30 min"]
    ok(["run succeeded:<br/>marts are up to date and tested"])

    retry{"transient error?<br/>network, 5xx, database down"}
    wait["retry after ~2, then ~4 min<br/>(retry callback: log only)"]
    alert["failure callback:<br/>alert in the task log<br/>+ ALERT_WEBHOOK_URL if set"]

    sched --> ex --> ld --> db --> ok
    ex -. fails .-> retry
    ld -. fails .-> retry
    db -. fails .-> retry
    retry -- "yes, retries left" --> wait
    retry -- "no: bad config, corrupt file,<br/>failing dbt test, or out of retries" --> alert
```

- **Which day:** every run loads the UTC day of its data interval, not
  "yesterday" by the clock, so catchup runs and backfills load their own
  day (`src/weather_elt/pipeline.py`, `window_from_interval`).
- **Order and history:** `max_active_runs=1` and `catchup=True`: missed
  days since the start date run one at a time, oldest first.
- **Reruns are safe at every step:** the extract overwrites files, the
  load replaces the window in one transaction, and the hourly fact
  replaces whole location-days. Retries and backfills rely on this.
- **Failures:** the decision "retry or fail now" is in
  `src/weather_elt/failures.py`; the DAG file only wires it in.

## Where it runs

```mermaid
flowchart LR
    subgraph laptop["Laptop: docker compose up"]
        subgraph airflow["Airflow 3 (image: apache/airflow + dbt venv)"]
            apiserver["airflow-apiserver<br/>UI on :8080"]
            scheduler["airflow-scheduler<br/>LocalExecutor runs the tasks"]
            processor["airflow-dag-processor<br/>parses dags/"]
            init["airflow-init<br/>one-off: migrate metadata DB"]
        end
        airflowdb[("airflow-db<br/>PostgreSQL 16<br/>Airflow metadata only")]
        warehouse[("warehouse<br/>PostgreSQL 16<br/>raw, reference, staging, marts<br/>localhost:5433")]
        mounts["mounted folders:<br/>dags/ src/ sql/ dbt/ data/ logs/"]
    end

    meteo["Open-Meteo API"]
    hook["chat webhook<br/>(optional)"]
    gh["GitHub Actions CI<br/>ruff, pytest, DAG import, dbt parse"]

    scheduler --> airflowdb
    apiserver --> airflowdb
    processor --> airflowdb
    init --> airflowdb
    scheduler -- "extract" --> meteo
    scheduler -- "load, dbt build" --> warehouse
    scheduler -. "alerts" .-> hook
    mounts --- airflow
```

- **Two databases on purpose.** `airflow-db` holds Airflow's own state
  (runs, task instances); `warehouse` holds the data. Resetting one never
  touches the other, and the warehouse could be swapped for a cloud
  database (for example Azure Database for PostgreSQL) without moving
  Airflow.
- **Code is mounted, not baked in.** The image only adds dbt (in its own
  virtual environment) to the official Airflow image; DAGs, Python code
  and the dbt project come from the repository folders, so an edit is
  picked up without rebuilding.
- **CI needs none of this:** it checks the code, the DAG and the dbt
  project on GitHub's runners without Docker or a database
  ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml)).

## Table reference

All tables live in the `weather` database of the `warehouse` service.

| Table | Built by | Type | Grain | How it is refreshed |
|-------|----------|------|-------|---------------------|
| `raw.weather_responses` | `weather_elt.load` | table | one row per location and day (UTC) | the loaded window is deleted and re-inserted in one transaction |
| `reference.locations` | dbt seed `locations.csv` | table | one row per location | reloaded from the CSV on every `dbt build` |
| `staging.stg_weather_hourly` | dbt | view | one row per location and UTC hour | a view: always reads the current raw rows |
| `marts.dim_location` | dbt | table | one row per loaded location | rebuilt every run |
| `marts.dim_date` | dbt | table | one row per calendar day (2024-2030, set in `dbt_project.yml`) | rebuilt every run |
| `marts.fct_weather_hourly` | dbt | incremental table | one row per location and UTC hour | raw rows loaded since the last build (plus a 3 hour lookback); their location-days are replaced |
| `marts.fct_weather_daily` | dbt | table | one row per location and local day | rebuilt every run; `is_complete_day` flags partial days |

Keys: `location_key` and `date_key` in the facts point at `dim_location`
and `dim_date` (tested with `relationships`). Every table and column has a
description in the dbt YAML files, also stored as PostgreSQL comments, and
`dbt docs generate` draws the full lineage graph.
