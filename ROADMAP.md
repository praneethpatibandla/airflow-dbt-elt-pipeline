# Roadmap

The project is built in small steps. Each step is one commit, and each commit
has a matching entry in [`docs/build-log.md`](docs/build-log.md) explaining what
was added and why.

## Phase 1 - Foundations
- [x] 01. Project structure, dependencies and roadmap
- [x] 02. Docker Compose with Airflow and PostgreSQL (warehouse database separate from Airflow's metadata)
- [x] 03. Central configuration: locations, date windows and database settings from environment variables
- [x] 04. Open-Meteo API client with timeouts, retries and response validation
- [x] 05. Extractor that saves raw API responses to a landing folder, one file per location and day

## Phase 2 - Load
- [x] 06. Raw schema in PostgreSQL and a loader that stores responses as JSONB with load metadata
- [x] 07. Idempotent reruns: replace a location and date window in one transaction
- [x] 08. First Airflow DAG: extract then load, once a day

## Phase 3 - dbt staging
- [x] 09. dbt project and connection profile, run inside the Airflow container
- [x] 10. dbt sources with freshness checks on the raw tables
- [x] 11. Staging models: flatten the JSON into typed hourly rows
- [x] 12. Run dbt from the DAG after the load (build, then test)

## Phase 4 - Marts
- [x] 13. Dimensions: dim_location and dim_date
- [x] 14. Incremental fact model: fct_weather_hourly
- [x] 15. Daily summary mart (min / max / mean temperature, total precipitation)
- [x] 16. dbt tests: generic, relationships, accepted values and singular tests
- [x] 17. dbt docs, model descriptions and an exposure for the marts

## Phase 5 - Production readiness
- [x] 18. Backfills with catchup and Airflow data intervals
- [ ] 19. Retries, timeouts and failure alerting callbacks
- [ ] 20. GitHub Actions CI: ruff, pytest, DAG import check and dbt parse
- [ ] 21. Architecture diagram and final README
