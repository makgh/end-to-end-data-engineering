# End-to-end data engineering: NYC taxi demand and weather

A complete batch pipeline built on real public data: it ingests NYC taxi trips (Parquet files)
and NYC weather (REST API) into a raw layer, transforms them into a tested DuckDB warehouse with
dbt, runs daily on GitHub Actions with logging, retries and alerts, and serves two analytical
outputs in a Streamlit dashboard.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        TLC["NYC TLC trip records<br/>monthly Parquet over HTTPS"]
        OM["Open-Meteo archive<br/>REST API, JSON"]
        ZONES["Taxi zone + payment lookups<br/>CSV (dbt seeds)"]
    end

    subgraph Ingestion["Ingestion (Python, ingestion/)"]
        TI["taxi.py<br/>download, idempotent load,<br/>schema drift"]
        WI["weather.py<br/>watermark incremental pull,<br/>explicit schema"]
        RC["checks.py<br/>raw data quality, fail fast"]
    end

    subgraph Raw["Raw layer"]
        FILES[("data/raw/<br/>Parquet + JSON files")]
        RAWDB[("DuckDB raw.*<br/>+ raw.load_log")]
    end

    subgraph Warehouse["Warehouse (dbt on DuckDB, warehouse/)"]
        STG["staging<br/>rename, cast"]
        INT["intermediate<br/>clean rules, surrogate key, dedup"]
        FCT["fct_trips (incremental)<br/>dim_zones, dq_trip_quality"]
        MARTS["mart_monthly_zone_revenue (A)<br/>mart_weather_impact (B)"]
    end

    DASH["Streamlit dashboard<br/>dashboard/app.py"]

    TLC --> TI --> FILES
    OM --> WI --> FILES
    TI --> RAWDB
    WI --> RAWDB
    RAWDB --> RC
    RAWDB --> STG --> INT --> FCT --> MARTS --> DASH
    ZONES --> FCT

    subgraph Ops["Automation (pipeline/, GitHub Actions)"]
        CRON["daily cron + manual backfill"]
        RUN["python -m pipeline run<br/>JSON logs, retries, ops.run_log"]
        ALERT["failure → GitHub issue<br/>(+ optional Slack)"]
    end
    CRON --> RUN
    RUN -.orchestrates.-> TI & WI & RC & STG
    RUN -.on failure.-> ALERT
```

| Layer | Tech | Why |
|---|---|---|
| Ingestion | Python 3.11+, `requests`, `uv` | Plain, testable code; retries and timeouts in one HTTP session |
| Storage / warehouse | DuckDB (one file) | Columnar, reads Parquet natively, no server to run or pay for |
| Transformations | dbt Core + dbt-duckdb | SQL models with dependencies, tests, contracts, docs and lineage |
| Orchestration | `pipeline/` runner on GitHub Actions cron | No always-on scheduler host; free for this volume |
| Dashboard | Streamlit + Altair | Python-only, reads the marts directly |

## Key results covered

| KR | Where |
|---|---|
| 1. Ingestion from 2+ source types into a raw layer | `ingestion/`, [docs/01-ingestion.md](docs/01-ingestion.md) |
| 2. Warehouse transforms: cleaning, incremental, dedup, data quality | `warehouse/`, [docs/02-warehouse.md](docs/02-warehouse.md) |
| 3. Scheduled runs, logging, error handling | `pipeline/`, `.github/workflows/pipeline.yml`, [docs/03-automation.md](docs/03-automation.md) |
| 4. Two analytical outputs | `mart_monthly_zone_revenue`, `mart_weather_impact`, `dashboard/app.py` |
| 5. Documentation and demo | this README, `docs/`, [Demo](#demo-an-end-to-end-run) |
| Zoomcamp Module 1: containerisation | `Dockerfile`, `docker-compose.yml`, [docs/04-docker.md](docs/04-docker.md) |

## Setup

Requirements: [uv](https://docs.astral.sh/uv/) (it installs the right Python), `make`, about 2 GB disk.

```bash
git clone https://github.com/makgh/end-to-end-data-engineering.git
cd end-to-end-data-engineering
make setup        # Python deps, dbt, Streamlit into .venv
make test         # 40+ tests, all offline (mocked HTTP, generated sample data)
cp .env.example .env   # optional: override the month window, paths
```

Configuration lives in `config/pipeline.toml` (month window, services, weather location, HTTP
retries). Any value can be overridden with a `PIPELINE_*` environment variable; see `.env.example`.
Nothing in the repo is a secret.

## Run with Docker only

Nothing to install but [Docker Desktop](https://docs.docker.com/desktop/):

```bash
docker compose build
docker compose up -d postgres pgadmin   # Postgres :5432, pgAdmin http://localhost:8080
docker compose run --rm pipeline        # one full run, ending with the marts copied into Postgres
docker compose up dashboard             # http://localhost:8501
```

Details and design notes: [docs/04-docker.md](docs/04-docker.md).

## Demo: an end-to-end run

```bash
make run          # ingest -> raw checks -> dbt build -> freshness (JSON logs)
make history      # one row per step: status, attempts, duration
make dashboard    # http://localhost:8501
```

Show the guarantees:

```bash
make run                                   # second run: loads skipped, dbt incremental adds nothing
make backfill MONTHS="2026-04"             # add a month; fct_trips grows incrementally
make backfill MONTHS="2026-01"             # reload a month: replaced, not duplicated
make dbt-full-refresh                      # rebuild from scratch: same totals
PIPELINE_TAXI_END_MONTH=2026-13 make run   # bad config: fails fast, exit code 1
```

In GitHub: **Actions → pipeline → Run workflow** (optionally with `backfill_months` or
`full_refresh`). Each run shows a step table on its summary page and uploads the DuckDB file as
the `warehouse-duckdb` artifact, so you can download it and open the dashboard locally with
`PIPELINE_DUCKDB_PATH=path/to/warehouse.duckdb make dashboard`.

## Data model

| Model | Grain | Notes |
|---|---|---|
| `raw.yellow_trips`, `raw.green_trips` | one row per source record | plus `_source_file`, `_batch_id`, `_loaded_at` |
| `raw.weather_daily` | location, day | explicit schema, incremental by date watermark |
| `raw.load_log`, `ops.run_log` | one row per load attempt / per step | audit trail |
| `stg_*` (views) | as raw | renamed, typed |
| `int_trips_flagged` | as raw | `trip_id` surrogate key + `rejection_reason` |
| `int_trips_cleaned` | trip | valid rows, deduplicated |
| `fct_trips` (incremental) | trip | zones and payment names joined |
| `dim_zones` | taxi zone | from TLC lookup seed |
| `dq_trip_quality` | source file | raw, rejected per rule, duplicates removed, clean |
| `mart_monthly_zone_revenue` (A) | month, service, pickup zone | trips, revenue, fares, distance, duration, card tip % |
| `mart_daily_demand_weather` | day | daily trips joined to weather |
| `mart_weather_impact` (B) | weather dimension, bucket, weekday/weekend | demand vs baseline, fares, tips |

Browse every model, column and the lineage graph with `make dbt-docs`.

## Data quality rules

- **Raw (fail the run):** each file non-empty, no null pickup times, at most 1% of pickups outside
  the file's month; weather has no duplicate or missing days and plausible temperatures.
- **Cleaning (rows rejected and counted):** missing timestamps, dropoff before pickup, trips over
  24 h, pickup outside the file's month, missing location, distance < 0 or > 200 miles, negative amounts.
- **Dedup:** md5 surrogate key over service, vendor, timestamps, locations, distance and total;
  keep the latest loaded copy.
- **dbt tests:** unique/not-null keys, accepted values, relationships, mart grain, mart totals
  reconcile with `fct_trips`, rejection rate under 10% (warning), unit tests for cleaning and dedup,
  enforced contracts on both analytics marts, source freshness.

## Operations

Runbook, alerting and backfill: [docs/03-automation.md](docs/03-automation.md).

**Cost:** zero. Public data, GitHub Actions free minutes, Actions cache for state.

**Known limits and next steps:**
- State lives in the GitHub Actions cache (evicted after 7 days without a run). Planned: raw layer
  and DuckDB file on S3 with GitHub OIDC; `storage.backend` is already a config switch.
- Reloading a month that shrank leaves its removed trips in `fct_trips` until a full refresh.
- The data window is deliberately small (Jan to Mar 2026 by default); widen it in `config/pipeline.toml`.

## Repository layout

```
config/pipeline.toml     settings (env overridable)
ingestion/               sources -> raw layer, raw checks   (python -m ingestion ...)
warehouse/               dbt project: models, seeds, macros, tests
pipeline/                runner, JSON logging, retries      (python -m pipeline ...)
dashboard/app.py         Streamlit dashboard
Dockerfile, docker-compose.yml   run everything in containers
tests/                   pytest: unit, dbt integration, end-to-end, dashboard
.github/workflows/       ci.yml (tests, live smoke run, Docker run), pipeline.yml (daily schedule)
docs/                    stage-by-stage notes
```

Data: NYC Taxi & Limousine Commission trip records; weather from [Open-Meteo](https://open-meteo.com/) (CC BY 4.0).
