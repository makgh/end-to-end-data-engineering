# Zoomcamp Module 1: running the project in Docker

## What

| File | Job |
|---|---|
| `Dockerfile` | One image with Python 3.13, the locked dependencies (dbt, DuckDB, Streamlit) and the project code |
| `.dockerignore` | Keeps `.git`, `.venv`, `data/`, `.env`, tests and docs out of the build context |
| `docker-compose.yml` | Four services: `pipeline` (one run) and `dashboard` (port 8501) from that image, sharing the `warehouse-data` volume, plus `postgres` (port 5432) and `pgadmin` (port 8080) |
| `pipeline/export_postgres.py` | Last pipeline step: copies the five analytics tables from DuckDB into Postgres schema `analytics` |
| `docker/pgadmin/servers.json` | Pre-registers the Postgres server in pgAdmin, so there is nothing to click through |

## Run it (Windows PowerShell, macOS or Linux; only Docker Desktop needed)

```bash
docker compose build                     # first time: a few minutes
docker compose up -d postgres pgadmin   # database + web UI, in the background
docker compose run --rm pipeline         # ingest -> checks -> dbt build -> freshness -> Postgres export
docker compose up dashboard              # open http://localhost:8501, Ctrl+C to stop
docker compose run --rm pipeline python -m pipeline history
docker compose run --rm pipeline python -m pipeline run --backfill 2026-04
docker compose run --rm pipeline bash    # a shell inside the container
docker compose run --rm pipeline python -m pipeline export-postgres   # re-export only
docker compose exec postgres psql -U pipeline -d warehouse            # SQL shell in Postgres
docker compose down -v                   # remove containers AND both data volumes
```

### Postgres and pgAdmin

Open http://localhost:8080 (pgAdmin, no login in this local mode). The server **warehouse (docker)** is
already listed; its password is `pipeline`. The tables are under
Databases → warehouse → Schemas → analytics → Tables. Try:

```sql
select service_type, pickup_borough, sum(trips) as trips
from analytics.mart_monthly_zone_revenue
group by 1, 2 order by trips desc;
```

The usernames and passwords in `docker-compose.yml` (`pipeline`/`pipeline`, pgAdmin `admin@admin.com`/`admin`)
are local-only demo defaults. Override them in `.env`, never reuse them anywhere real, and do not expose
ports 5432 or 8080 beyond your laptop.

Change the month window without editing files (PowerShell: `$env:PIPELINE_TAXI_END_MONTH="2026-01"`;
bash: `PIPELINE_TAXI_END_MONTH=2026-01 docker compose run --rm pipeline`), or put the values in a `.env`
file next to `docker-compose.yml`, which Compose reads automatically.

## Why it is built this way

- **Multi-stage build.** The build stage installs `uv` and resolves the exact versions in `uv.lock`;
  the runtime stage copies only the finished virtualenv. Build tools never ship.
- **Layer caching.** `pyproject.toml` and `uv.lock` are copied and installed before the code, so a code
  change rebuilds in seconds; only a dependency change reinstalls dbt and Streamlit.
- **Locked dependencies** (`uv sync --locked`): the container gets exactly the versions tested in CI.
- **Non-root user** (uid 10001): a compromised process cannot change the image or the host's files as root.
- **Named volume, not a bind mount.** `warehouse-data` keeps raw files and the DuckDB file between runs, and
  avoids file-permission problems between Windows, macOS and Linux. Containers are disposable; the volume is not.
- **One image, two services.** The pipeline and the dashboard run the same tested code with different commands.
- **Health check.** Compose polls Streamlit's `/_stcore/health`, so `docker compose ps` shows whether the
  dashboard is actually up, not just started.
- **Config by environment.** The same `PIPELINE_*` variables as everywhere else; no secrets in the image.
- **DuckDB stays the warehouse; Postgres is a serving copy.** dbt builds and tests in DuckDB, then the export
  step copies only the finished, tested marts into Postgres, where any SQL client, BI tool or app can read them.
  This mirrors the course's Postgres + pgAdmin setup without moving the transformations.
- **Export is a full replace, in one transaction.** Each table is dropped, recreated and filled with `COPY`
  inside a single transaction, so a rerun never duplicates rows and a failure leaves the old tables untouched.
  The marts are small (about 1,100 rows in total), so a full replace is simpler and safer than an upsert.
- **Optional by design.** The export runs only when `PIPELINE_POSTGRES_DSN` is set. Compose sets it; the GitHub
  Actions schedule does not, so the scheduled run is unchanged.
- **Startup order.** `depends_on: condition: service_healthy` makes the pipeline wait until `pg_isready`
  passes, and the export step retries connection errors 3 times as a second guard.

## Limits

- DuckDB allows one writer: stop the dashboard (or let its 5-minute query cache cover the run) while a
  pipeline run is writing, or it may briefly fail to open the file.
- The image is about 1.3 GB, mostly dbt, DuckDB, pandas and Streamlit.
- Not done here: Terraform (skipped on purpose).
- Postgres receives the marts only, not the 3.7 million raw trips. Loading the raw layer into Postgres, as the
  course's ingestion script does, is possible but would double storage for no analytical gain here.
