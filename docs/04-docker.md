# Zoomcamp Module 1: running the project in Docker

## What

| File | Job |
|---|---|
| `Dockerfile` | One image with Python 3.13, the locked dependencies (dbt, DuckDB, Streamlit) and the project code |
| `.dockerignore` | Keeps `.git`, `.venv`, `data/`, `.env`, tests and docs out of the build context |
| `docker-compose.yml` | Two services from that image: `pipeline` (one run) and `dashboard` (port 8501), sharing the `warehouse-data` volume |

## Run it (Windows PowerShell, macOS or Linux; only Docker Desktop needed)

```bash
docker compose build                     # first time: a few minutes
docker compose run --rm pipeline         # ingest -> checks -> dbt build -> freshness
docker compose up dashboard              # open http://localhost:8501, Ctrl+C to stop
docker compose run --rm pipeline python -m pipeline history
docker compose run --rm pipeline python -m pipeline run --backfill 2026-04
docker compose run --rm pipeline bash    # a shell inside the container
docker compose down -v                   # remove containers AND the data volume
```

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

## Limits

- DuckDB allows one writer: stop the dashboard (or let its 5-minute query cache cover the run) while a
  pipeline run is writing, or it may briefly fail to open the file.
- The image is about 1.3 GB, mostly dbt, DuckDB, pandas and Streamlit.
- Not done here: Terraform (skipped on purpose) and the Postgres + pgAdmin setup the 2026 course uses; this
  project's warehouse is DuckDB.
