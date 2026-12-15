# Stage 1: ingestion into the raw layer (KR1)

## What it does

| Source | Type | Lands in |
|---|---|---|
| NYC TLC yellow and green trip records | Monthly Parquet files over HTTPS | `data/raw/taxi/<service>/*.parquet` and DuckDB `raw.<service>_trips` |
| Open-Meteo historical weather (NYC) | REST API returning JSON | `data/raw/weather/<location>/*.json` and DuckDB `raw.weather_daily` |

Every raw row carries lineage columns: `_source_file`, `_batch_id`, `_loaded_at`.
Every load attempt is recorded in `raw.load_log` (loaded, skipped, not_published, failed).

## Run it

```bash
make setup          # uv sync: installs Python deps into .venv
make test           # unit tests, no network
make ingest         # taxi + weather + raw checks (window in config/pipeline.toml)
make status         # table sizes and latest loads
# one-off examples
uv run python -m ingestion taxi --services green --months 2026-01
uv run python -m ingestion taxi --months 2026-01 --force   # reload a month
```

## Design choices, and the Laravel/Postgres equivalent

- **Raw layer = files + raw schema.** The downloaded file is the source of truth, so any
  load can be replayed without hitting the source again. Think of it as keeping the
  original webhook payloads before you process them.
- **Idempotent loads.** Each taxi file is loaded with delete-by-`_source_file` then insert,
  inside one transaction. Rerunning a month replaces it instead of appending duplicates,
  the same idea as an idempotency key on a payment request.
- **Incremental API pulls by watermark.** Weather asks only for days after `max(date)` in
  the table, minus a few days of archive lag. Days the archive has not filled in yet
  (all nulls) are not stored, so the watermark never skips them.
- **Schema drift.** TLC adds columns over time (`cbd_congestion_fee` in 2025). The loader
  adds missing columns with `ALTER TABLE ... ADD COLUMN` and inserts `BY NAME`, so a new
  month never breaks ingestion. Like a migration that runs itself, but only additive.
- **Expected vs real failures.** A month TLC has not published yet (CloudFront 403/404)
  is logged as `not_published`, not an error. A 5xx is retried with exponential backoff
  (urllib3 `Retry`) and then fails the run with exit code 1.
- **Raw checks fail fast.** Row counts, null pickups, pickups outside the file's month,
  weather gaps and duplicate days, plausible temperatures. Duplicate trips are only
  reported here: deduplication belongs in the warehouse layer (stage 2).
- **Config in TOML, overrides in env.** `config/pipeline.toml` is committed; `PIPELINE_*`
  environment variables override it per machine or CI job (see `.env.example`).
- **Storage switch.** `storage.backend = "local"` today. An `s3` backend is planned once the
  AWS setup is agreed; until then the config refuses unknown backends.

## Why DuckDB

DuckDB is an embedded, columnar database: one file, no server, and it reads Parquet
natively. For analytics on a few million rows it is far faster than a row store like
Postgres, and dbt runs on it directly in stage 2.
