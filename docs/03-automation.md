# Stage 3: scheduling, logging, retries, error handling (KR3)

## The runner: `python -m pipeline run`

One command runs every step in order. Think of it as a Laravel job chain where each job
is logged, retried when it makes sense, and the chain stops at the first real failure.

| # | Step | Retries | Why |
|---|---|---|---|
| 1 | `ingest_taxi` | 3 attempts | network/5xx blips are common; reruns are idempotent |
| 2 | `ingest_weather` | 3 attempts | same |
| 3 | `raw_checks` | none | bad data does not fix itself; fail fast and alert |
| 4 | `dbt_build` | none | failing tests or SQL are deterministic |
| 5 | `dbt_source_freshness` | none | stale sources mean the schedule is broken |

- **Retries** (`pipeline/retry.py`): exponential backoff (10 s, 20 s, ...) and only for transient
  errors: connection errors, timeouts, HTTP 429 and 5xx. A 404 or a failed data check is raised
  immediately. HTTP calls also retry inside the session (urllib3), so a step retry is the second line.
- **Error handling**: the first failing step stops the run; later steps are recorded as `skipped`;
  the process exits 1, so GitHub marks the run red.
- **Logging** (`pipeline/logs.py`): one JSON object per line with `ts`, `level`, `msg`, `run_id`, `step`
  and extra fields. dbt runs with `--log-format json` too. `--text-logs` for humans.
- **Run log**: every step and the whole run go to `ops.run_log` (status, attempts, duration, error).
  `make history` shows recent runs. Each ingest row in `raw.load_log` carries the same run id.

## Scheduling: `.github/workflows/pipeline.yml`

- **Cron** daily at 06:30 UTC; weather adds new days every run, taxi months are skipped once loaded.
- **Manual runs / backfill**: Actions tab → pipeline → Run workflow, with `backfill_months`
  (e.g. `2026-04 2026-05`) and `full_refresh`. Locally: `make backfill MONTHS="2026-04"`.
- **Concurrency group** so two runs never touch the same state at once.
- **State between runs**: runners are throwaway, so `data/` (raw files and the DuckDB file) is
  restored from and saved to the Actions cache, saved only after a successful run. This is the
  plan's fallback until the S3 raw layer is set up. The DuckDB file is also uploaded as an artifact.
- **Alerts**: a failed run opens (or comments on) a GitHub issue "Pipeline run failing", which emails
  you; the next successful run closes it. If a `SLACK_WEBHOOK_URL` repository secret exists, it also posts there.

Scheduled workflows only run from the default branch, so the schedule starts once this is merged to `main`.

## Runbook

| Symptom | Do this |
|---|---|
| Run red, step `ingest_*` | Check the source is up; rerun the workflow (loads are idempotent) |
| Run red, step `raw_checks` | Read the failing check in the logs; inspect `raw.load_log` and the raw file; fix or `--backfill` the month |
| Run red, step `dbt_build` | Run `make dbt-build` locally on the artifact's DuckDB file; the failing test names the model |
| Freshness error on weather | The daily run has not succeeded for 5 days: look at the previous failed runs |
| Need to reload a month | Run workflow with `backfill_months` |
| Warehouse looks wrong after a logic change | Run workflow with `full_refresh` |
