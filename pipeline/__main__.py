"""Run the whole pipeline.

    uv run python -m pipeline run                          # scheduled run: config window
    uv run python -m pipeline run --backfill 2026-04 2026-05   # (re)load specific months
    uv run python -m pipeline run --full-refresh           # rebuild incremental dbt models
    uv run python -m pipeline history                      # recent runs from ops.run_log

Exit code: 0 when every step succeeded, 1 otherwise.
"""

from __future__ import annotations

import argparse
import logging
import sys

from ingestion.config import ConfigError, load_settings
from ingestion.months import parse_month
from ingestion.warehouse import connect
from pipeline import logs
from pipeline.run import OPS_SCHEMA, RunOptions, ensure_run_log, run_pipeline

log = logging.getLogger("pipeline")


def _args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m pipeline")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="ingest, check, transform, test")
    run.add_argument("--backfill", nargs="+", metavar="YYYY-MM",
                     help="load exactly these months, replacing them if already loaded")
    run.add_argument("--services", nargs="+", choices=["yellow", "green"])
    run.add_argument("--full-refresh", action="store_true", help="rebuild incremental dbt models")
    run.add_argument("--skip-dbt", action="store_true", help="ingest and check only")
    run.add_argument("--text-logs", action="store_true", help="human-readable logs instead of JSON")
    sub.add_parser("export-postgres", help="copy the marts into Postgres (PIPELINE_POSTGRES_DSN)")
    history = sub.add_parser("history", help="show recent runs")
    history.add_argument("--limit", type=int, default=10)
    return parser.parse_args(argv)


def show_history(limit: int) -> None:
    settings = load_settings()
    con = connect(settings.duckdb_path)
    ensure_run_log(con)
    con.sql(
        f"""
        SELECT run_id, step, status, attempts, duration_s, left(coalesce(error, ''), 80) AS error
        FROM {OPS_SCHEMA}.run_log
        WHERE run_id IN (SELECT DISTINCT run_id FROM {OPS_SCHEMA}.run_log ORDER BY run_id DESC LIMIT ?)
        ORDER BY run_id DESC, started_at NULLS LAST
        """,
        params=[limit],
    ).show(max_rows=200, max_width=200)
    con.close()


def main(argv: list[str] | None = None) -> int:
    args = _args(argv)
    if args.command == "history":
        logs.configure(json_logs=False)
        show_history(args.limit)
        return 0

    if args.command == "export-postgres":
        import os

        from pipeline.export_postgres import export_marts

        logs.configure(json_logs=False)
        dsn = os.environ.get("PIPELINE_POSTGRES_DSN")
        if not dsn:
            log.error("PIPELINE_POSTGRES_DSN is not set")
            return 1
        for result in export_marts(load_settings().duckdb_path, dsn):
            print(f"{result.table:<40} {result.rows:>8,} rows")
        return 0

    logs.configure(json_logs=not args.text_logs)
    try:
        settings = load_settings()
        for month in args.backfill or []:
            parse_month(month)
    except (ConfigError, ValueError) as exc:
        log.error("configuration error", extra={"error": str(exc)})
        return 1

    opts = RunOptions(
        months=args.backfill,
        services=args.services,
        force=bool(args.backfill),
        full_refresh=args.full_refresh,
        skip_dbt=args.skip_dbt,
        json_logs=not args.text_logs,
    )
    summary = run_pipeline(settings, opts)
    return 0 if summary.status == "success" else 1


if __name__ == "__main__":
    sys.exit(main())
