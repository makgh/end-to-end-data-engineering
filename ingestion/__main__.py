"""Command line entry point.

    uv run python -m ingestion all                 # taxi + weather + raw checks
    uv run python -m ingestion taxi --months 2026-01 2026-02 --services green
    uv run python -m ingestion weather
    uv run python -m ingestion check

Exit code is 0 on success and 1 on any failure, so schedulers and CI see failures.
"""

from __future__ import annotations

import argparse
import logging
import sys

from ingestion.checks import DataQualityError, run_checks
from ingestion.config import ConfigError, load_settings
from ingestion.http_client import build_session
from ingestion.months import month_range, parse_month
from ingestion.taxi import ingest_month
from ingestion.warehouse import connect, new_batch_id
from ingestion.weather import ingest_weather

log = logging.getLogger("ingestion")


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m ingestion", description=__doc__.split("\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    def taxi_options(p: argparse.ArgumentParser) -> None:
        p.add_argument("--months", nargs="+", metavar="YYYY-MM",
                       help="explicit months to load (default: the window in config)")
        p.add_argument("--services", nargs="+", choices=["yellow", "green"],
                       help="taxi services to load (default: from config)")
        p.add_argument("--force", action="store_true",
                       help="re-download and reload months that are already loaded")

    taxi_options(sub.add_parser("all", help="ingest every source, then run raw checks"))
    taxi_options(sub.add_parser("taxi", help="ingest TLC trip Parquet files"))
    sub.add_parser("weather", help="ingest Open-Meteo daily weather (incremental)")
    sub.add_parser("check", help="run raw-layer data quality checks")
    sub.add_parser("status", help="print raw table sizes and the latest load_log entries")
    parser.add_argument("-v", "--verbose", action="store_true")
    return parser.parse_args(argv)


def print_status(con) -> None:
    tables = con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'raw' ORDER BY 1"
    ).fetchall()
    print("raw tables:")
    for (name,) in tables:
        count = con.execute(f'SELECT count(*) FROM raw."{name}"').fetchone()[0]
        print(f"  raw.{name:<20} {count:>12,} rows")
    print("latest loads:")
    for row in con.execute(
        # strftime in SQL: fetching TIMESTAMPTZ into Python would need pytz.
        "SELECT strftime(finished_at, '%Y-%m-%d %H:%M:%S'), source, object, status, row_count "
        "FROM raw.load_log "
        "ORDER BY finished_at DESC LIMIT 15"
    ).fetchall():
        finished, source, obj, status, rows = row
        rows_txt = "" if rows is None else f"{rows:,}"
        print(f"  {finished}  {source:<10} {obj:<38} {status:<14} {rows_txt}")


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    )

    try:
        settings = load_settings()
        months = args.months if getattr(args, "months", None) else month_range(
            settings.taxi.start_month, settings.taxi.end_month
        )
        for m in months:
            parse_month(m)
    except (ConfigError, ValueError) as exc:
        log.error("configuration error: %s", exc)
        return 1

    batch_id = new_batch_id()
    log.info("batch %s starting command=%s warehouse=%s", batch_id, args.command, settings.duckdb_path)
    con = connect(settings.duckdb_path)
    session = build_session(settings.http)
    try:
        if args.command in ("all", "taxi"):
            services = args.services or list(settings.taxi.services)
            for service in services:
                for month in months:
                    ingest_month(con, session, settings, service, month, batch_id, force=args.force)
        if args.command in ("all", "weather"):
            ingest_weather(con, session, settings, batch_id)
        if args.command in ("all", "check"):
            run_checks(con, settings)
        if args.command == "status":
            print_status(con)
    except DataQualityError as exc:
        log.error("%s", exc)
        return 1
    except Exception:
        log.exception("batch %s failed", batch_id)
        return 1
    finally:
        session.close()
        con.close()

    log.info("batch %s finished OK", batch_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
