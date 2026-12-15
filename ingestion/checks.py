"""Raw-layer data quality checks. Run right after ingestion; fail fast.

These are deliberately cheap, structural checks on the raw tables: "did we
get data, and is it the data we think it is?" Business-level cleaning and
deduplication happen later in dbt, not here.

Each check returns a CheckResult. Checks with severity "error" stop the
pipeline when they fail; "warn" checks are logged and the run continues.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

import duckdb

from ingestion.config import Settings
from ingestion.taxi import raw_table
from ingestion.warehouse import RAW_SCHEMA, table_exists
from ingestion.weather import TABLE as WEATHER_TABLE

log = logging.getLogger(__name__)

PICKUP_COLUMN = {"yellow": "tpep_pickup_datetime", "green": "lpep_pickup_datetime"}
# TLC files contain a few trips stamped outside their month (clock errors). Tolerate a little.
MAX_OUT_OF_MONTH_SHARE = 0.01
TEMP_RANGE_C = (-40.0, 50.0)


class DataQualityError(RuntimeError):
    def __init__(self, failures: list["CheckResult"]):
        self.failures = failures
        names = ", ".join(f"{f.name} ({f.detail})" for f in failures)
        super().__init__(f"{len(failures)} raw data quality check(s) failed: {names}")


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    detail: str
    severity: str = "error"  # error | warn


def _scalar(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None):
    return con.execute(sql, params or []).fetchone()[0]


def check_taxi(con: duckdb.DuckDBPyConnection, service: str) -> list[CheckResult]:
    table = raw_table(service)
    if not table_exists(con, RAW_SCHEMA, table):
        return [CheckResult(f"{table}.exists", False, "table not loaded yet", "warn")]

    fq = f"{RAW_SCHEMA}.{table}"
    pickup = PICKUP_COLUMN[service]
    results: list[CheckResult] = []

    # Per source file: non-empty, no null pickups, pickups mostly inside the file's month.
    per_file = con.execute(
        f"""
        SELECT
            _source_file,
            count(*)                                    AS row_count,
            count(*) FILTER (WHERE {pickup} IS NULL)    AS null_pickups,
            count(*) FILTER (
                WHERE strftime({pickup}, '%Y-%m')
                   <> regexp_extract(_source_file, '(\\d{{4}}-\\d{{2}})', 1)
            )                                           AS out_of_month
        FROM {fq}
        GROUP BY _source_file
        ORDER BY _source_file
        """
    ).fetchall()

    for source_file, row_count, null_pickups, out_of_month in per_file:
        results.append(CheckResult(f"{source_file}.row_count", row_count > 0, f"{row_count:,} rows"))
        results.append(
            CheckResult(f"{source_file}.pickup_not_null", null_pickups == 0, f"{null_pickups:,} nulls")
        )
        share = out_of_month / row_count if row_count else 0.0
        results.append(
            CheckResult(
                f"{source_file}.pickup_in_month",
                share <= MAX_OUT_OF_MONTH_SHARE,
                f"{out_of_month:,} rows ({share:.3%}) outside the file's month",
            )
        )

    # Exact duplicate rows are expected in TLC data; dbt removes them. Report, don't fail.
    dupes = _scalar(
        con,
        f"""
        SELECT count(*) - count(DISTINCT (VendorID, {pickup}, PULocationID, DOLocationID,
                                          trip_distance, total_amount))
        FROM {fq}
        """,
    )
    results.append(CheckResult(f"{table}.duplicate_trips", True, f"{dupes:,} likely duplicates (dbt dedups)", "warn"))
    return results


def check_weather(con: duckdb.DuckDBPyConnection, location: str) -> list[CheckResult]:
    if not table_exists(con, RAW_SCHEMA, WEATHER_TABLE):
        return [CheckResult(f"{WEATHER_TABLE}.exists", False, "table not loaded yet", "warn")]

    fq = f"{RAW_SCHEMA}.{WEATHER_TABLE}"
    row_count, distinct_days, min_day, max_day = con.execute(
        f"SELECT count(*), count(DISTINCT date), min(date), max(date) FROM {fq} WHERE location = ?",
        [location],
    ).fetchone()
    results = [
        CheckResult(f"{WEATHER_TABLE}.row_count", row_count > 0, f"{row_count} days"),
        CheckResult(
            f"{WEATHER_TABLE}.unique_date",
            row_count == distinct_days,
            f"{row_count - distinct_days} duplicate days",
        ),
    ]
    if row_count:
        expected = (max_day - min_day).days + 1
        results.append(
            CheckResult(
                f"{WEATHER_TABLE}.no_gaps",
                distinct_days == expected,
                f"{expected - distinct_days} missing days between {min_day} and {max_day}",
            )
        )
        lo, hi = TEMP_RANGE_C
        bad_temps = _scalar(
            con,
            f"SELECT count(*) FROM {fq} WHERE location = ? AND "
            f"(temperature_2m_max IS NULL OR temperature_2m_max NOT BETWEEN ? AND ?)",
            [location, lo, hi],
        )
        results.append(
            CheckResult(
                f"{WEATHER_TABLE}.temperature_plausible",
                bad_temps == 0,
                f"{bad_temps} days with missing or implausible max temperature",
            )
        )
    return results


def run_checks(con: duckdb.DuckDBPyConnection, settings: Settings) -> list[CheckResult]:
    results: list[CheckResult] = []
    for service in settings.taxi.services:
        results.extend(check_taxi(con, service))
    results.extend(check_weather(con, settings.weather.location_name))

    for r in results:
        level = logging.INFO if r.passed else (logging.ERROR if r.severity == "error" else logging.WARNING)
        log.log(level, "check %-45s %s  %s", r.name, "PASS" if r.passed else "FAIL", r.detail)

    failures = [r for r in results if not r.passed and r.severity == "error"]
    if failures:
        raise DataQualityError(failures)
    return results
