"""Integration tests: build the real dbt project on sample raw data.

Runs dbt in-process against a throwaway DuckDB file. Proves cleaning, dedup,
incremental processing and the marts work end to end, offline.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

import duckdb
import pytest

from ingestion.warehouse import connect
from tests.sample_data import DUPLICATES, GOOD_TRIPS, INVALID, load_sample, load_sample_weather

DBT = shutil.which("dbt", path=str(Path(sys.executable).parent)) or shutil.which("dbt")
pytestmark = pytest.mark.skipif(DBT is None, reason="dbt is not installed")

REPO = Path(__file__).resolve().parent.parent
PROJECT = REPO / "warehouse"


def dbt(*args: str) -> None:
    # A subprocess, like production: dbt-duckdb keeps its connection open in-process.
    result = subprocess.run(
        [DBT, *args, "--project-dir", str(PROJECT), "--profiles-dir", str(PROJECT)],
        capture_output=True, text=True, env=os.environ.copy(), timeout=300,
    )
    assert result.returncode == 0, f"dbt {' '.join(args)} failed:\n{result.stdout[-3000:]}"


def scalar(db: Path, sql: str):
    with duckdb.connect(str(db), read_only=True) as c:
        return c.execute(sql).fetchone()[0]


@pytest.fixture
def warehouse(tmp_path, monkeypatch):
    db = tmp_path / "wh.duckdb"
    monkeypatch.setenv("PIPELINE_DUCKDB_PATH", str(db))
    monkeypatch.setenv("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    con = connect(db)
    load_sample(con, tmp_path, ["2026-01", "2026-02"])
    load_sample_weather(con, date(2025, 12, 25), 100)
    con.close()
    return tmp_path, db


def _load_more(tmp_path: Path, db: Path, months: list[str], batch: str) -> None:
    con = connect(db)
    load_sample(con, tmp_path, months, batch_id=batch)
    con.close()


def test_build_cleans_dedups_and_builds_marts(warehouse):
    _, db = warehouse
    dbt("build")

    files = 4
    assert scalar(db, "select count(*) from marts.fct_trips") == files * GOOD_TRIPS
    assert scalar(db, "select sum(duplicate_rows_removed) from marts.dq_trip_quality") == files * DUPLICATES
    assert scalar(db, "select sum(rejected_rows) from marts.dq_trip_quality") == files * INVALID
    assert scalar(db, "select sum(trips) from marts.mart_monthly_zone_revenue") == files * GOOD_TRIPS
    assert scalar(db, "select count(distinct dimension) from marts.mart_weather_impact") == 2


def test_incremental_run_adds_new_month_and_reruns_are_idempotent(warehouse):
    tmp_path, db = warehouse
    dbt("build")

    _load_more(tmp_path, db, ["2026-03"], batch="b2")
    dbt("build")
    assert scalar(db, "select count(*) from marts.fct_trips") == 6 * GOOD_TRIPS

    dbt("build")  # nothing new: same result
    assert scalar(db, "select count(*) from marts.fct_trips") == 6 * GOOD_TRIPS

    _load_more(tmp_path, db, ["2026-01"], batch="b3")  # a month is reloaded
    dbt("build")
    assert scalar(db, "select count(*) from marts.fct_trips") == 6 * GOOD_TRIPS
    assert scalar(db, "select count(distinct trip_id) from marts.fct_trips") == 6 * GOOD_TRIPS


def test_full_refresh_matches_incremental(warehouse):
    tmp_path, db = warehouse
    dbt("build")
    _load_more(tmp_path, db, ["2026-03"], batch="b2")
    dbt("build")
    incremental = scalar(db, "select sum(total_amount) from marts.fct_trips")

    dbt("build", "--full-refresh")
    assert scalar(db, "select sum(total_amount) from marts.fct_trips") == pytest.approx(incremental)
