"""DuckDB connection and the raw-layer bookkeeping tables."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import duckdb

RAW_SCHEMA = "raw"


def connect(duckdb_path: Path) -> duckdb.DuckDBPyConnection:
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(duckdb_path))
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA}")
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.load_log (
            batch_id     VARCHAR   NOT NULL,
            source       VARCHAR   NOT NULL,
            object       VARCHAR   NOT NULL,
            status       VARCHAR   NOT NULL,   -- loaded | skipped | not_published | failed
            row_count    BIGINT,
            started_at   TIMESTAMPTZ NOT NULL,
            finished_at  TIMESTAMPTZ NOT NULL,
            message      VARCHAR
        )
        """
    )
    return con


def new_batch_id() -> str:
    """Sortable, unique id for one pipeline run, e.g. 20261215T113000Z-1a2b3c4d."""
    return f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid4().hex[:8]}"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def table_exists(con: duckdb.DuckDBPyConnection, schema: str, table: str) -> bool:
    row = con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        [schema, table],
    ).fetchone()
    return bool(row and row[0])


def log_load(
    con: duckdb.DuckDBPyConnection,
    *,
    batch_id: str,
    source: str,
    obj: str,
    status: str,
    row_count: int | None,
    started_at: datetime,
    message: str | None = None,
) -> None:
    con.execute(
        f"INSERT INTO {RAW_SCHEMA}.load_log VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [batch_id, source, obj, status, row_count, started_at, utc_now(), message],
    )
