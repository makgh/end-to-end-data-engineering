"""Source 1 (files): NYC TLC monthly trip-record Parquet files.

Flow per (service, month):
  1. Download the Parquet file to the raw layer (data/raw/taxi/<service>/...),
     unless it is already there. Download goes to a temp file and is renamed
     at the end, so a crash never leaves a half-written file that looks valid.
  2. Load it into DuckDB table raw.<service>_trips with lineage columns
     (_source_file, _batch_id, _loaded_at). The load is a delete-then-insert
     on _source_file inside one transaction, so rerunning a month replaces it
     instead of duplicating it (idempotent).
  3. Record the outcome in raw.load_log.

TLC adds columns over time (for example cbd_congestion_fee in 2025), so the
table schema is widened with ALTER TABLE ADD COLUMN when a new file brings a
column the table does not have yet, and rows are inserted BY NAME.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path

import duckdb
import requests

from ingestion.config import SUPPORTED_SERVICES, Settings
from ingestion.warehouse import RAW_SCHEMA, log_load, table_exists, utc_now

log = logging.getLogger(__name__)

SOURCE = "nyc_tlc"
CHUNK_BYTES = 1 << 20
# CloudFront answers 403 (not 404) for a file that is not published yet.
NOT_PUBLISHED_STATUSES = (403, 404)
LINEAGE_COLUMNS = ("_source_file", "_batch_id", "_loaded_at")


class NotPublishedError(Exception):
    """The month has not been published by TLC yet. Expected, not a failure."""


@dataclass(frozen=True)
class TaxiLoadResult:
    service: str
    month: str
    status: str  # loaded | skipped | not_published
    row_count: int | None = None


def file_name(service: str, month: str) -> str:
    return f"{service}_tripdata_{month}.parquet"


def raw_file_path(raw_dir: Path, service: str, month: str) -> Path:
    return raw_dir / "taxi" / service / file_name(service, month)


def raw_table(service: str) -> str:
    # Service names are whitelisted, so building the identifier is safe.
    if service not in SUPPORTED_SERVICES:
        raise ValueError(f"Unknown taxi service {service!r}")
    return f"{service}_trips"


def download_month(
    session: requests.Session,
    settings: Settings,
    service: str,
    month: str,
    *,
    force: bool = False,
) -> Path:
    """Download one month to the raw layer and return its path."""
    target = raw_file_path(settings.raw_dir, service, month)
    if target.exists() and target.stat().st_size > 0 and not force:
        log.info("raw file already present, skipping download: %s", target.name)
        return target

    url = f"{settings.taxi.base_url}/{file_name(service, month)}"
    log.info("downloading %s", url)
    with session.get(url, stream=True, timeout=settings.http.timeout_seconds) as resp:
        if resp.status_code in NOT_PUBLISHED_STATUSES:
            raise NotPublishedError(f"{url} returned {resp.status_code}")
        resp.raise_for_status()
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(".parquet.part")
        with tmp.open("wb") as fh:
            for chunk in resp.iter_content(chunk_size=CHUNK_BYTES):
                fh.write(chunk)
    tmp.replace(target)
    log.info("downloaded %s (%.1f MB)", target.name, target.stat().st_size / 1e6)
    return target


def _existing_columns(con: duckdb.DuckDBPyConnection, table: str) -> set[str]:
    rows = con.execute(
        "SELECT lower(column_name) FROM information_schema.columns "
        "WHERE table_schema = ? AND table_name = ?",
        [RAW_SCHEMA, table],
    ).fetchall()
    return {r[0] for r in rows}


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _ensure_table(con: duckdb.DuckDBPyConnection, table: str, parquet: Path) -> None:
    """Create the raw table from the file's schema, or widen it with new columns."""
    file_schema = con.execute(
        "SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet(?))",
        [str(parquet)],
    ).fetchall()

    if not table_exists(con, RAW_SCHEMA, table):
        cols = ", ".join(f"{_quote(name)} {ctype}" for name, ctype in file_schema)
        con.execute(
            f"CREATE TABLE {RAW_SCHEMA}.{table} ({cols}, "
            "_source_file VARCHAR NOT NULL, _batch_id VARCHAR NOT NULL, "
            "_loaded_at TIMESTAMPTZ NOT NULL)"
        )
        log.info("created table %s.%s with %d source columns", RAW_SCHEMA, table, len(file_schema))
        return

    existing = _existing_columns(con, table)
    for name, ctype in file_schema:
        # DuckDB identifiers are case-insensitive (TLC flips Airport_fee/airport_fee).
        if name.lower() not in existing:
            con.execute(f"ALTER TABLE {RAW_SCHEMA}.{table} ADD COLUMN {_quote(name)} {ctype}")
            log.warning("schema drift: added column %s %s to %s.%s", name, ctype, RAW_SCHEMA, table)


def is_loaded(con: duckdb.DuckDBPyConnection, service: str, month: str) -> bool:
    table = raw_table(service)
    if not table_exists(con, RAW_SCHEMA, table):
        return False
    row = con.execute(
        f"SELECT count(*) FROM {RAW_SCHEMA}.{table} WHERE _source_file = ?",
        [file_name(service, month)],
    ).fetchone()
    return bool(row and row[0])


def load_file(
    con: duckdb.DuckDBPyConnection, service: str, month: str, parquet: Path, batch_id: str
) -> int:
    """Idempotently (re)load one Parquet file. Returns the number of rows loaded."""
    table = raw_table(service)
    source_file = file_name(service, month)
    con.execute("BEGIN TRANSACTION")
    try:
        _ensure_table(con, table, parquet)
        con.execute(f"DELETE FROM {RAW_SCHEMA}.{table} WHERE _source_file = ?", [source_file])
        con.execute(
            f"""
            INSERT INTO {RAW_SCHEMA}.{table} BY NAME
            SELECT *, ? AS _source_file, ? AS _batch_id, current_timestamp AS _loaded_at
            FROM read_parquet(?)
            """,
            [source_file, batch_id, str(parquet)],
        )
        row_count = con.execute(
            f"SELECT count(*) FROM {RAW_SCHEMA}.{table} WHERE _source_file = ?", [source_file]
        ).fetchone()[0]
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return int(row_count)


def ingest_month(
    con: duckdb.DuckDBPyConnection,
    session: requests.Session,
    settings: Settings,
    service: str,
    month: str,
    batch_id: str,
    *,
    force: bool = False,
) -> TaxiLoadResult:
    obj = file_name(service, month)
    started = utc_now()

    if not force and is_loaded(con, service, month):
        log.info("%s already loaded, skipping (use --force to reload)", obj)
        log_load(con, batch_id=batch_id, source=SOURCE, obj=obj, status="skipped",
                 row_count=None, started_at=started)
        return TaxiLoadResult(service, month, "skipped")

    try:
        parquet = download_month(session, settings, service, month, force=force)
    except NotPublishedError as exc:
        log.warning("%s not published yet: %s", obj, exc)
        log_load(con, batch_id=batch_id, source=SOURCE, obj=obj, status="not_published",
                 row_count=None, started_at=started, message=str(exc))
        return TaxiLoadResult(service, month, "not_published")
    except Exception as exc:
        log_load(con, batch_id=batch_id, source=SOURCE, obj=obj, status="failed",
                 row_count=None, started_at=started, message=repr(exc))
        raise

    try:
        rows = load_file(con, service, month, parquet, batch_id)
    except Exception as exc:
        log_load(con, batch_id=batch_id, source=SOURCE, obj=obj, status="failed",
                 row_count=None, started_at=started, message=repr(exc))
        raise

    log.info("loaded %s rows from %s into %s.%s", f"{rows:,}", obj, RAW_SCHEMA, raw_table(service))
    log_load(con, batch_id=batch_id, source=SOURCE, obj=obj, status="loaded",
             row_count=rows, started_at=started)
    return TaxiLoadResult(service, month, "loaded", rows)
