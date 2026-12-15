"""Publish the analytics marts from DuckDB into Postgres.

DuckDB stays the warehouse (fast, file-based). Postgres is the serving database
the Zoomcamp's Module 1 uses: any SQL client, BI tool or pgAdmin can query it.

For each table: read it from DuckDB, then in ONE Postgres transaction drop and
recreate it in the `analytics` schema and bulk-load it with COPY. A rerun
replaces the tables (idempotent); a failure rolls back and leaves the previous
copy intact, so readers never see a half-loaded table.
"""

from __future__ import annotations

import csv
import io
import logging
from dataclasses import dataclass
from pathlib import Path

import duckdb
import psycopg
from psycopg import sql

log = logging.getLogger(__name__)

TARGET_SCHEMA = "analytics"
# Small, query-ready tables. fct_trips (millions of rows) stays in DuckDB.
DEFAULT_TABLES: tuple[str, ...] = (
    "marts.dim_zones",
    "marts.dq_trip_quality",
    "marts.mart_monthly_zone_revenue",
    "marts.mart_daily_demand_weather",
    "marts.mart_weather_impact",
)

_TYPE_MAP = {
    "BOOLEAN": "boolean",
    "TINYINT": "smallint",
    "SMALLINT": "smallint",
    "INTEGER": "integer",
    "BIGINT": "bigint",
    "HUGEINT": "numeric",
    "UBIGINT": "numeric",
    "UINTEGER": "bigint",
    "FLOAT": "real",
    "DOUBLE": "double precision",
    "DATE": "date",
    "TIMESTAMP": "timestamp",
    "TIMESTAMP WITH TIME ZONE": "timestamptz",
    "VARCHAR": "text",
}


@dataclass(frozen=True)
class ExportResult:
    table: str
    rows: int


def pg_type(duckdb_type: str) -> str:
    """Map a DuckDB column type to a Postgres one; DECIMAL(p,s) keeps its precision."""
    t = duckdb_type.upper()
    if t.startswith("DECIMAL"):
        return t.replace("DECIMAL", "numeric")
    return _TYPE_MAP.get(t, "text")


def _read_table(con: duckdb.DuckDBPyConnection, table: str) -> tuple[list[tuple[str, str]], io.StringIO, int]:
    columns = con.execute(f"DESCRIBE {table}").fetchall()
    schema = [(name, pg_type(ctype)) for name, ctype, *_ in columns]
    buf = io.StringIO()
    writer = csv.writer(buf)
    rows = 0
    cursor = con.execute(f"SELECT * FROM {table}")
    while batch := cursor.fetchmany(10_000):
        writer.writerows(["" if v is None else v for v in row] for row in batch)
        rows += len(batch)
    buf.seek(0)
    return schema, buf, rows


def _load(pg: psycopg.Connection, name: str, schema: list[tuple[str, str]], data: io.StringIO) -> None:
    target = sql.Identifier(TARGET_SCHEMA, name)
    cols = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(c), sql.SQL(t)) for c, t in schema
    )
    with pg.transaction(), pg.cursor() as cur:
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(TARGET_SCHEMA)))
        cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(target))
        cur.execute(sql.SQL("CREATE TABLE {} ({})").format(target, cols))
        # Empty CSV fields are NULL; COPY is Postgres' bulk loader, far faster than INSERTs.
        copy_sql = sql.SQL("COPY {} FROM STDIN WITH (FORMAT csv, NULL '')").format(target)
        with cur.copy(copy_sql) as copy:
            while chunk := data.read(1 << 20):
                copy.write(chunk)


def export_marts(duckdb_path: Path, dsn: str,
                 tables: tuple[str, ...] = DEFAULT_TABLES) -> list[ExportResult]:
    results = []
    with duckdb.connect(str(duckdb_path), read_only=True) as con, \
            psycopg.connect(dsn, connect_timeout=10) as pg:
        for table in tables:
            schema, data, rows = _read_table(con, table)
            name = table.split(".")[-1]
            _load(pg, name, schema, data)
            log.info("exported %s rows to %s.%s", f"{rows:,}", TARGET_SCHEMA, name, extra={"table": f"{TARGET_SCHEMA}.{name}", "rows": rows})
            results.append(ExportResult(f"{TARGET_SCHEMA}.{name}", rows))
    return results
