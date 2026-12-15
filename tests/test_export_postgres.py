"""Export of the marts to Postgres. Needs a real Postgres: set PIPELINE_TEST_POSTGRES_DSN
(CI starts one as a service container; locally: docker compose up -d postgres)."""

from __future__ import annotations

import os

import psycopg
import pytest

from pipeline.export_postgres import DEFAULT_TABLES, export_marts, pg_type
from tests.test_dbt_warehouse import DBT, dbt, scalar, warehouse  # noqa: F401

DSN = os.environ.get("PIPELINE_TEST_POSTGRES_DSN")
needs_pg = pytest.mark.skipif(not DSN or DBT is None, reason="needs PIPELINE_TEST_POSTGRES_DSN and dbt")


@pytest.mark.parametrize("duck, pg", [
    ("BIGINT", "bigint"), ("DOUBLE", "double precision"), ("VARCHAR", "text"),
    ("DATE", "date"), ("BOOLEAN", "boolean"), ("DECIMAL(18,3)", "numeric(18,3)"),
    ("HUGEINT", "numeric"), ("STRUCT(a INTEGER)", "text"),
])
def test_type_mapping(duck, pg):
    assert pg_type(duck) == pg


def _pg(sql_text: str):
    with psycopg.connect(DSN) as pg:
        return pg.execute(sql_text).fetchone()[0]


@needs_pg
def test_export_matches_duckdb_and_reruns_replace_tables(warehouse):  # noqa: F811
    _, db = warehouse
    dbt("build")

    first = export_marts(db, DSN)
    assert [r.table for r in first] == [f"analytics.{t.split('.')[-1]}" for t in DEFAULT_TABLES]
    for table in DEFAULT_TABLES:
        name = table.split(".")[-1]
        assert _pg(f"select count(*) from analytics.{name}") == scalar(db, f"select count(*) from {table}")

    assert _pg("select sum(trips) from analytics.mart_monthly_zone_revenue") == scalar(
        db, "select sum(trips) from marts.mart_monthly_zone_revenue")
    assert _pg("select data_type from information_schema.columns where table_schema = 'analytics' "
               "and table_name = 'mart_monthly_zone_revenue' and column_name = 'pickup_month'") == "date"

    export_marts(db, DSN)  # rerun: replaced, not appended
    assert _pg("select count(*) from analytics.dim_zones") == scalar(db, "select count(*) from marts.dim_zones")


@needs_pg
def test_missing_table_fails_loudly(warehouse):  # noqa: F811
    _, db = warehouse
    dbt("build")
    with pytest.raises(Exception, match="does_not_exist"):
        export_marts(db, DSN, tables=("marts.does_not_exist",))
