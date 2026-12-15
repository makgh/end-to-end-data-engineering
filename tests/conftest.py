from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from ingestion.config import load_settings
from ingestion.http_client import build_session
from ingestion.warehouse import connect

TEST_CONFIG = """
[storage]
backend = "local"
raw_dir = "{raw_dir}"
duckdb_path = "{duckdb_path}"

[taxi]
base_url = "https://tlc.test/trip-data"
services = ["yellow", "green"]
start_month = "2026-01"
end_month = "2026-02"

[weather]
base_url = "https://weather.test/v1/archive"
location_name = "nyc"
latitude = 40.7
longitude = -74.0
timezone = "America/New_York"
start_date = "2026-01-01"
lag_days = 6
daily_variables = ["weather_code", "temperature_2m_max", "precipitation_sum"]

[http]
timeout_seconds = 5
max_retries = 0
backoff_factor = 0
"""


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    import os

    for key in list(os.environ):
        if key.startswith("PIPELINE_"):
            monkeypatch.delenv(key)


@pytest.fixture
def settings(tmp_path: Path):
    config = tmp_path / "pipeline.toml"
    config.write_text(
        TEST_CONFIG.format(raw_dir=tmp_path / "raw", duckdb_path=tmp_path / "wh.duckdb")
    )
    return load_settings(config)


@pytest.fixture
def con(settings):
    connection = connect(settings.duckdb_path)
    yield connection
    connection.close()


@pytest.fixture
def session(settings):
    s = build_session(settings.http)
    yield s
    s.close()


def make_trip_parquet(
    path: Path,
    month: str,
    rows: int = 5,
    *,
    service: str = "yellow",
    extra_column: bool = False,
    null_pickups: int = 0,
) -> bytes:
    """Write a tiny TLC-shaped Parquet file and return its bytes."""
    prefix = "tpep" if service == "yellow" else "lpep"
    extra = ", 0.75::DOUBLE AS cbd_congestion_fee" if extra_column else ""
    path.parent.mkdir(parents=True, exist_ok=True)
    duckdb.execute(
        f"""
        COPY (
            SELECT
                1::INTEGER AS VendorID,
                CASE WHEN i < {null_pickups} THEN NULL
                     ELSE TIMESTAMP '{month}-01 08:00:00' + to_minutes(i::BIGINT) END
                    AS {prefix}_pickup_datetime,
                TIMESTAMP '{month}-01 08:30:00' + to_minutes(i::BIGINT) AS {prefix}_dropoff_datetime,
                (100 + i)::INTEGER AS PULocationID,
                (200 + i)::INTEGER AS DOLocationID,
                (1.5 + i)::DOUBLE AS trip_distance,
                (12.0 + i)::DOUBLE AS total_amount
                {extra}
            FROM range({rows}) t(i)
        ) TO '{path}' (FORMAT parquet)
        """
    )
    return path.read_bytes()
