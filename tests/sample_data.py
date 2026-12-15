"""Realistic-shaped TLC and weather sample data for offline warehouse tests.

Generates Parquet files with the real TLC column names and loads them through
the production ingestion code, so dbt runs on exactly what ingestion produces.
Includes the dirty cases the warehouse must handle: exact duplicate trips,
dropoff before pickup, a pickup outside the file's month and a negative fare.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import duckdb

from ingestion.taxi import file_name, load_file
from ingestion.weather import ensure_table, load_rows

WEATHER_VARS = (
    "weather_code", "temperature_2m_max", "temperature_2m_min", "temperature_2m_mean",
    "precipitation_sum", "rain_sum", "snowfall_sum", "wind_speed_10m_max",
)

# Per file: GOOD_TRIPS clean trips + 3 exact duplicates + 3 invalid rows.
GOOD_TRIPS = 200
DUPLICATES = 3
INVALID = 3


def _write_trips(path: Path, service: str, month: str) -> None:
    prefix = "tpep" if service == "yellow" else "lpep"
    green_only = (
        ", NULL::DOUBLE AS ehail_fee, 1::BIGINT AS trip_type" if service == "green" else
        ", 0.0::DOUBLE AS Airport_fee"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    duckdb.execute(
        f"""
        COPY (
            WITH good AS (
                SELECT
                    1 + (i % 2)                                                AS VendorID,
                    TIMESTAMP '{month}-01 00:05:00' + to_minutes((i * 197)::BIGINT) AS pickup,
                    10 + (i % 40)                                              AS duration_min,
                    1 + (i % 263)                                              AS pu,
                    1 + ((i * 7) % 263)                                        AS do_,
                    round(0.5 + (i % 15) * 0.7, 2)                             AS dist,
                    1 + (i % 3)                                                AS pay,
                    round(5 + (i % 30), 2)                                     AS fare
                FROM range({GOOD_TRIPS}) t(i)
            ),
            dirty AS (
                (SELECT * FROM good WHERE VendorID = 1 LIMIT {DUPLICATES})      -- exact duplicates
                UNION ALL SELECT 1, TIMESTAMP '{month}-10 10:00:00', -15, 1, 2, 1.0, 1, 10    -- dropoff before pickup
                UNION ALL SELECT 2, TIMESTAMP '{month}-01 00:00:00' - INTERVAL 2 HOUR, 10, 1, 2, 1.0, 1, 10  -- previous month
                UNION ALL SELECT 2, TIMESTAMP '{month}-11 11:00:00', 10, 1, 2, 1.0, 4, -10    -- negative fare
            ),
            all_rows AS (SELECT * FROM good UNION ALL SELECT * FROM dirty)
            SELECT
                VendorID::INTEGER                                    AS VendorID,
                pickup                                               AS {prefix}_pickup_datetime,
                pickup + to_minutes(duration_min::BIGINT)            AS {prefix}_dropoff_datetime,
                1::BIGINT                                            AS passenger_count,
                dist::DOUBLE                                         AS trip_distance,
                1::BIGINT                                            AS RatecodeID,
                'N'                                                  AS store_and_fwd_flag,
                pu::INTEGER                                          AS PULocationID,
                do_::INTEGER                                         AS DOLocationID,
                pay::BIGINT                                          AS payment_type,
                fare::DOUBLE                                         AS fare_amount,
                1.0::DOUBLE                                          AS extra,
                0.5::DOUBLE                                          AS mta_tax,
                CASE WHEN pay = 1 THEN round(fare * 0.2, 2) ELSE 0 END::DOUBLE AS tip_amount,
                0.0::DOUBLE                                          AS tolls_amount,
                1.0::DOUBLE                                          AS improvement_surcharge,
                (fare + 2.5 + CASE WHEN pay = 1 THEN round(fare * 0.2, 2) ELSE 0 END)::DOUBLE AS total_amount,
                2.5::DOUBLE                                          AS congestion_surcharge
                {green_only}
            FROM all_rows
        ) TO '{path}' (FORMAT parquet)
        """
    )


def load_sample(con: duckdb.DuckDBPyConnection, workdir: Path, months: list[str],
                services=("yellow", "green"), batch_id: str = "sample") -> None:
    for service in services:
        for month in months:
            path = workdir / "raw" / "taxi" / service / file_name(service, month)
            _write_trips(path, service, month)
            load_file(con, service, month, path, batch_id)


def load_sample_weather(con: duckdb.DuckDBPyConnection, start: date, days: int) -> None:
    ensure_table(con, WEATHER_VARS)
    rows = []
    for n in range(days):
        d = start + timedelta(days=n)
        precip = [0.0, 0.0, 3.5, 0.0, 15.0, 0.2, 0.0][n % 7]
        temp = -3.0 + (n % 25)
        rows.append(("new_york_city", d, 3, temp + 4, temp - 4, temp, precip, precip, 0.0, 20.0))
    load_rows(con, rows, WEATHER_VARS, "new_york_city", start, start + timedelta(days=days - 1),
              "sample.json", "sample")
