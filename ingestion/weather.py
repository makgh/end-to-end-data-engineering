"""Source 2 (REST API): Open-Meteo historical daily weather for NYC.

Incremental by watermark: each run asks only for the days after the newest
date already in raw.weather_daily (the watermark), up to "today minus the
archive lag". On an empty table it starts from weather.start_date.

The raw JSON response is saved to the raw layer first (so we can always
replay a load without calling the API again), then validated against an
explicit schema and loaded with delete-then-insert on the date range, which
makes a rerun of the same window idempotent.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import duckdb
import requests

from ingestion.config import Settings
from ingestion.warehouse import RAW_SCHEMA, log_load, utc_now

log = logging.getLogger(__name__)

SOURCE = "open_meteo"
TABLE = "weather_daily"

# Explicit schema: every requested variable must map to a known DuckDB type.
VARIABLE_TYPES: dict[str, str] = {
    "weather_code": "INTEGER",
    "temperature_2m_max": "DOUBLE",
    "temperature_2m_min": "DOUBLE",
    "temperature_2m_mean": "DOUBLE",
    "precipitation_sum": "DOUBLE",
    "rain_sum": "DOUBLE",
    "snowfall_sum": "DOUBLE",
    "wind_speed_10m_max": "DOUBLE",
}


class WeatherPayloadError(ValueError):
    """The API answered, but not with the shape we expect. Fails the run loudly."""


@dataclass(frozen=True)
class WeatherLoadResult:
    status: str  # loaded | up_to_date
    start: date | None = None
    end: date | None = None
    row_count: int | None = None


def ensure_table(con: duckdb.DuckDBPyConnection, variables: tuple[str, ...]) -> None:
    unknown = [v for v in variables if v not in VARIABLE_TYPES]
    if unknown:
        raise WeatherPayloadError(f"No type mapping for weather variables {unknown}")
    cols = ", ".join(f"{v} {VARIABLE_TYPES[v]}" for v in variables)
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.{TABLE} (
            location      VARCHAR NOT NULL,
            date          DATE    NOT NULL,
            {cols},
            _source_file  VARCHAR NOT NULL,
            _batch_id     VARCHAR NOT NULL,
            _loaded_at    TIMESTAMPTZ NOT NULL
        )
        """
    )


def watermark(con: duckdb.DuckDBPyConnection, location: str) -> date | None:
    row = con.execute(
        f"SELECT max(date) FROM {RAW_SCHEMA}.{TABLE} WHERE location = ?", [location]
    ).fetchone()
    return row[0] if row else None


def plan_window(
    con: duckdb.DuckDBPyConnection, settings: Settings, today: date
) -> tuple[date, date] | None:
    """Return the (start, end) date window to fetch, or None if already up to date."""
    wm = watermark(con, settings.weather.location_name)
    start = wm + timedelta(days=1) if wm else settings.weather.start_date
    end = today - timedelta(days=settings.weather.lag_days)
    return (start, end) if start <= end else None


def fetch(session: requests.Session, settings: Settings, start: date, end: date) -> dict:
    w = settings.weather
    params = {
        "latitude": w.latitude,
        "longitude": w.longitude,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "daily": ",".join(w.daily_variables),
        "timezone": w.timezone,
    }
    log.info("requesting weather %s..%s", start, end)
    resp = session.get(w.base_url, params=params, timeout=settings.http.timeout_seconds)
    if resp.status_code >= 400:
        # Open-Meteo explains 4xx errors in a JSON "reason" field.
        reason = ""
        try:
            reason = resp.json().get("reason", "")
        except ValueError:
            pass
        raise requests.HTTPError(
            f"Open-Meteo returned {resp.status_code}: {reason or resp.text[:200]}", response=resp
        )
    return resp.json()


def parse_rows(payload: dict, variables: tuple[str, ...], location: str) -> list[tuple]:
    """Validate the payload shape and turn the column arrays into row tuples."""
    daily = payload.get("daily")
    if not isinstance(daily, dict) or "time" not in daily:
        raise WeatherPayloadError("payload has no daily.time array")
    days = daily["time"]
    missing = [v for v in variables if v not in daily]
    if missing:
        raise WeatherPayloadError(f"payload is missing variables {missing}")
    for v in variables:
        if len(daily[v]) != len(days):
            raise WeatherPayloadError(f"{v} has {len(daily[v])} values for {len(days)} days")

    rows = []
    for i, day in enumerate(days):
        values = [daily[v][i] for v in variables]
        # The archive returns all-null days it has not filled in yet. Skip them so the
        # watermark does not move past them; the next run asks for them again.
        if all(value is None for value in values):
            continue
        rows.append((location, date.fromisoformat(day), *values))
    return rows


def save_raw(raw_dir: Path, location: str, start: date, end: date, payload: dict) -> Path:
    target = raw_dir / "weather" / location / f"daily_{start:%Y%m%d}_{end:%Y%m%d}.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".json.part")
    tmp.write_text(json.dumps(payload))
    tmp.replace(target)
    return target


def load_rows(
    con: duckdb.DuckDBPyConnection,
    rows: list[tuple],
    variables: tuple[str, ...],
    location: str,
    start: date,
    end: date,
    source_file: str,
    batch_id: str,
) -> int:
    columns = ["location", "date", *variables, "_source_file", "_batch_id", "_loaded_at"]
    placeholders = ", ".join(["?"] * (len(columns) - 1) + ["current_timestamp"])
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute(
            f"DELETE FROM {RAW_SCHEMA}.{TABLE} WHERE location = ? AND date BETWEEN ? AND ?",
            [location, start, end],
        )
        if rows:
            con.executemany(
                f"INSERT INTO {RAW_SCHEMA}.{TABLE} ({', '.join(columns)}) VALUES ({placeholders})",
                [(*row, source_file, batch_id) for row in rows],
            )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return len(rows)


def ingest_weather(
    con: duckdb.DuckDBPyConnection,
    session: requests.Session,
    settings: Settings,
    batch_id: str,
    *,
    today: date | None = None,
) -> WeatherLoadResult:
    w = settings.weather
    ensure_table(con, w.daily_variables)
    window = plan_window(con, settings, today or date.today())
    obj = f"{w.location_name}/daily"
    started = utc_now()

    if window is None:
        log.info("weather already up to date (watermark %s)", watermark(con, w.location_name))
        log_load(con, batch_id=batch_id, source=SOURCE, obj=obj, status="skipped",
                 row_count=0, started_at=started, message="up to date")
        return WeatherLoadResult("up_to_date")

    start, end = window
    try:
        payload = fetch(session, settings, start, end)
        raw_path = save_raw(settings.raw_dir, w.location_name, start, end, payload)
        rows = parse_rows(payload, w.daily_variables, w.location_name)
        count = load_rows(con, rows, w.daily_variables, w.location_name, start, end,
                          raw_path.name, batch_id)
    except Exception as exc:
        log_load(con, batch_id=batch_id, source=SOURCE, obj=obj, status="failed",
                 row_count=None, started_at=started, message=repr(exc))
        raise

    log.info("loaded %d weather days %s..%s", count, start, end)
    log_load(con, batch_id=batch_id, source=SOURCE, obj=f"{obj}/{start}..{end}",
             status="loaded", row_count=count, started_at=started)
    return WeatherLoadResult("loaded", start, end, count)
