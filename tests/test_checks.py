from datetime import date

import pytest
import responses

from ingestion.checks import DataQualityError, check_weather, run_checks
from ingestion.taxi import file_name, ingest_month
from ingestion.weather import ingest_weather
from tests.conftest import make_trip_parquet
from tests.test_weather import URL as WEATHER_URL, _days, _payload


def _load_taxi(con, session, settings, tmp_path, service, month, **kwargs):
    body = make_trip_parquet(tmp_path / "src" / file_name(service, month), month, service=service, **kwargs)
    responses.add(responses.GET, f"https://tlc.test/trip-data/{file_name(service, month)}", body=body)
    ingest_month(con, session, settings, service, month, "b1")


@responses.activate
def test_clean_raw_data_passes(con, session, settings, tmp_path):
    _load_taxi(con, session, settings, tmp_path, "yellow", "2026-01")
    _load_taxi(con, session, settings, tmp_path, "green", "2026-01")
    responses.add(responses.GET, WEATHER_URL, json=_payload(_days(1, 10)))
    ingest_weather(con, session, settings, "b1", today=date(2026, 1, 16))

    results = run_checks(con, settings)

    assert all(r.passed for r in results if r.severity == "error")


@responses.activate
def test_null_pickups_fail_the_run(con, session, settings, tmp_path):
    _load_taxi(con, session, settings, tmp_path, "yellow", "2026-01", null_pickups=2)
    responses.add(responses.GET, WEATHER_URL, json=_payload(_days(1, 10)))
    ingest_weather(con, session, settings, "b1", today=date(2026, 1, 16))

    with pytest.raises(DataQualityError, match="pickup_not_null"):
        run_checks(con, settings)


def test_weather_gap_is_detected(con, settings):
    from ingestion.weather import ensure_table, load_rows

    ensure_table(con, settings.weather.daily_variables)
    rows = [("nyc", date(2026, 1, d), 1, 5.0, 0.0) for d in (1, 2, 5)]
    load_rows(con, rows, settings.weather.daily_variables, "nyc",
              date(2026, 1, 1), date(2026, 1, 5), "f.json", "b1")

    gap = {r.name: r for r in check_weather(con, "nyc")}["weather_daily.no_gaps"]
    assert not gap.passed and "2 missing days" in gap.detail
