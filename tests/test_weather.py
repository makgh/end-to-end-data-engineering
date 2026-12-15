from datetime import date

import pytest
import requests
import responses

from ingestion.weather import WeatherPayloadError, ingest_weather, parse_rows

URL = "https://weather.test/v1/archive"
VARS = ("weather_code", "temperature_2m_max", "precipitation_sum")


def _payload(days, nulls_at_end=0):
    n = len(days)
    def col(values):
        return values[: n - nulls_at_end] + [None] * nulls_at_end
    return {
        "daily": {
            "time": days,
            "weather_code": col([3] * n),
            "temperature_2m_max": col([float(i) for i in range(n)]),
            "precipitation_sum": col([0.5] * n),
        }
    }


def _days(start_day, end_day, month="01"):
    return [f"2026-{month}-{d:02d}" for d in range(start_day, end_day + 1)]


@responses.activate
def test_first_run_starts_at_start_date_then_continues_from_watermark(con, session, settings):
    # today = Jan 16, lag 6 -> first window Jan 1..Jan 10
    responses.add(responses.GET, URL, json=_payload(_days(1, 10)))
    first = ingest_weather(con, session, settings, "b1", today=date(2026, 1, 16))
    assert (first.start, first.end, first.row_count) == (date(2026, 1, 1), date(2026, 1, 10), 10)
    assert "start_date=2026-01-01" in responses.calls[0].request.url

    # two days later -> only Jan 11..12 are requested
    responses.add(responses.GET, URL, json=_payload(_days(11, 12)))
    second = ingest_weather(con, session, settings, "b2", today=date(2026, 1, 18))
    assert (second.start, second.end) == (date(2026, 1, 11), date(2026, 1, 12))
    assert "start_date=2026-01-11" in responses.calls[1].request.url
    assert con.execute("SELECT count(*), count(DISTINCT date) FROM raw.weather_daily").fetchone() == (12, 12)
    assert (settings.raw_dir / "weather" / "nyc" / "daily_20260111_20260112.json").exists()


@responses.activate
def test_up_to_date_makes_no_request(con, session, settings):
    responses.add(responses.GET, URL, json=_payload(_days(1, 10)))
    ingest_weather(con, session, settings, "b1", today=date(2026, 1, 16))

    result = ingest_weather(con, session, settings, "b2", today=date(2026, 1, 16))

    assert result.status == "up_to_date"
    assert len(responses.calls) == 1


@responses.activate
def test_trailing_null_days_are_not_loaded_so_they_are_retried(con, session, settings):
    responses.add(responses.GET, URL, json=_payload(_days(1, 10), nulls_at_end=2))
    ingest_weather(con, session, settings, "b1", today=date(2026, 1, 16))
    assert con.execute("SELECT max(date) FROM raw.weather_daily").fetchone()[0] == date(2026, 1, 8)

    responses.add(responses.GET, URL, json=_payload(_days(9, 10)))
    again = ingest_weather(con, session, settings, "b2", today=date(2026, 1, 16))
    assert again.start == date(2026, 1, 9)


@responses.activate
def test_api_error_reason_is_surfaced_and_logged(con, session, settings):
    responses.add(responses.GET, URL, status=400, json={"error": True, "reason": "bad date"})

    with pytest.raises(requests.HTTPError, match="bad date"):
        ingest_weather(con, session, settings, "b1", today=date(2026, 1, 16))
    assert con.execute("SELECT status FROM raw.load_log").fetchone() == ("failed",)


def test_payload_missing_variable_is_rejected():
    payload = _payload(_days(1, 3))
    del payload["daily"]["precipitation_sum"]
    with pytest.raises(WeatherPayloadError, match="precipitation_sum"):
        parse_rows(payload, VARS, "nyc")


def test_payload_ragged_arrays_are_rejected():
    payload = _payload(_days(1, 3))
    payload["daily"]["weather_code"].pop()
    with pytest.raises(WeatherPayloadError):
        parse_rows(payload, VARS, "nyc")
