import json
import logging
from datetime import date, timedelta

import duckdb
import pytest
import requests
import responses

from ingestion.config import load_settings
from pipeline import logs
from pipeline.retry import is_transient, with_retry
from pipeline.run import RunOptions, Step, build_steps, run_pipeline
from tests.sample_data import GOOD_TRIPS, WEATHER_VARS, _write_trips
from tests.test_dbt_warehouse import DBT


def _http_error(status):
    resp = requests.Response()
    resp.status_code = status
    return requests.HTTPError(f"{status}", response=resp)


@pytest.mark.parametrize("exc, expected", [
    (requests.ConnectionError("reset"), True),
    (requests.Timeout("slow"), True),
    (_http_error(503), True),
    (_http_error(429), True),
    (_http_error(404), False),
    (ValueError("bad data"), False),
])
def test_transient_classification(exc, expected):
    assert is_transient(exc) is expected


def test_retry_backs_off_exponentially_then_succeeds():
    calls, delays = [], []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise requests.ConnectionError("blip")
        return "ok"

    assert with_retry(flaky, attempts=4, base_delay=2, sleep=delays.append) == "ok"
    assert delays == [2, 4]


def test_retry_does_not_retry_permanent_errors():
    delays = []
    with pytest.raises(ValueError):
        with_retry(lambda: (_ for _ in ()).throw(ValueError("bad")), attempts=3,
                   base_delay=1, sleep=delays.append)
    assert delays == []


def test_json_logs_carry_run_id_step_and_extra_fields(capsys):
    logs.configure(json_logs=True)
    logs.run_id_var.set("run-1")
    logs.step_var.set("ingest_taxi")
    logging.getLogger("t").info("hello", extra={"rows": 5})
    line = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert line["msg"] == "hello" and line["run_id"] == "run-1"
    assert line["step"] == "ingest_taxi" and line["rows"] == 5
    logs.run_id_var.set(None)
    logs.step_var.set(None)


def _run_log(settings):
    with duckdb.connect(str(settings.duckdb_path), read_only=True) as con:
        return con.execute("SELECT step, status, attempts FROM ops.run_log ORDER BY rowid").fetchall()


def test_failure_stops_the_run_and_later_steps_are_skipped(settings):
    def boom():
        raise ValueError("raw check failed")

    steps = [Step("a", lambda: None), Step("b", boom, attempts=3), Step("c", lambda: None)]
    summary = run_pipeline(settings, RunOptions(), steps=steps, sleep=lambda s: None)

    assert summary.status == "failed"
    assert _run_log(settings) == [
        ("a", "success", 1), ("b", "failed", 1), ("c", "skipped", 0), ("pipeline", "failed", 1)]


def test_transient_failure_is_retried_within_the_run(settings):
    attempts = []

    def flaky():
        attempts.append(1)
        if len(attempts) == 1:
            raise requests.ConnectionError("blip")

    summary = run_pipeline(settings, RunOptions(), steps=[Step("x", flaky, attempts=2)],
                           sleep=lambda s: None)
    assert summary.status == "success"
    assert _run_log(settings)[0] == ("x", "success", 2)


# ---- end to end: real steps, real dbt, mocked HTTP -------------------------------------

def _weather_payload(start: date, end: date) -> dict:
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    daily = {"time": [d.isoformat() for d in days]}
    for v in WEATHER_VARS:
        daily[v] = [3 if v == "weather_code" else 5.0 + (i % 7) for i in range(len(days))]
    return {"daily": daily}


@pytest.mark.skipif(DBT is None, reason="dbt is not installed")
@responses.activate
def test_full_pipeline_end_to_end_and_rerun(tmp_path, settings, monkeypatch):
    # Settings for the e2e run: the full weather variable list the dbt models expect.
    config = (tmp_path / "pipeline.toml").read_text().replace(
        'daily_variables = ["weather_code", "temperature_2m_max", "precipitation_sum"]',
        "daily_variables = " + json.dumps(list(WEATHER_VARS)),
    ).replace('end_month = "2026-02"', 'end_month = "2026-01"')
    (tmp_path / "pipeline.toml").write_text(config)
    settings = load_settings(tmp_path / "pipeline.toml")

    for service in ("yellow", "green"):
        path = tmp_path / "src" / f"{service}.parquet"
        _write_trips(path, service, "2026-01")
        responses.add(responses.GET, f"https://tlc.test/trip-data/{service}_tripdata_2026-01.parquet",
                      body=path.read_bytes())
    end = date.today() - timedelta(days=6)
    responses.add(responses.GET, "https://weather.test/v1/archive",
                  json=_weather_payload(date(2026, 1, 1), end))

    opts = RunOptions(json_logs=False)
    first = run_pipeline(settings, opts, steps=build_steps(settings, "e2e", opts))
    assert first.status == "success", [s.error for s in first.steps]

    second = run_pipeline(settings, opts, steps=build_steps(settings, "e2e2", opts))
    assert second.status == "success", [s.error for s in second.steps]

    with duckdb.connect(str(settings.duckdb_path), read_only=True) as con:
        assert con.execute("select count(*) from marts.fct_trips").fetchone()[0] == 2 * GOOD_TRIPS
        statuses = con.execute(
            "select status, count(*) from ops.run_log where step = 'pipeline' group by 1").fetchall()
    assert statuses == [("success", 2)]
