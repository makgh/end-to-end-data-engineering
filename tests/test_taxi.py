import responses

from ingestion.taxi import file_name, ingest_month, raw_file_path
from tests.conftest import make_trip_parquet

URL = "https://tlc.test/trip-data/{}"


def _mock_file(tmp_path, service, month, **kwargs):
    body = make_trip_parquet(tmp_path / "src" / file_name(service, month), month, service=service, **kwargs)
    responses.add(responses.GET, URL.format(file_name(service, month)), body=body, status=200)


def _count(con, table, month=None):
    sql = f"SELECT count(*) FROM raw.{table}"
    params = []
    if month:
        sql += " WHERE _source_file LIKE ?"
        params = [f"%{month}%"]
    return con.execute(sql, params).fetchone()[0]


@responses.activate
def test_downloads_and_loads_month_with_lineage(con, session, settings, tmp_path):
    _mock_file(tmp_path, "yellow", "2026-01", rows=7)

    result = ingest_month(con, session, settings, "yellow", "2026-01", "batch-1")

    assert result.status == "loaded" and result.row_count == 7
    assert raw_file_path(settings.raw_dir, "yellow", "2026-01").exists()
    source, batch = con.execute(
        "SELECT DISTINCT _source_file, _batch_id FROM raw.yellow_trips"
    ).fetchone()
    assert (source, batch) == ("yellow_tripdata_2026-01.parquet", "batch-1")
    log = con.execute("SELECT status, row_count FROM raw.load_log").fetchall()
    assert log == [("loaded", 7)]


@responses.activate
def test_rerun_skips_and_force_reload_does_not_duplicate(con, session, settings, tmp_path):
    _mock_file(tmp_path, "yellow", "2026-01", rows=5)
    ingest_month(con, session, settings, "yellow", "2026-01", "b1")

    assert ingest_month(con, session, settings, "yellow", "2026-01", "b2").status == "skipped"
    forced = ingest_month(con, session, settings, "yellow", "2026-01", "b3", force=True)

    assert forced.status == "loaded"
    assert _count(con, "yellow_trips") == 5  # replaced, not appended
    assert con.execute("SELECT DISTINCT _batch_id FROM raw.yellow_trips").fetchall() == [("b3",)]


@responses.activate
def test_months_accumulate_and_schema_drift_adds_column(con, session, settings, tmp_path):
    _mock_file(tmp_path, "yellow", "2026-01", rows=3)
    _mock_file(tmp_path, "yellow", "2026-02", rows=4, extra_column=True)

    ingest_month(con, session, settings, "yellow", "2026-01", "b1")
    ingest_month(con, session, settings, "yellow", "2026-02", "b1")

    assert _count(con, "yellow_trips", "2026-01") == 3
    assert _count(con, "yellow_trips", "2026-02") == 4
    fees = con.execute(
        "SELECT count(cbd_congestion_fee) FROM raw.yellow_trips GROUP BY _source_file ORDER BY 1"
    ).fetchall()
    assert fees == [(0,), (4,)]  # old month NULL, new month filled


@responses.activate
def test_unpublished_month_is_not_a_failure(con, session, settings):
    responses.add(responses.GET, URL.format(file_name("green", "2026-12")), status=403)

    result = ingest_month(con, session, settings, "green", "2026-12", "b1")

    assert result.status == "not_published"
    assert con.execute("SELECT status FROM raw.load_log").fetchone() == ("not_published",)
    assert not raw_file_path(settings.raw_dir, "green", "2026-12").exists()


@responses.activate
def test_server_error_fails_and_is_logged(con, session, settings):
    responses.add(responses.GET, URL.format(file_name("green", "2026-01")), status=500)

    try:
        ingest_month(con, session, settings, "green", "2026-01", "b1")
        raised = False
    except Exception:
        raised = True

    assert raised
    assert con.execute("SELECT status FROM raw.load_log").fetchone() == ("failed",)
    assert not raw_file_path(settings.raw_dir, "green", "2026-01").exists()


@responses.activate
def test_status_command_prints_tables_and_loads(settings, tmp_path, monkeypatch, capsys):
    from ingestion.__main__ import main

    monkeypatch.setenv("PIPELINE_CONFIG", str(tmp_path / "pipeline.toml"))
    _mock_file(tmp_path, "green", "2026-01", rows=3)
    assert main(["taxi", "--services", "green", "--months", "2026-01"]) == 0
    assert main(["status"]) == 0
    out = capsys.readouterr().out
    assert "raw.green_trips" in out and "loaded" in out
