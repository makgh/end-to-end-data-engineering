import pytest

from ingestion.config import ConfigError, load_settings
from ingestion.http_client import build_session
from ingestion.months import month_range, parse_month


def test_month_range_is_inclusive_and_crosses_years():
    assert month_range("2025-11", "2026-02") == ["2025-11", "2025-12", "2026-01", "2026-02"]


@pytest.mark.parametrize("bad", ["2026-13", "2026-1", "26-01", "", "2026/01"])
def test_parse_month_rejects_bad_input(bad):
    with pytest.raises(ValueError):
        parse_month(bad)


def test_month_range_rejects_reversed_window():
    with pytest.raises(ValueError):
        month_range("2026-03", "2026-01")


def test_env_overrides_config(settings, monkeypatch, tmp_path):
    monkeypatch.setenv("PIPELINE_TAXI_SERVICES", "green")
    monkeypatch.setenv("PIPELINE_TAXI_END_MONTH", "2026-01")
    overridden = load_settings(tmp_path / "pipeline.toml")
    assert overridden.taxi.services == ("green",)
    assert overridden.taxi.end_month == "2026-01"


def test_unknown_storage_backend_fails_fast(monkeypatch, tmp_path, settings):
    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "ftp")
    with pytest.raises(ConfigError):
        load_settings(tmp_path / "pipeline.toml")


def test_session_retries_transient_errors(settings):
    session = build_session(settings.http)
    retry = session.get_adapter("https://example.com").max_retries
    assert 503 in retry.status_forcelist and 429 in retry.status_forcelist
    assert 404 not in retry.status_forcelist
