"""Smoke test: the dashboard renders against a real dbt-built warehouse without errors."""

from __future__ import annotations

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

from tests.test_dbt_warehouse import DBT, PROJECT, REPO, dbt, warehouse  # noqa: E402,F401

pytestmark = pytest.mark.skipif(DBT is None, reason="dbt is not installed")


def test_dashboard_renders_all_sections(warehouse):  # noqa: F811
    dbt("build")
    app = AppTest.from_file(str(REPO / "dashboard" / "app.py"), default_timeout=60).run()

    assert not app.exception, [e.value for e in app.exception]
    headers = [h.value for h in app.header]
    assert any(h.startswith("A.") for h in headers) and any(h.startswith("B.") for h in headers)
    assert app.metric[0].value == "800"  # 4 sample files x 200 clean trips


def test_dashboard_explains_missing_warehouse(tmp_path, monkeypatch):
    monkeypatch.setenv("PIPELINE_DUCKDB_PATH", str(tmp_path / "missing.duckdb"))
    app = AppTest.from_file(str(REPO / "dashboard" / "app.py"), default_timeout=30).run()
    assert not app.exception
    assert "No warehouse found" in app.warning[0].value
