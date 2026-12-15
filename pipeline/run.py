"""The pipeline runner: ingest -> raw checks -> dbt build -> source freshness.

Each step:
  * runs with the run id and step name attached to every log line (JSON logs),
  * is retried with exponential backoff when it fails for a transient reason,
  * is recorded in ops.run_log (one row per step plus one for the whole run).
The first failing step stops the run; later steps are recorded as skipped, and
the process exits non-zero so the scheduler marks the run as failed and alerts.
"""

from __future__ import annotations

import logging
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import duckdb

from ingestion.checks import run_checks
from ingestion.config import REPO_ROOT, Settings
from ingestion.http_client import build_session
from ingestion.months import month_range
from ingestion.taxi import ingest_month
from ingestion.warehouse import connect, new_batch_id, utc_now
from ingestion.weather import ingest_weather
from pipeline.logs import run_id_var, step_var
from pipeline.retry import with_retry

log = logging.getLogger("pipeline")

DBT_PROJECT_DIR = REPO_ROOT / "warehouse"
OPS_SCHEMA = "ops"


class DbtError(RuntimeError):
    pass


@dataclass
class StepResult:
    name: str
    status: str = "skipped"  # success | failed | skipped
    attempts: int = 0
    started_at: datetime | None = None
    finished_at: datetime | None = None
    error: str | None = None

    @property
    def duration_s(self) -> float | None:
        if self.started_at and self.finished_at:
            return round((self.finished_at - self.started_at).total_seconds(), 2)
        return None


@dataclass
class RunOptions:
    months: list[str] | None = None        # None -> the config window
    services: list[str] | None = None      # None -> from config
    force: bool = False                    # reload months that are already loaded
    full_refresh: bool = False             # rebuild incremental dbt models
    skip_dbt: bool = False
    json_logs: bool = True


@dataclass
class RunSummary:
    run_id: str
    status: str
    steps: list[StepResult] = field(default_factory=list)


@dataclass(frozen=True)
class Step:
    name: str
    fn: Callable[[], None]
    attempts: int = 1
    base_delay_s: float = 10.0


def ensure_run_log(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {OPS_SCHEMA}")
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {OPS_SCHEMA}.run_log (
            run_id       VARCHAR NOT NULL,
            step         VARCHAR NOT NULL,
            status       VARCHAR NOT NULL,
            attempts     INTEGER,
            started_at   TIMESTAMPTZ,
            finished_at  TIMESTAMPTZ,
            duration_s   DOUBLE,
            error        VARCHAR,
            options      VARCHAR
        )
        """
    )


def record(settings: Settings, run_id: str, result: StepResult, options: str) -> None:
    # Short-lived connection: dbt runs in a subprocess and needs the file lock.
    con = connect(settings.duckdb_path)
    try:
        ensure_run_log(con)
        con.execute(
            f"INSERT INTO {OPS_SCHEMA}.run_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [run_id, result.name, result.status, result.attempts, result.started_at,
             result.finished_at, result.duration_s, result.error, options],
        )
    finally:
        con.close()


def run_dbt(settings: Settings, args: list[str], json_logs: bool) -> None:
    # Prefer the dbt installed next to this Python (the project venv).
    dbt_bin = shutil.which("dbt", path=str(Path(sys.executable).parent)) or "dbt"
    cmd = [dbt_bin, *args, "--project-dir", str(DBT_PROJECT_DIR), "--profiles-dir", str(DBT_PROJECT_DIR)]
    if json_logs:
        cmd[1:1] = ["--log-format", "json"]
    env = {**os.environ, "PIPELINE_DUCKDB_PATH": str(settings.duckdb_path)}
    log.info("running dbt", extra={"command": " ".join(args)})
    completed = subprocess.run(cmd, cwd=REPO_ROOT, env=env, check=False)
    if completed.returncode != 0:
        raise DbtError(f"dbt {' '.join(args)} exited with code {completed.returncode}")


def build_steps(settings: Settings, run_id: str, opts: RunOptions,
                dbt: Callable[[Settings, list[str], bool], None] = run_dbt) -> list[Step]:
    months = opts.months or month_range(settings.taxi.start_month, settings.taxi.end_month)
    services = opts.services or list(settings.taxi.services)

    def ingest_taxi() -> None:
        con, session = connect(settings.duckdb_path), build_session(settings.http)
        try:
            for service in services:
                for month in months:
                    ingest_month(con, session, settings, service, month, run_id, force=opts.force)
        finally:
            session.close()
            con.close()

    def ingest_weather_step() -> None:
        con, session = connect(settings.duckdb_path), build_session(settings.http)
        try:
            ingest_weather(con, session, settings, run_id)
        finally:
            session.close()
            con.close()

    def raw_checks() -> None:
        con = connect(settings.duckdb_path)
        try:
            run_checks(con, settings)
        finally:
            con.close()

    steps = [
        Step("ingest_taxi", ingest_taxi, attempts=3),
        Step("ingest_weather", ingest_weather_step, attempts=3),
        Step("raw_checks", raw_checks),
    ]
    if not opts.skip_dbt:
        build_args = ["build", "--full-refresh"] if opts.full_refresh else ["build"]
        steps += [
            Step("dbt_build", lambda: dbt(settings, build_args, opts.json_logs)),
            Step("dbt_source_freshness", lambda: dbt(settings, ["source", "freshness"], opts.json_logs)),
        ]
        # Optional serving copy in Postgres (docker-compose sets the DSN).
        dsn = os.environ.get("PIPELINE_POSTGRES_DSN")
        if dsn:
            from pipeline.export_postgres import export_marts

            steps.append(Step("export_postgres", lambda: export_marts(settings.duckdb_path, dsn),
                              attempts=3, base_delay_s=5.0))
    return steps


def run_pipeline(settings: Settings, opts: RunOptions, *, steps: list[Step] | None = None,
                 sleep: Callable[[float], None] = time.sleep) -> RunSummary:
    run_id = new_batch_id()
    run_id_var.set(run_id)
    options = (f"months={opts.months or 'config'} services={opts.services or 'config'} "
               f"force={opts.force} full_refresh={opts.full_refresh} skip_dbt={opts.skip_dbt}")
    steps = steps if steps is not None else build_steps(settings, run_id, opts)
    summary = RunSummary(run_id, "running", [StepResult(s.name) for s in steps])
    run_result = StepResult("pipeline", started_at=utc_now())
    log.info("run started", extra={"options": options, "warehouse": str(settings.duckdb_path)})

    failed = False
    for step, result in zip(steps, summary.steps):
        if failed:
            record(settings, run_id, result, options)  # stays "skipped"
            continue
        step_var.set(step.name)
        result.started_at = utc_now()

        def count_attempt(n: int, r: StepResult = result) -> None:
            r.attempts = n

        try:
            with_retry(step.fn, attempts=step.attempts, base_delay=step.base_delay_s,
                       on_attempt=count_attempt, sleep=sleep)
            result.status = "success"
        except Exception as exc:
            result.status, result.error, failed = "failed", f"{type(exc).__name__}: {exc}", True
            log.exception("step failed")
        result.finished_at = utc_now()
        log.info("step finished", extra={"status": result.status, "attempts": result.attempts,
                                          "duration_s": result.duration_s})
        record(settings, run_id, result, options)
    step_var.set(None)

    summary.status = "failed" if failed else "success"
    run_result.status, run_result.finished_at = summary.status, utc_now()
    run_result.attempts = 1
    run_result.error = next((s.error for s in summary.steps if s.error), None)
    record(settings, run_id, run_result, options)
    log.info("run finished", extra={"status": summary.status, "duration_s": run_result.duration_s})
    write_github_summary(summary, run_result)
    return summary


def write_github_summary(summary: RunSummary, run_result: StepResult) -> None:
    """On GitHub Actions, show a step table on the run's summary page."""
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    icon = {"success": "✅", "failed": "❌", "skipped": "⏭️"}
    lines = [
        f"## Pipeline run `{summary.run_id}`: {icon.get(summary.status, '')} {summary.status}",
        "",
        "| Step | Status | Attempts | Seconds | Error |",
        "|---|---|---|---|---|",
    ]
    for s in summary.steps:
        error = (s.error or "").replace("|", "\\|")[:200]
        lines.append(f"| {s.name} | {icon.get(s.status, '')} {s.status} | {s.attempts} "
                     f"| {s.duration_s if s.duration_s is not None else ''} | {error} |")
    lines.append(f"\nTotal: {run_result.duration_s} s")
    with Path(path).open("a") as fh:
        fh.write("\n".join(lines) + "\n")
