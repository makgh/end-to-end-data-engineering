"""Load pipeline settings from config/pipeline.toml, with environment overrides.

The TOML file holds the defaults that live in git. Environment variables
(PIPELINE_*) override them per machine or per CI run, so nothing about a
specific environment has to be committed.
"""

from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = REPO_ROOT / "config" / "pipeline.toml"

SUPPORTED_BACKENDS = ("local",)
SUPPORTED_SERVICES = ("yellow", "green")


class ConfigError(ValueError):
    """Raised when the configuration is invalid. Fails the run before any work starts."""


@dataclass(frozen=True)
class HttpSettings:
    timeout_seconds: float
    max_retries: int
    backoff_factor: float


@dataclass(frozen=True)
class TaxiSettings:
    base_url: str
    services: tuple[str, ...]
    start_month: str
    end_month: str


@dataclass(frozen=True)
class WeatherSettings:
    base_url: str
    location_name: str
    latitude: float
    longitude: float
    timezone: str
    start_date: date
    lag_days: int
    daily_variables: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class Settings:
    storage_backend: str
    raw_dir: Path
    duckdb_path: Path
    taxi: TaxiSettings
    weather: WeatherSettings
    http: HttpSettings


def _env(name: str, default):
    value = os.environ.get(name)
    return default if value in (None, "") else value


def _resolve(path_str: str) -> Path:
    path = Path(path_str)
    return path if path.is_absolute() else REPO_ROOT / path


def load_settings(config_path: Path | None = None) -> Settings:
    path = config_path or Path(_env("PIPELINE_CONFIG", DEFAULT_CONFIG_PATH))
    try:
        raw = tomllib.loads(Path(path).read_text())
    except FileNotFoundError as exc:
        raise ConfigError(f"Config file not found: {path}") from exc

    storage = raw["storage"]
    taxi = raw["taxi"]
    weather = raw["weather"]
    http = raw["http"]

    backend = _env("PIPELINE_STORAGE_BACKEND", storage["backend"])
    if backend not in SUPPORTED_BACKENDS:
        raise ConfigError(
            f"Storage backend {backend!r} is not available yet; supported: {SUPPORTED_BACKENDS}"
        )

    services_env = os.environ.get("PIPELINE_TAXI_SERVICES")
    services = (
        tuple(s.strip() for s in services_env.split(",") if s.strip())
        if services_env
        else tuple(taxi["services"])
    )
    unknown = set(services) - set(SUPPORTED_SERVICES)
    if unknown or not services:
        raise ConfigError(f"Unsupported taxi services {sorted(unknown)}; use {SUPPORTED_SERVICES}")

    taxi_settings = TaxiSettings(
        base_url=taxi["base_url"].rstrip("/"),
        services=services,
        start_month=_env("PIPELINE_TAXI_START_MONTH", taxi["start_month"]),
        end_month=_env("PIPELINE_TAXI_END_MONTH", taxi["end_month"]),
    )
    # Validate the month window early, so a typo fails before any download.
    from ingestion.months import month_range

    month_range(taxi_settings.start_month, taxi_settings.end_month)

    return Settings(
        storage_backend=backend,
        raw_dir=_resolve(_env("PIPELINE_RAW_DIR", storage["raw_dir"])),
        duckdb_path=_resolve(_env("PIPELINE_DUCKDB_PATH", storage["duckdb_path"])),
        taxi=taxi_settings,
        weather=WeatherSettings(
            base_url=weather["base_url"],
            location_name=weather["location_name"],
            latitude=float(weather["latitude"]),
            longitude=float(weather["longitude"]),
            timezone=weather["timezone"],
            start_date=date.fromisoformat(
                str(_env("PIPELINE_WEATHER_START_DATE", weather["start_date"]))
            ),
            lag_days=int(weather["lag_days"]),
            daily_variables=tuple(weather["daily_variables"]),
        ),
        http=HttpSettings(
            timeout_seconds=float(http["timeout_seconds"]),
            max_retries=int(http["max_retries"]),
            backoff_factor=float(http["backoff_factor"]),
        ),
    )
