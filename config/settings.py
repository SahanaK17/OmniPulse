"""Centralized, environment-driven configuration for OmniPulse."""

from __future__ import annotations

import json
import os
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


PROJECT_ROOT = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    """Runtime settings loaded from environment variables and `.env`."""

    model_config = SettingsConfigDict(
        env_file=str(PROJECT_ROOT / ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Runtime & Engine
    omnipulse_env: str = Field(default="local", alias="OMNIPULSE_ENV")
    omnipulse_engine: Literal["auto", "spark", "local"] = Field(
        default="auto", alias="OMNIPULSE_ENGINE"
    )
    omnipulse_log_level: str = Field(default="INFO", alias="OMNIPULSE_LOG_LEVEL")
    omnipulse_data_dir: Path = Field(default=PROJECT_ROOT / "data", alias="OMNIPULSE_DATA_DIR")
    omnipulse_sample_dir: Path = Field(
        default=PROJECT_ROOT / "sample_data", alias="OMNIPULSE_SAMPLE_DIR"
    )
    omnipulse_log_dir: Path = Field(default=PROJECT_ROOT / "logs", alias="OMNIPULSE_LOG_DIR")

    # OpenWeatherMap API
    openweather_api_key: str = Field(default="", alias="OPENWEATHER_API_KEY")
    openweather_base_url: str = Field(
        default="https://api.openweathermap.org/data/2.5/weather",
        alias="OPENWEATHER_BASE_URL",
    )
    omnipulse_weather_mode: Literal["auto", "live", "offline"] = Field(
        default="offline", alias="OMNIPULSE_WEATHER_MODE"
    )
    omnipulse_weather_timeout_seconds: float = Field(
        default=10.0, alias="OMNIPULSE_WEATHER_TIMEOUT_SECONDS"
    )
    omnipulse_weather_max_retries: int = Field(
        default=3, alias="OMNIPULSE_WEATHER_MAX_RETRIES"
    )
    omnipulse_weather_cache_ttl_minutes: int = Field(
        default=60, alias="OMNIPULSE_WEATHER_CACHE_TTL_MINUTES"
    )

    # PostgreSQL Data Warehouse
    postgres_host: str = Field(default="localhost", alias="POSTGRES_HOST")
    postgres_port: int = Field(default=5432, alias="POSTGRES_PORT")
    postgres_db: str = Field(default="omnipulse_dw", alias="POSTGRES_DB")
    postgres_user: str = Field(default="omnipulse", alias="POSTGRES_USER")
    postgres_password: str = Field(
        default="omnipulse_dev_password", alias="POSTGRES_PASSWORD"
    )
    postgres_schema: str = Field(default="warehouse", alias="POSTGRES_SCHEMA")

    # Orchestration & Data Quality
    omnipulse_schedule_interval_seconds: int = Field(
        default=300, alias="OMNIPULSE_SCHEDULE_INTERVAL_SECONDS"
    )
    omnipulse_max_stage_retries: int = Field(default=2, alias="OMNIPULSE_MAX_STAGE_RETRIES")
    omnipulse_count_anomaly_threshold: float = Field(
        default=0.5, alias="OMNIPULSE_COUNT_ANOMALY_THRESHOLD"
    )

    @property
    def bronze_dir(self) -> Path:
        return Path(self.omnipulse_data_dir) / "bronze"

    @property
    def silver_dir(self) -> Path:
        return Path(self.omnipulse_data_dir) / "silver"

    @property
    def quarantine_dir(self) -> Path:
        return Path(self.omnipulse_data_dir) / "quarantine"

    @property
    def gold_dir(self) -> Path:
        return Path(self.omnipulse_data_dir) / "gold"

    @property
    def reports_dir(self) -> Path:
        return Path(self.omnipulse_data_dir) / "reports"

    @property
    def checkpoints_dir(self) -> Path:
        return Path(self.omnipulse_data_dir) / "checkpoints"

    @property
    def weather_cache_dir(self) -> Path:
        return Path(self.omnipulse_data_dir) / "weather_cache"

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    def ensure_directories(self) -> None:
        """Create required runtime directories if they do not exist."""
        for path in (
            self.omnipulse_data_dir,
            self.omnipulse_log_dir,
            self.bronze_dir,
            self.silver_dir,
            self.quarantine_dir,
            self.gold_dir,
            self.reports_dir,
            self.checkpoints_dir,
            self.weather_cache_dir,
        ):
            Path(path).mkdir(parents=True, exist_ok=True)

    def effective_weather_mode(self) -> Literal["live", "offline"]:
        """Resolve whether live API calls or offline simulation should be used."""
        if self.omnipulse_weather_mode == "offline":
            return "offline"
        key = (self.openweather_api_key or "").strip()
        if self.omnipulse_weather_mode == "live":
            if not key or key == "your_openweathermap_api_key_here":
                raise ValueError(
                    "OMNIPULSE_WEATHER_MODE='live' requires a valid OPENWEATHER_API_KEY."
                )
            return "live"
        if key and key != "your_openweathermap_api_key_here":
            return "live"
        return "offline"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached Settings instance."""
    return Settings()


def build_settings(**overrides: Any) -> Settings:
    """Build an isolated Settings instance (useful for tests and custom runs)."""
    return Settings(**overrides)


def load_location_catalog(catalog_path: Path | None = None) -> list[dict[str, Any]]:
    """Load canonical city/state/pincode to weather-station mapping."""
    path = catalog_path or (PROJECT_ROOT / "config" / "locations.json")
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    return data["locations"]


def resolve_execution_engine(preferred: str | None = None) -> Literal["spark", "local"]:
    """Determine whether PySpark + JVM is usable, else return 'local'."""
    mode = (preferred or os.getenv("OMNIPULSE_ENGINE", "auto")).lower()
    if mode == "local":
        return "local"
    try:
        import shutil
        import pyspark  # noqa: F401

        if shutil.which("java") is None and not os.getenv("JAVA_HOME"):
            if mode == "spark":
                raise RuntimeError("OMNIPULSE_ENGINE='spark' requested, but Java is unavailable.")
            return "local"
        return "spark"
    except ImportError:
        if mode == "spark":
            raise RuntimeError("OMNIPULSE_ENGINE='spark' requested, but pyspark is not installed.")
        return "local"
