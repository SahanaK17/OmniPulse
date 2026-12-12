"""Pytest fixtures and isolated workspace helpers for OmniPulse tests."""

from __future__ import annotations

from pathlib import Path
import pytest

from config.settings import Settings, build_settings


@pytest.fixture
def isolated_settings(tmp_path: Path) -> Settings:
    """Provide an isolated Settings instance pointing to temporary directories."""
    settings = build_settings(
        OMNIPULSE_ENV="test",
        OMNIPULSE_ENGINE="local",
        OMNIPULSE_DATA_DIR=tmp_path / "data",
        OMNIPULSE_LOG_DIR=tmp_path / "logs",
        OMNIPULSE_WEATHER_MODE="offline",
        OMNIPULSE_MAX_STAGE_RETRIES=1,
    )
    settings.ensure_directories()
    return settings
