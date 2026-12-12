"""Tests for OpenWeatherMap API client, retries, rate limits, caching, and offline mode."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest
import requests

from config.settings import build_settings
from ingestion.common.retry import RetryError, retry_with_backoff
from ingestion.weather.client import WeatherAPIError, WeatherClient
from ingestion.weather.location_mapper import LocationMapper


def _fake_response(status_code: int, json_body: dict | None = None, headers: dict | None = None):
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.json.return_value = json_body or {}
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.HTTPError(f"HTTP {status_code}")
    return resp


def test_retry_with_backoff_recovers_after_transient_failures():
    attempts = {"count": 0}

    def flaky():
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise RuntimeError("transient glitch")
        return "ok"

    sleeps: list[float] = []
    result = retry_with_backoff(
        flaky,
        max_retries=3,
        base_delay_seconds=0.1,
        jitter=False,
        sleep_fn=sleeps.append,
    )
    assert result == "ok"
    assert attempts["count"] == 3
    assert sleeps == [0.1, 0.2]


def test_retry_with_backoff_raises_after_exhaustion():
    with pytest.raises(RetryError):
        retry_with_backoff(
            lambda: (_ for _ in ()).throw(RuntimeError("always fails")),
            max_retries=2,
            base_delay_seconds=0.01,
            sleep_fn=lambda _: None,
        )


def test_weather_live_api_retries_on_429_and_500_and_caches(tmp_path: Path):
    settings = build_settings(
        OMNIPULSE_DATA_DIR=tmp_path / "data",
        OMNIPULSE_WEATHER_MODE="live",
        OPENWEATHER_API_KEY="test-key-123",
        OMNIPULSE_WEATHER_MAX_RETRIES=3,
    )
    settings.ensure_directories()

    valid_payload = {
        "coord": {"lon": 77.59, "lat": 12.97},
        "weather": [{"id": 500, "main": "Rain", "description": "light rain"}],
        "main": {"temp": 24.5, "humidity": 82},
        "wind": {"speed": 4.2},
        "rain": {"1h": 2.4},
        "dt": 1792065600,
        "sys": {"country": "IN"},
        "name": "Bengaluru",
    }

    calls = {"n": 0}

    def mock_get(url, params=None, timeout=10):
        calls["n"] += 1
        if calls["n"] == 1:
            return _fake_response(429, headers={"Retry-After": "0"})
        if calls["n"] == 2:
            return _fake_response(500)
        return _fake_response(200, json_body=dict(valid_payload))

    client = WeatherClient(settings=settings, http_get=mock_get, sleep_fn=lambda _: None)
    res1 = client.fetch_for_cities_and_dates(
        [("Bangalore", "2026-10-15"), ("Bengaluru", "2026-10-15")],
        batch_id="b_weather_1",
    )
    assert res1.api_calls == 1
    assert len(res1.normalized_records) == 1
    assert res1.normalized_records[0]["city"] == "Bengaluru"
    assert res1.normalized_records[0]["precipitation_mm"] == 2.4

    # Second call for same city/date hits local cache (0 additional API calls)
    res2 = client.fetch_for_cities_and_dates(
        [("BLR", "2026-10-15")],
        batch_id="b_weather_2",
    )
    assert res2.api_calls == 0
    assert res2.cache_hits == 1


def test_weather_live_api_401_does_not_retry_and_records_failure(tmp_path: Path):
    settings = build_settings(
        OMNIPULSE_DATA_DIR=tmp_path / "data",
        OMNIPULSE_WEATHER_MODE="live",
        OPENWEATHER_API_KEY="bad-key",
        OMNIPULSE_WEATHER_MAX_RETRIES=3,
    )
    settings.ensure_directories()
    calls = {"n": 0}

    def mock_get(url, params=None, timeout=10):
        calls["n"] += 1
        return _fake_response(401)

    client = WeatherClient(settings=settings, http_get=mock_get, sleep_fn=lambda _: None)
    res = client.fetch_for_cities_and_dates([("Mumbai", "2026-10-15")], batch_id="b_auth_fail")
    assert calls["n"] == 1
    assert len(res.failures) == 1
    assert len(res.normalized_records) == 0


def test_location_mapper_aliases_and_pincodes():
    mapper = LocationMapper()
    assert mapper.resolve(city="Bombay").canonical_city == "Mumbai"
    assert mapper.resolve(city="blr").canonical_city == "Bengaluru"
    assert mapper.resolve(pincode="500001").canonical_city == "Hyderabad"


def test_weather_api_key_redacted_from_failure_messages(tmp_path: Path):
    secret = "SUPER_SECRET_OWM_KEY_999"
    settings = build_settings(
        OMNIPULSE_DATA_DIR=tmp_path / "data",
        OMNIPULSE_WEATHER_MODE="live",
        OPENWEATHER_API_KEY=secret,
        OMNIPULSE_WEATHER_MAX_RETRIES=0,
    )
    settings.ensure_directories()

    def failing_get(url, params=None, timeout=10):
        raise requests.ConnectionError(
            f"Connection failed for https://api.openweathermap.org/data/2.5/weather?q=Mumbai&appid={secret}"
        )

    client = WeatherClient(settings=settings, http_get=failing_get, sleep_fn=lambda _: None)
    res = client.fetch_for_cities_and_dates([("Mumbai", "2026-10-15")], batch_id="b_redact")
    assert len(res.failures) == 1
    assert secret not in res.failures[0]["reason"]
    assert "***" in res.failures[0]["reason"]
