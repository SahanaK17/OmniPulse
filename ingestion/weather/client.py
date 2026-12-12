"""OpenWeatherMap API client with retries, rate-limit handling, caching, and offline simulator."""

from __future__ import annotations

import hashlib
import json
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import requests

from config.settings import Settings, get_settings
from ingestion.common.logging_utils import get_logger
from ingestion.common.retry import retry_with_backoff
from ingestion.common.schemas import validate_openweather_payload
from ingestion.weather.location_mapper import CanonicalLocation, LocationMapper

logger = get_logger("weather.client")


class WeatherAPIError(RuntimeError):
    """Non-retryable weather API error (e.g., invalid credentials or bad request)."""


class WeatherRateLimitError(RuntimeError):
    """Retryable HTTP 429 rate-limit error."""


class WeatherTransientError(RuntimeError):
    """Retryable network/5xx weather API error."""


@dataclass
class WeatherFetchResult:
    """Container for raw OpenWeatherMap JSON payloads and validated records."""

    batch_id: str
    fetched_at: str
    mode: str
    raw_payloads: list[dict[str, Any]] = field(default_factory=list)
    normalized_records: list[dict[str, Any]] = field(default_factory=list)
    failures: list[dict[str, Any]] = field(default_factory=list)
    cache_hits: int = 0
    api_calls: int = 0


class WeatherClient:
    """Fetches current or simulated weather observations for canonical delivery cities."""

    def __init__(
        self,
        settings: Settings | None = None,
        location_mapper: LocationMapper | None = None,
        http_get: Callable[..., requests.Response] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.settings = settings or get_settings()
        self.mapper = location_mapper or LocationMapper()
        self.http_get = http_get or requests.get
        self.sleep_fn = sleep_fn
        self._memory_cache: dict[str, tuple[float, dict[str, Any]]] = {}

    def _cache_file_path(self, city_key: str, date_str: str) -> Path:
        safe_city = re.sub(r"[^a-z0-9_]+", "_", city_key.lower()).strip("_")
        safe_date = re.sub(r"[^0-9-]+", "", date_str)
        return Path(self.settings.weather_cache_dir) / f"{safe_city}_{safe_date}.json"

    def _redact_secrets(self, text: str) -> str:
        """Strip API credentials from URLs and exception messages before logging."""
        redacted = re.sub(r"(appid=)[^&\s]+", r"\1***", text)
        key = (self.settings.openweather_api_key or "").strip()
        if key:
            redacted = redacted.replace(key, "***")
        return redacted

    def _get_cached_payload(self, city_key: str, date_str: str) -> dict[str, Any] | None:
        ttl_seconds = self.settings.omnipulse_weather_cache_ttl_minutes * 60
        mem_key = f"{city_key}:{date_str}"
        now = time.time()
        if mem_key in self._memory_cache:
            ts, payload = self._memory_cache[mem_key]
            if now - ts < ttl_seconds:
                return payload

        cache_path = self._cache_file_path(city_key, date_str)
        if cache_path.exists():
            age = now - cache_path.stat().st_mtime
            if age < ttl_seconds:
                with open(cache_path, "r", encoding="utf-8") as fh:
                    payload = json.load(fh)
                self._memory_cache[mem_key] = (now, payload)
                return payload
        return None

    def _write_cache_payload(self, city_key: str, date_str: str, payload: dict[str, Any]) -> None:
        cache_path = self._cache_file_path(city_key, date_str)
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        with open(cache_path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
        self._memory_cache[f"{city_key}:{date_str}"] = (time.time(), payload)

    @staticmethod
    def simulate_openweather_payload(
        location: CanonicalLocation,
        observation_dt: datetime,
    ) -> dict[str, Any]:
        """Generate a deterministic, realistic OpenWeatherMap JSON response for offline mode."""
        seed_input = f"{location.canonical_city}:{observation_dt.strftime('%Y-%m-%d')}"
        digest = int(hashlib.sha256(seed_input.encode("utf-8")).hexdigest()[:8], 16)

        conditions = [
            ("Clear", "clear sky", 0.0, 29.0, 48, 3.2),
            ("Clouds", "scattered clouds", 0.0, 26.5, 62, 4.1),
            ("Rain", "moderate rain", 4.6, 23.0, 86, 6.8),
            ("Drizzle", "light intensity drizzle", 1.4, 24.5, 78, 4.9),
            ("Thunderstorm", "thunderstorm with rain", 12.2, 22.0, 91, 9.4),
            ("Haze", "haze", 0.0, 31.0, 55, 2.5),
        ]
        cond, desc, base_rain, base_temp, base_hum, base_wind = conditions[digest % len(conditions)]
        temp = round(base_temp + ((digest % 7) - 3) * 0.7, 1)
        humidity = min(100, max(20, base_hum + ((digest // 7) % 9) - 4))
        wind_speed = round(max(0.5, base_wind + ((digest // 13) % 5) * 0.4), 1)
        rain_1h = round(base_rain + ((digest % 4) * 0.3 if base_rain > 0 else 0.0), 2)

        payload: dict[str, Any] = {
            "coord": {"lon": location.lon, "lat": location.lat},
            "weather": [{"id": 800, "main": cond, "description": desc}],
            "main": {
                "temp": temp,
                "feels_like": round(temp + 1.1, 1),
                "humidity": humidity,
                "pressure": 1012,
            },
            "wind": {"speed": wind_speed, "deg": (digest % 360)},
            "dt": int(observation_dt.replace(tzinfo=timezone.utc).timestamp()),
            "sys": {"country": location.country},
            "name": location.canonical_city,
            "_source_mode": "offline_simulated",
        }
        if rain_1h > 0:
            payload["rain"] = {"1h": rain_1h}
        return payload

    def _call_live_api(self, location: CanonicalLocation) -> dict[str, Any]:
        """Call OpenWeatherMap API with timeout, rate-limit handling, and exponential backoff."""
        params = {
            "q": location.owm_query,
            "appid": self.settings.openweather_api_key,
            "units": "metric",
        }

        def _do_request() -> dict[str, Any]:
            try:
                resp = self.http_get(
                    self.settings.openweather_base_url,
                    params=params,
                    timeout=self.settings.omnipulse_weather_timeout_seconds,
                )
            except requests.Timeout as exc:
                raise WeatherTransientError(
                    f"Weather API timeout for {location.canonical_city}"
                ) from exc
            except requests.RequestException as exc:
                raise WeatherTransientError(
                    f"Weather API network error: {self._redact_secrets(str(exc))}"
                ) from exc

            if resp.status_code == 429:
                retry_after = resp.headers.get("Retry-After")
                if retry_after and retry_after.isdigit():
                    self.sleep_fn(min(float(retry_after), 10.0))
                raise WeatherRateLimitError(
                    f"OpenWeatherMap rate limit exceeded (429) for {location.canonical_city}"
                )
            if resp.status_code in {401, 403, 404}:
                raise WeatherAPIError(
                    f"OpenWeatherMap rejected request ({resp.status_code}) for {location.canonical_city}"
                )
            if resp.status_code >= 500:
                raise WeatherTransientError(
                    f"OpenWeatherMap server error ({resp.status_code}) for {location.canonical_city}"
                )
            resp.raise_for_status()
            payload = resp.json()
            payload["_source_mode"] = "openweathermap_api"
            return payload

        return retry_with_backoff(
            _do_request,
            max_retries=self.settings.omnipulse_weather_max_retries,
            base_delay_seconds=0.5,
            retryable_exceptions=(WeatherRateLimitError, WeatherTransientError),
            non_retryable_exceptions=(WeatherAPIError,),
            sleep_fn=self.sleep_fn,
        )

    def fetch_for_cities_and_dates(
        self,
        city_dates: list[tuple[str, str]],
        batch_id: str,
        fixture_path: Path | None = None,
    ) -> WeatherFetchResult:
        """Fetch or simulate weather telemetry for deduplicated (canonical_city, YYYY-MM-DD) pairs.

        Avoids redundant API calls via cache and handles individual city failures gracefully.
        """
        mode = self.settings.effective_weather_mode()
        fetched_at = datetime.now(timezone.utc).isoformat()
        result = WeatherFetchResult(batch_id=batch_id, fetched_at=fetched_at, mode=mode)

        fixture_lookup: dict[tuple[str, str], dict[str, Any]] = {}
        if fixture_path and Path(fixture_path).exists():
            with open(fixture_path, "r", encoding="utf-8") as fh:
                raw_fixtures = json.load(fh)
            for item in raw_fixtures:
                c_name = str(item.get("name", "")).strip().lower()
                dt_val = datetime.fromtimestamp(float(item["dt"]), tz=timezone.utc).strftime("%Y-%m-%d")
                fixture_lookup[(c_name, dt_val)] = item

        unique_pairs = sorted(set(city_dates))
        seen_resolved: set[tuple[str, str]] = set()
        for raw_city, date_str in unique_pairs:
            loc = self.mapper.resolve(city=raw_city)
            if loc is None:
                result.failures.append(
                    {"city": raw_city, "date": date_str, "reason": "Unmapped delivery city"}
                )
                continue

            resolved_key = (loc.canonical_city, date_str)
            if resolved_key in seen_resolved:
                continue
            seen_resolved.add(resolved_key)

            cached = self._get_cached_payload(loc.canonical_city, date_str)
            if cached is not None:
                payload = cached
                result.cache_hits += 1
            elif mode == "live":
                try:
                    payload = self._call_live_api(loc)
                    result.api_calls += 1
                    self._write_cache_payload(loc.canonical_city, date_str, payload)
                except Exception as exc:
                    safe_err = self._redact_secrets(str(exc))
                    logger.error("Live weather fetch failed for %s: %s", loc.canonical_city, safe_err)
                    result.failures.append(
                        {"city": loc.canonical_city, "date": date_str, "reason": safe_err}
                    )
                    continue
            else:
                fx_key = (loc.canonical_city.lower(), date_str)
                if fx_key in fixture_lookup:
                    payload = dict(fixture_lookup[fx_key])
                    payload.setdefault("_source_mode", "offline_fixture")
                else:
                    obs_dt = datetime.strptime(date_str, "%Y-%m-%d").replace(
                        hour=12, tzinfo=timezone.utc
                    )
                    payload = self.simulate_openweather_payload(loc, obs_dt)
                self._write_cache_payload(loc.canonical_city, date_str, payload)

            try:
                normalized = validate_openweather_payload(
                    payload, canonical_city=loc.canonical_city, state=loc.state
                ).model_dump(mode="json")
            except Exception as exc:
                result.failures.append(
                    {"city": loc.canonical_city, "date": date_str, "reason": f"Schema error: {exc}"}
                )
                continue

            raw_wrapped = {
                "batch_id": batch_id,
                "_ingested_at": fetched_at,
                "source_system": f"weather_{mode}",
                "canonical_city": loc.canonical_city,
                "observation_date": date_str,
                "raw_payload": payload,
            }
            normalized["batch_id"] = batch_id
            normalized["_ingested_at"] = fetched_at
            normalized["source_system"] = f"weather_{mode}"
            normalized["observation_date"] = date_str

            result.raw_payloads.append(raw_wrapped)
            result.normalized_records.append(normalized)

        logger.info(
            "Weather fetch completed (mode=%s): records=%d cache_hits=%d api_calls=%d failures=%d",
            mode,
            len(result.normalized_records),
            result.cache_hits,
            result.api_calls,
            len(result.failures),
        )
        return result
