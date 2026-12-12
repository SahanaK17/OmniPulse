"""Canonical location mapping between e-commerce delivery addresses and weather stations."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from config.settings import load_location_catalog


@dataclass(frozen=True)
class CanonicalLocation:
    """Canonical city/state/pincode metadata and OpenWeatherMap query target."""

    canonical_city: str
    state: str
    pincode: str
    country: str
    owm_query: str
    lat: float
    lon: float


class LocationMapper:
    """Resolves noisy delivery city/pincode inputs to canonical weather locations."""

    def __init__(self, catalog_path: Path | None = None) -> None:
        raw_locations = load_location_catalog(catalog_path)
        self._locations: list[CanonicalLocation] = []
        self._alias_index: dict[str, CanonicalLocation] = {}
        self._pincode_index: dict[str, CanonicalLocation] = {}

        for item in raw_locations:
            loc = CanonicalLocation(
                canonical_city=item["canonical_city"],
                state=item["state"],
                pincode=str(item["pincode"]),
                country=item.get("country", "IN"),
                owm_query=item["owm_query"],
                lat=float(item["lat"]),
                lon=float(item["lon"]),
            )
            self._locations.append(loc)
            self._alias_index[loc.canonical_city.strip().lower()] = loc
            for alias in item.get("aliases", []):
                self._alias_index[str(alias).strip().lower()] = loc
            self._pincode_index[loc.pincode.strip()] = loc

    @property
    def locations(self) -> list[CanonicalLocation]:
        return list(self._locations)

    def resolve(
        self,
        city: str | None = None,
        pincode: str | None = None,
        state: str | None = None,
    ) -> CanonicalLocation | None:
        """Resolve city alias or pincode into a CanonicalLocation."""
        if city:
            key = city.strip().lower()
            if key in self._alias_index:
                return self._alias_index[key]
        if pincode:
            pin = str(pincode).strip()
            if pin in self._pincode_index:
                return self._pincode_index[pin]
            # Prefix match on first 3 digits of Indian pincodes as fallback
            for known_pin, loc in self._pincode_index.items():
                if len(pin) >= 3 and known_pin.startswith(pin[:3]):
                    return loc
        if state:
            state_lower = state.strip().lower()
            for loc in self._locations:
                if loc.state.lower() == state_lower:
                    return loc
        return None
