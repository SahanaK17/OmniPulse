"""Shared transformation rules, deterministic key helpers, and schemas."""

from __future__ import annotations

import hashlib
from typing import Any

from config.settings import load_location_catalog

VALID_ORDER_STATUSES = ("PLACED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED")


def deterministic_surrogate_key(*parts: Any) -> int:
    """Generate a deterministic positive 60-bit integer surrogate key matching Spark SHA2."""
    joined = "||".join("" if p is None else str(p).strip() for p in parts)
    hex_prefix = hashlib.sha256(joined.encode("utf-8")).hexdigest()[:15]
    return int(hex_prefix, 16) or 1


def build_location_lookup_rows() -> list[dict[str, str]]:
    """Expand `locations.json` aliases into a flat lookup table for joins."""
    rows: list[dict[str, str]] = []
    for item in load_location_catalog():
        canonical = item["canonical_city"]
        state = item["state"]
        pincode = str(item["pincode"])
        country = item.get("country", "IN")
        aliases = {canonical.lower(), *[str(a).strip().lower() for a in item.get("aliases", [])]}
        for alias in sorted(aliases):
            rows.append(
                {
                    "city_alias": alias,
                    "canonical_city": canonical,
                    "canonical_state": state,
                    "canonical_pincode": pincode,
                    "country": country,
                }
            )
    return rows
