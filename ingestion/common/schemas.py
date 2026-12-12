"""Schema definitions and validation helpers for e-commerce and weather payloads."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Tuple

from pydantic import BaseModel, Field, ValidationError, field_validator


VALID_ORDER_STATUSES = {"PLACED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"}

REQUIRED_ECOMMERCE_COLUMNS = [
    "order_id",
    "customer_id",
    "product_id",
    "product_name",
    "category",
    "order_timestamp",
    "updated_at",
    "quantity",
    "unit_price",
    "discount",
    "order_amount",
    "shipping_city",
    "shipping_state",
    "shipping_pincode",
    "order_status",
]


class EcommerceOrderRecord(BaseModel):
    """Validated schema for an incoming e-commerce order-item record."""

    order_id: str = Field(min_length=1)
    order_item_id: int = Field(default=1, ge=1)
    customer_id: str = Field(min_length=1)
    customer_name: str | None = None
    customer_segment: str | None = "Consumer"
    product_id: str = Field(min_length=1)
    product_name: str = Field(min_length=1)
    category: str = Field(min_length=1)
    order_timestamp: datetime
    updated_at: datetime
    quantity: int = Field(ge=1)
    unit_price: float = Field(gt=0)
    discount: float = Field(default=0.0, ge=0.0)
    order_amount: float = Field(ge=0.0)
    shipping_city: str = Field(min_length=1)
    shipping_state: str = Field(min_length=1)
    shipping_pincode: str = Field(min_length=3)
    order_status: str
    delivery_delay_mins: int = Field(default=0, ge=0)

    @field_validator("order_status")
    @classmethod
    def validate_status(cls, value: str) -> str:
        normalized = value.strip().upper()
        if normalized not in VALID_ORDER_STATUSES:
            raise ValueError(f"Unsupported order_status: {value}")
        return normalized

    @field_validator("order_timestamp", "updated_at", mode="before")
    @classmethod
    def parse_timestamp(cls, value: Any) -> datetime:
        if isinstance(value, datetime):
            dt = value
        elif isinstance(value, str):
            text = value.strip()
            if text.endswith("Z"):
                text = text[:-1] + "+00:00"
            dt = datetime.fromisoformat(text)
        else:
            raise ValueError(f"Invalid timestamp type: {type(value)}")
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)


class WeatherObservationRecord(BaseModel):
    """Normalized weather observation schema extracted from OpenWeatherMap or simulator."""

    city: str = Field(min_length=1)
    state: str = Field(default="")
    country: str = Field(default="IN")
    temperature_c: float = Field(ge=-60.0, le=65.0)
    humidity_pct: float = Field(ge=0.0, le=100.0)
    precipitation_mm: float = Field(default=0.0, ge=0.0)
    wind_speed_mps: float = Field(ge=0.0)
    weather_condition: str = Field(min_length=1)
    weather_description: str = Field(default="")
    observed_at: datetime
    source_mode: str = Field(default="api")


def validate_ecommerce_schema_columns(columns: list[str]) -> Tuple[bool, list[str]]:
    """Verify that incoming dataset columns cover all required e-commerce fields."""
    col_set = {c.strip() for c in columns}
    missing = [col for col in REQUIRED_ECOMMERCE_COLUMNS if col not in col_set]
    return (len(missing) == 0, missing)


def validate_ecommerce_records(
    records: list[dict[str, Any]],
) -> Tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Validate raw dicts into schema-compliant vs rejected records with error reason."""
    valid: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []

    for row in records:
        try:
            model = EcommerceOrderRecord.model_validate(row)
            valid.append(model.model_dump(mode="json"))
        except ValidationError as exc:
            rejected_row = dict(row)
            rejected_row["_rejection_reason"] = "; ".join(
                f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}"
                for err in exc.errors()
            )
            rejected.append(rejected_row)
    return valid, rejected


def validate_openweather_payload(payload: dict[str, Any], canonical_city: str, state: str = "") -> WeatherObservationRecord:
    """Validate an OpenWeatherMap Current Weather JSON payload and map to normalized record."""
    if not isinstance(payload, dict):
        raise ValueError("Weather API payload must be a JSON object.")
    main = payload.get("main")
    weather_list = payload.get("weather")
    wind = payload.get("wind")
    dt_unix = payload.get("dt")

    if not isinstance(main, dict) or "temp" not in main or "humidity" not in main:
        raise ValueError("Missing required 'main.temp' or 'main.humidity' in weather payload.")
    if not isinstance(weather_list, list) or not weather_list or "main" not in weather_list[0]:
        raise ValueError("Missing required 'weather[0].main' in weather payload.")
    if not isinstance(wind, dict) or "speed" not in wind:
        raise ValueError("Missing required 'wind.speed' in weather payload.")
    if dt_unix is None:
        raise ValueError("Missing required observation timestamp 'dt' in weather payload.")

    rain = payload.get("rain") or {}
    snow = payload.get("snow") or {}
    precip = 0.0
    for block in (rain, snow):
        if isinstance(block, dict):
            precip += float(block.get("1h", block.get("3h", 0.0)) or 0.0)

    observed_at = datetime.fromtimestamp(float(dt_unix), tz=timezone.utc)
    return WeatherObservationRecord(
        city=canonical_city,
        state=state,
        country=str((payload.get("sys") or {}).get("country", "IN")),
        temperature_c=float(main["temp"]),
        humidity_pct=float(main["humidity"]),
        precipitation_mm=round(precip, 2),
        wind_speed_mps=float(wind["speed"]),
        weather_condition=str(weather_list[0]["main"]),
        weather_description=str(weather_list[0].get("description", "")),
        observed_at=observed_at,
        source_mode=str(payload.get("_source_mode", "api")),
    )
