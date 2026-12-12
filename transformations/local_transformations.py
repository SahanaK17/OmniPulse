"""Local Pandas/PyArrow transformation engine mirroring PySpark Silver & Gold logic.

Used automatically when Java/PySpark is unavailable in the local host environment.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Tuple

import pandas as pd

from transformations import (
    VALID_ORDER_STATUSES,
    build_location_lookup_rows,
    deterministic_surrogate_key,
)


def transform_orders_silver_local(
    bronze_df: pd.DataFrame,
) -> Tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    """Cleanse, standardize, deduplicate, and quarantine Bronze orders using Pandas."""
    if bronze_df.empty:
        return pd.DataFrame(), pd.DataFrame(), {
            "total_input": 0,
            "valid_records": 0,
            "rejected_records": 0,
            "duplicates_removed": 0,
            "null_violations": 0,
        }

    df = bronze_df.copy()
    total_input = len(df)

    for str_col in (
        "order_id",
        "customer_id",
        "customer_name",
        "customer_segment",
        "product_id",
        "product_name",
        "category",
        "shipping_city",
        "shipping_state",
        "shipping_pincode",
        "order_status",
    ):
        if str_col in df.columns:
            df[str_col] = df[str_col].fillna("").astype(str).str.strip()
        else:
            df[str_col] = ""

    df["order_item_id"] = pd.to_numeric(df.get("order_item_id", 1), errors="coerce").fillna(1).astype(int)
    df["customer_name"] = df["customer_name"].where(df["customer_name"] != "", df["customer_id"])
    df["customer_segment"] = df["customer_segment"].where(df["customer_segment"] != "", "Consumer")
    df["order_status"] = df["order_status"].str.upper()

    df["order_timestamp"] = pd.to_datetime(df["order_timestamp"], utc=True, errors="coerce")
    df["updated_at"] = pd.to_datetime(df["updated_at"], utc=True, errors="coerce")
    df["_ingested_at_ts"] = pd.to_datetime(df.get("_ingested_at"), utc=True, errors="coerce")

    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
    df["discount"] = pd.to_numeric(df.get("discount", 0.0), errors="coerce").fillna(0.0)
    df["order_amount"] = pd.to_numeric(df["order_amount"], errors="coerce")
    df["delivery_delay_mins"] = pd.to_numeric(df.get("delivery_delay_mins", 0), errors="coerce").fillna(0)

    # Determine per-row rejection reasons
    reasons: list[str | None] = []
    null_violations = 0
    for row in df.itertuples(index=False):
        reason = None
        if not row.order_id:
            reason = "Null or empty order_id"
            null_violations += 1
        elif not row.customer_id:
            reason = "Null or empty customer_id"
            null_violations += 1
        elif not row.product_id:
            reason = "Null or empty product_id"
            null_violations += 1
        elif pd.isna(row.order_timestamp) or pd.isna(row.updated_at):
            reason = "Invalid timestamp"
        elif row.updated_at < row.order_timestamp:
            reason = "updated_at precedes order_timestamp"
        elif pd.isna(row.quantity) or row.quantity <= 0:
            reason = "Invalid quantity <= 0"
        elif pd.isna(row.unit_price) or row.unit_price <= 0:
            reason = "Invalid unit_price <= 0"
        elif pd.isna(row.order_amount) or row.order_amount < 0:
            reason = "Negative order_amount"
        elif row.delivery_delay_mins < 0:
            reason = "Negative delivery_delay_mins"
        elif row.order_status not in VALID_ORDER_STATUSES:
            reason = f"Invalid order_status: {row.order_status}"
        reasons.append(reason)

    df["_rejection_reason"] = reasons
    rejected_df = df[df["_rejection_reason"].notna()].copy()
    if not rejected_df.empty:
        rejected_df["_quarantined_at"] = datetime.now(timezone.utc).isoformat()

    candidates = df[df["_rejection_reason"].isna()].drop(columns=["_rejection_reason"]).copy()
    candidates["quantity"] = candidates["quantity"].astype(int)
    candidates["delivery_delay_mins"] = candidates["delivery_delay_mins"].astype(int)

    # Window equivalent: ROW_NUMBER() OVER (PARTITION BY order_id, order_item_id ORDER BY updated_at DESC)
    candidates = candidates.sort_values(
        by=["order_id", "order_item_id", "updated_at", "_ingested_at_ts"],
        ascending=[True, True, False, False],
    )
    before_dedup = len(candidates)
    deduped = candidates.drop_duplicates(subset=["order_id", "order_item_id"], keep="first").copy()
    duplicates_removed = before_dedup - len(deduped)
    deduped["ingested_at"] = deduped["_ingested_at_ts"].fillna(pd.Timestamp.now(tz="UTC"))
    deduped = deduped.drop(columns=["_ingested_at_ts"])

    # Location matching (preserve non-empty shipping_state / shipping_pincode, fallback to catalog)
    loc_lookup = pd.DataFrame(build_location_lookup_rows())
    deduped["_city_lower"] = deduped["shipping_city"].str.lower()
    enriched = deduped.merge(
        loc_lookup[["city_alias", "canonical_city", "canonical_state", "canonical_pincode"]],
        left_on="_city_lower",
        right_on="city_alias",
        how="left",
    )
    enriched["canonical_city"] = enriched["canonical_city"].fillna(enriched["shipping_city"].str.title())
    ship_state = enriched["shipping_state"].where(enriched["shipping_state"] != "", pd.NA)
    ship_pin = enriched["shipping_pincode"].where(enriched["shipping_pincode"] != "", pd.NA)
    enriched["canonical_state"] = ship_state.fillna(enriched["canonical_state"]).fillna("Unknown")
    enriched["canonical_pincode"] = ship_pin.fillna(enriched["canonical_pincode"]).fillna("000000")
    enriched["order_date"] = enriched["order_timestamp"].dt.strftime("%Y-%m-%d")
    enriched = enriched.drop(columns=["_city_lower", "city_alias"])

    metrics = {
        "total_input": int(total_input),
        "valid_records": int(len(enriched)),
        "rejected_records": int(len(rejected_df)),
        "duplicates_removed": int(duplicates_removed),
        "null_violations": int(null_violations),
    }
    return enriched, rejected_df, metrics


def transform_weather_silver_local(bronze_weather_df: pd.DataFrame) -> pd.DataFrame:
    """Normalize and aggregate Silver daily weather telemetry using Pandas."""
    if bronze_weather_df.empty:
        return pd.DataFrame(
            columns=[
                "canonical_city",
                "weather_date",
                "average_temperature",
                "precipitation",
                "average_wind_speed",
                "weather_condition",
                "latest_observed_at",
            ]
        )

    df = bronze_weather_df.copy()
    df["canonical_city"] = df["city"].astype(str).str.strip()
    df["observed_at_ts"] = pd.to_datetime(df["observed_at"], utc=True, errors="coerce")
    df["weather_date"] = df["observed_at_ts"].dt.strftime("%Y-%m-%d")
    df["temperature_c"] = pd.to_numeric(df["temperature_c"], errors="coerce")
    df["precipitation_mm"] = pd.to_numeric(df.get("precipitation_mm", 0.0), errors="coerce").fillna(0.0)
    df["wind_speed_mps"] = pd.to_numeric(df["wind_speed_mps"], errors="coerce")

    df = df.sort_values("observed_at_ts", ascending=False)
    grouped = (
        df.groupby(["canonical_city", "weather_date"], as_index=False)
        .agg(
            average_temperature=("temperature_c", "mean"),
            precipitation=("precipitation_mm", "sum"),
            average_wind_speed=("wind_speed_mps", "mean"),
            weather_condition=("weather_condition", "first"),
            latest_observed_at=("observed_at_ts", "max"),
        )
    )
    grouped["average_temperature"] = grouped["average_temperature"].round(2)
    grouped["precipitation"] = grouped["precipitation"].round(2)
    grouped["average_wind_speed"] = grouped["average_wind_speed"].round(2)
    return grouped


def build_gold_star_schema_local(
    silver_orders_df: pd.DataFrame,
    silver_weather_df: pd.DataFrame,
) -> dict[str, pd.DataFrame]:
    """Build Star Schema DataFrames (fact_orders at order-item grain + 5 dimensions)."""
    ordered_silver = silver_orders_df.sort_values("updated_at", ascending=False)

    # 1. dim_customers (latest attributes by updated_at)
    dim_customers = (
        ordered_silver[["customer_id", "customer_name", "customer_segment"]]
        .drop_duplicates(subset=["customer_id"], keep="first")
        .copy()
    )
    dim_customers["customer_key"] = [
        deterministic_surrogate_key(cid) for cid in dim_customers["customer_id"]
    ]
    dim_customers = dim_customers[["customer_key", "customer_id", "customer_name", "customer_segment"]]

    # 2. dim_products (latest attributes by updated_at)
    dim_products = (
        ordered_silver[["product_id", "product_name", "category", "unit_price"]]
        .drop_duplicates(subset=["product_id"], keep="first")
        .copy()
    )
    dim_products["product_key"] = [
        deterministic_surrogate_key(pid) for pid in dim_products["product_id"]
    ]
    dim_products = dim_products[["product_key", "product_id", "product_name", "category", "unit_price"]]

    # 3. dim_locations
    dim_locations = (
        silver_orders_df[["canonical_city", "canonical_state", "canonical_pincode"]]
        .rename(
            columns={
                "canonical_city": "city",
                "canonical_state": "state",
                "canonical_pincode": "pincode",
            }
        )
        .drop_duplicates(subset=["city", "state", "pincode"])
        .copy()
    )
    dim_locations["location_key"] = [
        deterministic_surrogate_key(r.city, r.state, r.pincode)
        for r in dim_locations.itertuples(index=False)
    ]
    dim_locations = dim_locations[["location_key", "city", "state", "pincode"]]

    # 4. dim_date
    order_dates = set(silver_orders_df["order_date"].dropna().astype(str))
    weather_dates = (
        set(silver_weather_df["weather_date"].dropna().astype(str))
        if not silver_weather_df.empty
        else set()
    )
    all_dates = sorted(order_dates | weather_dates)
    date_rows: list[dict[str, Any]] = []
    for d_str in all_dates:
        dt = pd.Timestamp(d_str)
        date_rows.append(
            {
                "date_key": int(dt.strftime("%Y%m%d")),
                "full_date": dt.strftime("%Y-%m-%d"),
                "day": int(dt.day),
                "month": int(dt.month),
                "quarter": int((dt.month - 1) // 3 + 1),
                "year": int(dt.year),
                "weekday": dt.day_name(),
            }
        )
    dim_date = pd.DataFrame(date_rows)

    # 5. dim_weather_daily
    if silver_weather_df.empty:
        dim_weather_daily = pd.DataFrame(
            columns=[
                "weather_key",
                "location_key",
                "weather_date",
                "average_temperature",
                "precipitation",
                "average_wind_speed",
                "weather_condition",
            ]
        )
    else:
        w_joined = silver_weather_df.merge(
            dim_locations[["location_key", "city"]],
            left_on="canonical_city",
            right_on="city",
            how="inner",
        )
        w_joined["weather_key"] = [
            deterministic_surrogate_key(r.location_key, r.weather_date)
            for r in w_joined.itertuples(index=False)
        ]
        dim_weather_daily = w_joined[
            [
                "weather_key",
                "location_key",
                "weather_date",
                "average_temperature",
                "precipitation",
                "average_wind_speed",
                "weather_condition",
            ]
        ].drop_duplicates(subset=["weather_key"])

    # 6. fact_orders (order-item grain)
    fact = (
        silver_orders_df.merge(dim_customers[["customer_key", "customer_id"]], on="customer_id", how="inner")
        .merge(dim_products[["product_key", "product_id"]], on="product_id", how="inner")
        .merge(
            dim_locations,
            left_on=["canonical_city", "canonical_state", "canonical_pincode"],
            right_on=["city", "state", "pincode"],
            how="inner",
        )
        .merge(dim_date[["date_key", "full_date"]], left_on="order_date", right_on="full_date", how="inner")
    )
    if not dim_weather_daily.empty:
        fact = fact.merge(
            dim_weather_daily[["weather_key", "location_key", "weather_date"]],
            left_on=["location_key", "order_date"],
            right_on=["location_key", "weather_date"],
            how="left",
        )
    else:
        fact["weather_key"] = pd.NA

    fact["revenue"] = fact["order_amount"].round(2)
    fact["weather_key"] = fact["weather_key"].astype("Int64")
    if "ingested_at" not in fact.columns:
        fact["ingested_at"] = pd.Timestamp.now(tz="UTC")
    fact_orders = fact[
        [
            "order_id",
            "order_item_id",
            "customer_key",
            "product_key",
            "location_key",
            "date_key",
            "weather_key",
            "quantity",
            "revenue",
            "delivery_delay_mins",
            "order_status",
            "updated_at",
            "ingested_at",
        ]
    ].copy()

    return {
        "dim_customers": dim_customers,
        "dim_products": dim_products,
        "dim_locations": dim_locations,
        "dim_date": dim_date,
        "dim_weather_daily": dim_weather_daily,
        "fact_orders": fact_orders,
    }
