"""Tests for Silver cleansing, deduplication, quarantine, and Gold star-schema builder."""

from __future__ import annotations

import pandas as pd

from transformations.local_transformations import (
    build_gold_star_schema_local,
    transform_orders_silver_local,
    transform_weather_silver_local,
)


def test_silver_deduplication_window_keeps_latest_update_and_quarantines_invalid():
    raw_df = pd.DataFrame(
        [
            {
                "order_id": "ORD-100",
                "order_item_id": 1,
                "customer_id": "CUST-1",
                "customer_name": "Alice",
                "customer_segment": "VIP",
                "product_id": "PROD-1",
                "product_name": "Headphones",
                "category": "Electronics",
                "order_timestamp": "2026-10-10T08:00:00Z",
                "updated_at": "2026-10-10T09:00:00Z",
                "quantity": 1,
                "unit_price": 150.0,
                "discount": 0.0,
                "order_amount": 150.0,
                "shipping_city": "bangalore",
                "shipping_state": "Karnataka",
                "shipping_pincode": "560001",
                "order_status": "SHIPPED",
                "delivery_delay_mins": 20,
                "_ingested_at": "2026-10-10T10:00:00Z",
            },
            {
                "order_id": "ORD-100",
                "order_item_id": 1,
                "customer_id": "CUST-1",
                "customer_name": "Alice",
                "customer_segment": "VIP",
                "product_id": "PROD-1",
                "product_name": "Headphones",
                "category": "Electronics",
                "order_timestamp": "2026-10-10T08:00:00Z",
                "updated_at": "2026-10-10T14:00:00Z",  # newer update!
                "quantity": 1,
                "unit_price": 150.0,
                "discount": 0.0,
                "order_amount": 150.0,
                "shipping_city": "Bengaluru",
                "shipping_state": "Karnataka",
                "shipping_pincode": "560001",
                "order_status": "DELIVERED",
                "delivery_delay_mins": 35,
                "_ingested_at": "2026-10-10T15:00:00Z",
            },
            {
                "order_id": "ORD-100",
                "order_item_id": 2,  # second line item in same order -> must NOT be dropped!
                "customer_id": "CUST-1",
                "customer_name": "Alice",
                "customer_segment": "VIP",
                "product_id": "PROD-2",
                "product_name": "Charger",
                "category": "Electronics",
                "order_timestamp": "2026-10-10T08:00:00Z",
                "updated_at": "2026-10-10T14:00:00Z",
                "quantity": 2,
                "unit_price": 30.0,
                "discount": 0.0,
                "order_amount": 60.0,
                "shipping_city": "BLR",
                "shipping_state": "Karnataka",
                "shipping_pincode": "560001",
                "order_status": "DELIVERED",
                "delivery_delay_mins": 35,
                "_ingested_at": "2026-10-10T15:00:00Z",
            },
            {
                "order_id": "ORD-BAD",
                "order_item_id": 1,
                "customer_id": "",  # null violation -> quarantined
                "customer_name": "",
                "customer_segment": "",
                "product_id": "PROD-2",
                "product_name": "Charger",
                "category": "Electronics",
                "order_timestamp": "2026-10-10T08:00:00Z",
                "updated_at": "2026-10-10T09:00:00Z",
                "quantity": 1,
                "unit_price": 30.0,
                "discount": 0.0,
                "order_amount": 30.0,
                "shipping_city": "Mumbai",
                "shipping_state": "Maharashtra",
                "shipping_pincode": "400001",
                "order_status": "PLACED",
                "delivery_delay_mins": 0,
                "_ingested_at": "2026-10-10T10:00:00Z",
            },
        ]
    )

    clean_df, rejected_df, metrics = transform_orders_silver_local(raw_df)
    assert metrics["total_input"] == 4
    assert metrics["valid_records"] == 2
    assert metrics["rejected_records"] == 1
    assert metrics["duplicates_removed"] == 1
    assert metrics["null_violations"] == 1

    item1 = clean_df[(clean_df["order_id"] == "ORD-100") & (clean_df["order_item_id"] == 1)].iloc[0]
    assert item1["order_status"] == "DELIVERED"
    assert item1["delivery_delay_mins"] == 35
    assert item1["canonical_city"] == "Bengaluru"
    assert "customer_id" in rejected_df.iloc[0]["_rejection_reason"]


def test_gold_star_schema_generation_and_weather_join():
    orders_raw = pd.DataFrame(
        [
            {
                "order_id": "ORD-500",
                "order_item_id": 1,
                "customer_id": "CUST-5",
                "customer_name": "Bob",
                "customer_segment": "Corporate",
                "product_id": "PROD-5",
                "product_name": "Keyboard",
                "category": "Electronics",
                "order_timestamp": "2026-10-12T10:00:00Z",
                "updated_at": "2026-10-12T12:00:00Z",
                "quantity": 2,
                "unit_price": 90.0,
                "discount": 10.0,
                "order_amount": 170.0,
                "shipping_city": "Bombay",
                "shipping_state": "Maharashtra",
                "shipping_pincode": "400001",
                "order_status": "DELIVERED",
                "delivery_delay_mins": 45,
                "_ingested_at": "2026-10-12T12:05:00Z",
            }
        ]
    )
    weather_raw = pd.DataFrame(
        [
            {
                "city": "Mumbai",
                "temperature_c": 27.0,
                "humidity_pct": 85.0,
                "precipitation_mm": 5.5,
                "wind_speed_mps": 6.2,
                "weather_condition": "Rain",
                "observed_at": "2026-10-12T11:00:00Z",
            }
        ]
    )
    silver_orders, _, _ = transform_orders_silver_local(orders_raw)
    silver_weather = transform_weather_silver_local(weather_raw)
    gold = build_gold_star_schema_local(silver_orders, silver_weather)

    assert len(gold["dim_customers"]) == 1
    assert len(gold["dim_products"]) == 1
    assert len(gold["dim_locations"]) == 1
    assert gold["dim_locations"].iloc[0]["city"] == "Mumbai"
    assert gold["dim_date"].iloc[0]["date_key"] == 20261012
    assert len(gold["dim_weather_daily"]) == 1
    assert len(gold["fact_orders"]) == 1
    fact_row = gold["fact_orders"].iloc[0]
    assert fact_row["weather_key"] == gold["dim_weather_daily"].iloc[0]["weather_key"]
    assert float(fact_row["revenue"]) == 170.0


def test_silver_rejects_updated_at_before_order_timestamp_and_picks_latest_attrs():
    orders_raw = pd.DataFrame(
        [
            {
                "order_id": "ORD-1",
                "order_item_id": 1,
                "customer_id": "CUST-1",
                "customer_name": "Alice Old",
                "customer_segment": "Consumer",
                "product_id": "PROD-1",
                "product_name": "Lamp v1",
                "category": "Home",
                "order_timestamp": "2026-10-10T10:00:00Z",
                "updated_at": "2026-10-10T12:00:00Z",
                "quantity": 1,
                "unit_price": 40.0,
                "discount": 0.0,
                "order_amount": 40.0,
                "shipping_city": "Delhi",
                "shipping_state": "Delhi",
                "shipping_pincode": "110001",
                "order_status": "DELIVERED",
                "delivery_delay_mins": 10,
                "_ingested_at": "2026-10-10T12:05:00Z",
            },
            {
                "order_id": "ORD-2",
                "order_item_id": 1,
                "customer_id": "CUST-1",
                "customer_name": "Alice VIP",
                "customer_segment": "VIP",
                "product_id": "PROD-1",
                "product_name": "Lamp v2",
                "category": "Home",
                "order_timestamp": "2026-10-12T10:00:00Z",
                "updated_at": "2026-10-12T14:00:00Z",
                "quantity": 1,
                "unit_price": 45.0,
                "discount": 0.0,
                "order_amount": 45.0,
                "shipping_city": "Delhi",
                "shipping_state": "Delhi",
                "shipping_pincode": "110001",
                "order_status": "DELIVERED",
                "delivery_delay_mins": 15,
                "_ingested_at": "2026-10-12T14:05:00Z",
            },
            {
                "order_id": "ORD-TIME-BAD",
                "order_item_id": 1,
                "customer_id": "CUST-2",
                "customer_name": "Bob",
                "customer_segment": "Consumer",
                "product_id": "PROD-1",
                "product_name": "Lamp v1",
                "category": "Home",
                "order_timestamp": "2026-10-15T10:00:00Z",
                "updated_at": "2026-10-14T10:00:00Z",  # precedes order_timestamp!
                "quantity": 1,
                "unit_price": 40.0,
                "discount": 0.0,
                "order_amount": 40.0,
                "shipping_city": "Delhi",
                "shipping_state": "Delhi",
                "shipping_pincode": "110001",
                "order_status": "PLACED",
                "delivery_delay_mins": 0,
                "_ingested_at": "2026-10-15T10:05:00Z",
            },
        ]
    )
    weather_raw = pd.DataFrame(
        [
            {
                "city": "Delhi",
                "temperature_c": 30.0,
                "humidity_pct": 50.0,
                "precipitation_mm": 0.0,
                "wind_speed_mps": 2.0,
                "weather_condition": "Clear",
                "observed_at": "2026-10-10T08:00:00Z",
            },
            {
                "city": "Delhi",
                "temperature_c": 26.0,
                "humidity_pct": 80.0,
                "precipitation_mm": 3.0,
                "wind_speed_mps": 5.0,
                "weather_condition": "Rain",
                "observed_at": "2026-10-10T18:00:00Z",
            },
        ]
    )
    silver_orders, rejected_orders, _ = transform_orders_silver_local(orders_raw)
    assert len(silver_orders) == 2
    assert len(rejected_orders) == 1
    assert "precedes" in rejected_orders.iloc[0]["_rejection_reason"]

    silver_weather = transform_weather_silver_local(weather_raw)
    assert silver_weather.iloc[0]["weather_condition"] == "Rain"

    gold = build_gold_star_schema_local(silver_orders, silver_weather)
    assert gold["dim_customers"].iloc[0]["customer_segment"] == "VIP"
    assert gold["dim_products"].iloc[0]["product_name"] == "Lamp v2"
