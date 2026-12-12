"""PySpark transformation tests (executed when PySpark + JVM are available)."""

from __future__ import annotations

import shutil
import pytest


def _spark_ready() -> bool:
    if shutil.which("java") is None:
        return False
    try:
        import pyspark  # noqa: F401
        return True
    except ImportError:
        return False


@pytest.mark.spark
def test_pyspark_silver_and_gold_transformations():
    if not _spark_ready():
        pytest.skip("Java/PySpark not available in local host environment; run inside Docker.")

    from transformations.spark_transformations import (
        build_gold_star_schema_spark,
        create_spark_session,
        transform_orders_silver_spark,
        transform_weather_silver_spark,
    )

    spark = create_spark_session("OmniPulse-Test", enable_delta=False)
    try:
        orders_rows = [
            {
                "order_id": "ORD-1",
                "order_item_id": 1,
                "customer_id": "CUST-1",
                "customer_name": "Alice",
                "customer_segment": "VIP",
                "product_id": "PROD-1",
                "product_name": "Headphones",
                "category": "Electronics",
                "order_timestamp": "2026-10-15T10:00:00Z",
                "updated_at": "2026-10-15T11:00:00Z",
                "quantity": 1,
                "unit_price": 100.0,
                "discount": 0.0,
                "order_amount": 100.0,
                "shipping_city": "Bangalore",
                "shipping_state": "Karnataka",
                "shipping_pincode": "560001",
                "order_status": "SHIPPED",
                "delivery_delay_mins": 10,
                "_ingested_at": "2026-10-15T11:05:00Z",
                "source_system": "test",
                "batch_id": "b1",
                "source_file": "test.csv",
            },
            {
                "order_id": "ORD-1",
                "order_item_id": 1,
                "customer_id": "CUST-1",
                "customer_name": "Alice",
                "customer_segment": "VIP",
                "product_id": "PROD-1",
                "product_name": "Headphones",
                "category": "Electronics",
                "order_timestamp": "2026-10-15T10:00:00Z",
                "updated_at": "2026-10-15T15:00:00Z",
                "quantity": 1,
                "unit_price": 100.0,
                "discount": 0.0,
                "order_amount": 100.0,
                "shipping_city": "Bengaluru",
                "shipping_state": "Karnataka",
                "shipping_pincode": "560001",
                "order_status": "DELIVERED",
                "delivery_delay_mins": 25,
                "_ingested_at": "2026-10-15T15:05:00Z",
                "source_system": "test",
                "batch_id": "b2",
                "source_file": "test.csv",
            },
        ]
        weather_rows = [
            {
                "city": "Bengaluru",
                "temperature_c": 25.0,
                "humidity_pct": 70.0,
                "precipitation_mm": 0.0,
                "wind_speed_mps": 3.5,
                "weather_condition": "Clear",
                "observed_at": "2026-10-15T12:00:00Z",
            }
        ]
        bronze_orders_df = spark.createDataFrame(orders_rows)
        bronze_weather_df = spark.createDataFrame(weather_rows)

        silver_orders, rejected_orders, metrics = transform_orders_silver_spark(bronze_orders_df, spark)
        assert metrics["valid_records"] == 1
        assert metrics["duplicates_removed"] == 1
        assert rejected_orders.count() == 0

        silver_weather = transform_weather_silver_spark(bronze_weather_df)
        gold = build_gold_star_schema_spark(silver_orders, silver_weather)
        assert gold["fact_orders"].count() == 1
        assert gold["dim_locations"].first()["city"] == "Bengaluru"
    finally:
        spark.stop()
