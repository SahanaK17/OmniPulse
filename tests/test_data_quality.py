"""Tests for the automated Data Quality framework and Gold promotion gate."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from data_quality.validator import DataQualityError, DataQualityValidator


def _valid_silver_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "order_id": "ORD-1",
                "order_item_id": 1,
                "customer_id": "CUST-1",
                "product_id": "PROD-1",
                "product_name": "Lamp",
                "category": "Home",
                "order_timestamp": "2026-10-10T10:00:00Z",
                "updated_at": "2026-10-10T11:00:00Z",
                "quantity": 2,
                "unit_price": 50.0,
                "discount": 0.0,
                "order_amount": 100.0,
                "shipping_city": "Mumbai",
                "shipping_state": "Maharashtra",
                "shipping_pincode": "400001",
                "canonical_city": "Mumbai",
                "order_status": "DELIVERED",
                "delivery_delay_mins": 15,
            }
        ]
    )


def test_dq_validator_passes_and_writes_report(isolated_settings):
    validator = DataQualityValidator(settings=isolated_settings)
    report = validator.validate_silver_orders(
        silver_orders_df=_valid_silver_df(),
        run_id="run_dq_pass",
        total_processed=2,
        rejected_count=1,
        duplicate_count=0,
        null_violations=1,
    )
    assert report.overall_passed is True
    report_path = Path(report.report_path)
    assert report_path.exists()
    data = json.loads(report_path.read_text(encoding="utf-8"))
    assert data["total_records_processed"] == 2
    assert data["rejected_records"] == 1
    assert data["null_violations"] == 1


def test_dq_gate_blocks_duplicate_primary_keys(isolated_settings):
    df = pd.concat([_valid_silver_df(), _valid_silver_df()], ignore_index=True)
    validator = DataQualityValidator(settings=isolated_settings)

    with pytest.raises(DataQualityError, match="primary_key_uniqueness"):
        validator.validate_silver_orders(
            silver_orders_df=df,
            run_id="run_dq_dup",
            total_processed=2,
            rejected_count=0,
            duplicate_count=1,
            null_violations=0,
        )


def test_dq_gate_blocks_unexpected_record_count_drop(isolated_settings):
    validator = DataQualityValidator(settings=isolated_settings)
    big_df = pd.concat(
        [_valid_silver_df().assign(order_id=f"ORD-{i}") for i in range(10)],
        ignore_index=True,
    )
    validator.validate_silver_orders(
        silver_orders_df=big_df,
        run_id="run_baseline",
        total_processed=10,
        rejected_count=0,
        duplicate_count=0,
        null_violations=0,
    )

    tiny_df = _valid_silver_df()  # 90% drop (> 0.5 threshold)
    with pytest.raises(DataQualityError, match="record_count_stability"):
        validator.validate_silver_orders(
            silver_orders_df=tiny_df,
            run_id="run_drop",
            total_processed=1,
            rejected_count=0,
            duplicate_count=0,
            null_violations=0,
        )


def test_gold_referential_integrity_detects_orphans(isolated_settings):
    validator = DataQualityValidator(settings=isolated_settings)
    gold = {
        "dim_customers": pd.DataFrame([{"customer_key": 1}]),
        "dim_products": pd.DataFrame([{"product_key": 1}]),
        "dim_locations": pd.DataFrame([{"location_key": 1}]),
        "dim_date": pd.DataFrame([{"date_key": 20261010}]),
        "dim_weather_daily": pd.DataFrame([{"weather_key": 10}]),
        "fact_orders": pd.DataFrame(
            [
                {
                    "order_id": "ORD-1",
                    "order_item_id": 1,
                    "customer_key": 999,  # orphan!
                    "product_key": 1,
                    "location_key": 1,
                    "date_key": 20261010,
                    "weather_key": 10,
                }
            ]
        ),
    }
    with pytest.raises(DataQualityError, match="referential_integrity_customer_key_to_dim_customers"):
        validator.validate_gold_referential_integrity(gold, run_id="run_orphan")
