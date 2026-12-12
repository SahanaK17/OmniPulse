"""Unit tests for CSV/JSON e-commerce ingestion, schema validation, and generator."""

from __future__ import annotations

import csv
import json
from pathlib import Path

from ingestion.ecommerce.generator import SyntheticDataConfig, generate_ecommerce_dataset
from ingestion.ecommerce.ingestor import EcommerceIngestor


def _sample_order_row(**overrides):
    base = {
        "order_id": "ORD-9001",
        "order_item_id": 1,
        "customer_id": "CUST-001",
        "customer_name": "Test Customer",
        "customer_segment": "Consumer",
        "product_id": "PROD-1001",
        "product_name": "Headphones",
        "category": "Electronics",
        "order_timestamp": "2026-10-15T10:00:00Z",
        "updated_at": "2026-10-15T11:00:00Z",
        "quantity": 2,
        "unit_price": 100.0,
        "discount": 10.0,
        "order_amount": 190.0,
        "shipping_city": "Bangalore",
        "shipping_state": "Karnataka",
        "shipping_pincode": "560001",
        "order_status": "DELIVERED",
        "delivery_delay_mins": 25,
    }
    base.update(overrides)
    return base


def test_csv_ingestion_valid_and_rejected_records(tmp_path: Path):
    csv_path = tmp_path / "orders.csv"
    rows = [
        _sample_order_row(order_id="ORD-1"),
        _sample_order_row(order_id="ORD-2", quantity=-3),  # invalid quantity
        _sample_order_row(order_id="ORD-3", customer_id=""),  # null/empty customer
    ]
    with open(csv_path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    res = EcommerceIngestor().ingest_file(csv_path, batch_id="b1")
    assert res.schema_valid is True
    assert res.total_raw_records == 3
    assert len(res.valid_records) == 1
    assert len(res.rejected_records) == 2
    assert res.valid_records[0]["batch_id"] == "b1"
    assert res.valid_records[0]["_ingested_at"]


def test_json_and_jsonl_ingestion(tmp_path: Path):
    json_path = tmp_path / "orders.json"
    rows = [_sample_order_row(order_id="ORD-10"), _sample_order_row(order_id="ORD-11")]
    json_path.write_text(json.dumps(rows), encoding="utf-8")

    res = EcommerceIngestor().ingest_file(json_path, batch_id="b_json")
    assert res.schema_valid is True
    assert len(res.valid_records) == 2

    jsonl_path = tmp_path / "orders.jsonl"
    jsonl_path.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")
    res_l = EcommerceIngestor().ingest_file(jsonl_path, batch_id="b_jsonl")
    assert len(res_l.valid_records) == 2


def test_missing_required_columns_fails_schema_check(tmp_path: Path):
    bad_csv = tmp_path / "bad.csv"
    bad_csv.write_text("order_id,customer_id\nORD-1,CUST-1\n", encoding="utf-8")

    res = EcommerceIngestor().ingest_file(bad_csv)
    assert res.schema_valid is False
    assert "product_id" in res.missing_columns
    assert len(res.valid_records) == 0
    assert len(res.rejected_records) == 1


def test_synthetic_generator_csv_and_jsonl(tmp_path: Path):
    out_csv = tmp_path / "gen.csv"
    generate_ecommerce_dataset(
        out_csv,
        file_format="csv",
        config=SyntheticDataConfig(num_records=30, seed=7),
    )
    assert out_csv.exists()
    with open(out_csv, "r", encoding="utf-8") as fh:
        lines = fh.readlines()
    assert len(lines) == 31  # header + 30 rows


def test_zero_order_item_id_is_rejected_not_coerced(tmp_path: Path):
    json_path = tmp_path / "zero_item.json"
    json_path.write_text(json.dumps([_sample_order_row(order_item_id=0)]), encoding="utf-8")
    res = EcommerceIngestor().ingest_file(json_path, batch_id="b_zero")
    assert len(res.valid_records) == 0
    assert len(res.rejected_records) == 1
    assert "order_item_id" in res.rejected_records[0]["_rejection_reason"]
