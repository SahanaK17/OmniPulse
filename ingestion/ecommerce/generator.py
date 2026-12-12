"""Scalable synthetic e-commerce transaction generator (supports 1M+ records via chunking)."""

from __future__ import annotations

import csv
import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from config.settings import load_location_catalog
from ingestion.common.logging_utils import get_logger

logger = get_logger("ecommerce.generator")

PRODUCT_CATALOG = [
    ("PROD-1001", "Wireless Noise-Canceling Headphones", "Electronics", 149.99),
    ("PROD-1002", "Mechanical Gaming Keyboard", "Electronics", 89.50),
    ("PROD-1003", "USB-C 65W Fast Charger", "Electronics", 34.99),
    ("PROD-1004", "Ergonomic Laptop Stand", "Accessories", 42.00),
    ("PROD-1005", "Insulated Stainless Water Bottle", "Home & Kitchen", 24.50),
    ("PROD-1006", "Smart LED Desk Lamp", "Home & Kitchen", 49.00),
    ("PROD-1007", "Cotton Running Crew Socks (3-Pack)", "Apparel", 18.00),
    ("PROD-1008", "Waterproof Commuter Backpack", "Accessories", 68.00),
    ("PROD-1009", "Ceramic Pour-Over Coffee Maker", "Home & Kitchen", 38.75),
    ("PROD-1010", "Lightweight Windbreaker Jacket", "Apparel", 79.00),
]

CUSTOMER_SEGMENTS = ["Consumer", "Corporate", "Home Office", "VIP"]
ORDER_STATUSES = ["DELIVERED", "DELIVERED", "DELIVERED", "SHIPPED", "PLACED", "CANCELLED"]


@dataclass(frozen=True)
class SyntheticDataConfig:
    """Configuration for generating synthetic e-commerce datasets."""

    num_records: int = 500
    chunk_size: int = 50_000
    seed: int = 42
    order_id_offset: int = 0
    start_date: datetime = datetime(2026, 10, 1, 0, 0, 0, tzinfo=timezone.utc)
    span_days: int = 60
    duplicate_rate: float = 0.03
    invalid_rate: float = 0.02
    multi_item_rate: float = 0.15


def _build_record(
    idx: int,
    rng: random.Random,
    locations: list[dict[str, Any]],
    cfg: SyntheticDataConfig,
) -> dict[str, Any]:
    order_seq = cfg.order_id_offset + (idx // 2 if rng.random() < cfg.multi_item_rate else idx)
    order_id = f"ORD-{100000 + order_seq}"
    order_item_id = 2 if (order_seq != idx and idx % 2 == 1) else 1

    cust_num = rng.randint(1, max(50, min(50_000, cfg.num_records // 3)))
    customer_id = f"CUST-{cust_num:05d}"
    customer_name = f"Customer {cust_num:05d}"
    customer_segment = rng.choice(CUSTOMER_SEGMENTS)

    prod_id, prod_name, category, unit_price = rng.choice(PRODUCT_CATALOG)
    loc = rng.choice(locations)
    city_variant = loc["canonical_city"]
    if rng.random() < 0.12 and loc.get("aliases"):
        city_variant = rng.choice(loc["aliases"]).title()

    order_dt = cfg.start_date + timedelta(
        seconds=rng.randint(0, max(1, cfg.span_days * 86400))
    )
    updated_dt = order_dt + timedelta(minutes=rng.randint(5, 720))

    quantity = rng.randint(1, 5)
    discount = round(rng.choice([0.0, 0.0, 0.0, 5.0, 10.0, 15.0]), 2)
    gross = quantity * unit_price
    order_amount = round(max(0.0, gross - discount), 2)
    status = rng.choice(ORDER_STATUSES)

    # Realistic base delivery delay with slight city variation
    base_delay = rng.randint(10, 95)
    if loc["canonical_city"] in {"Mumbai", "Kolkata", "Bengaluru"}:
        base_delay += rng.randint(5, 45)
    delivery_delay = 0 if status == "CANCELLED" else base_delay

    return {
        "order_id": order_id,
        "order_item_id": order_item_id,
        "customer_id": customer_id,
        "customer_name": customer_name,
        "customer_segment": customer_segment,
        "product_id": prod_id,
        "product_name": prod_name,
        "category": category,
        "order_timestamp": order_dt.isoformat(),
        "updated_at": updated_dt.isoformat(),
        "quantity": quantity,
        "unit_price": unit_price,
        "discount": discount,
        "order_amount": order_amount,
        "shipping_city": city_variant,
        "shipping_state": loc["state"],
        "shipping_pincode": loc["pincode"],
        "order_status": status,
        "delivery_delay_mins": delivery_delay,
    }


def _inject_anomaly(record: dict[str, Any], rng: random.Random) -> dict[str, Any]:
    """Corrupt a record deliberately so quarantine and DQ rules can be verified."""
    corrupted = dict(record)
    mode = rng.choice(["negative_qty", "negative_amount", "null_customer", "bad_status"])
    if mode == "negative_qty":
        corrupted["quantity"] = -1
    elif mode == "negative_amount":
        corrupted["order_amount"] = -25.0
    elif mode == "null_customer":
        corrupted["customer_id"] = ""
    else:
        corrupted["order_status"] = "UNKNOWN_STATE"
    return corrupted


def generate_ecommerce_dataset(
    output_path: Path,
    file_format: str = "csv",
    config: SyntheticDataConfig | None = None,
    locations: list[dict[str, Any]] | None = None,
) -> Path:
    """Generate synthetic e-commerce records to CSV or JSON Lines in bounded memory.

    Capable of generating 1,000,000+ records by streaming chunks directly to disk.
    """
    cfg = config or SyntheticDataConfig()
    locs = locations or load_location_catalog()
    rng = random.Random(cfg.seed)
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fmt = file_format.lower()

    if fmt not in {"csv", "json", "jsonl"}:
        raise ValueError(f"Unsupported output format: {file_format}")

    fieldnames = [
        "order_id",
        "order_item_id",
        "customer_id",
        "customer_name",
        "customer_segment",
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
        "delivery_delay_mins",
    ]

    logger.info("Generating %d synthetic e-commerce records into %s", cfg.num_records, output_path)
    written = 0
    recent_pool: list[dict[str, Any]] = []

    if fmt == "csv":
        with open(output_path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            for idx in range(cfg.num_records):
                if recent_pool and rng.random() < cfg.duplicate_rate:
                    rec = dict(rng.choice(recent_pool))
                    # Half duplicates are exact copies; half are late updates
                    if rng.random() < 0.5:
                        ts = datetime.fromisoformat(rec["updated_at"]) + timedelta(minutes=30)
                        rec["updated_at"] = ts.isoformat()
                        rec["order_status"] = "DELIVERED"
                else:
                    rec = _build_record(idx, rng, locs, cfg)
                    if len(recent_pool) < 500:
                        recent_pool.append(rec)

                if rng.random() < cfg.invalid_rate:
                    rec = _inject_anomaly(rec, rng)

                writer.writerow(rec)
                written += 1
    else:
        with open(output_path, "w", encoding="utf-8") as fh:
            for idx in range(cfg.num_records):
                if recent_pool and rng.random() < cfg.duplicate_rate:
                    rec = dict(rng.choice(recent_pool))
                    if rng.random() < 0.5:
                        ts = datetime.fromisoformat(rec["updated_at"]) + timedelta(minutes=30)
                        rec["updated_at"] = ts.isoformat()
                        rec["order_status"] = "DELIVERED"
                else:
                    rec = _build_record(idx, rng, locs, cfg)
                    if len(recent_pool) < 500:
                        recent_pool.append(rec)

                if rng.random() < cfg.invalid_rate:
                    rec = _inject_anomaly(rec, rng)

                fh.write(json.dumps(rec) + "\n")
                written += 1

    logger.info("Generated %d records at %s", written, output_path)
    return output_path
