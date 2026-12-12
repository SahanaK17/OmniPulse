"""Scalable synthetic e-commerce & weather fixture generator.

Usage:
    python -m scripts.generate_data --records 500 --output sample_data/orders_historical.csv
    python -m scripts.generate_data --records 1000000 --format csv --output data/orders_1m.csv
"""

from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from config.settings import PROJECT_ROOT, load_location_catalog
from ingestion.common.logging_utils import configure_logging
from ingestion.ecommerce.generator import SyntheticDataConfig, generate_ecommerce_dataset
from ingestion.weather.client import WeatherClient
from ingestion.weather.location_mapper import LocationMapper


def create_sample_datasets(sample_dir: Path | None = None) -> None:
    """Create reproducible historical, incremental, and weather fixture files in sample_data/."""
    target_dir = Path(sample_dir or (PROJECT_ROOT / "sample_data"))
    target_dir.mkdir(parents=True, exist_ok=True)

    # 1. Historical CSV (250 records across Oct-Nov 2026)
    hist_cfg = SyntheticDataConfig(
        num_records=250,
        seed=101,
        start_date=datetime(2026, 10, 1, 0, 0, 0, tzinfo=timezone.utc),
        span_days=45,
        duplicate_rate=0.04,
        invalid_rate=0.03,
        multi_item_rate=0.18,
    )
    hist_csv = target_dir / "historical_orders.csv"
    generate_ecommerce_dataset(hist_csv, file_format="csv", config=hist_cfg)

    # 2. Historical JSONL (60 records)
    hist_json_cfg = SyntheticDataConfig(
        num_records=60,
        seed=202,
        order_id_offset=500,
        start_date=datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc),
        span_days=15,
        duplicate_rate=0.03,
        invalid_rate=0.02,
    )
    generate_ecommerce_dataset(
        target_dir / "historical_orders.jsonl",
        file_format="jsonl",
        config=hist_json_cfg,
    )

    # 3. Incremental Batch CSV (includes updates to 5 historical orders + 50 new orders)
    with open(hist_csv, "r", encoding="utf-8", newline="") as fh:
        hist_rows = list(csv.DictReader(fh))

    inc_cfg = SyntheticDataConfig(
        num_records=50,
        seed=303,
        order_id_offset=1000,
        start_date=datetime(2026, 11, 16, 0, 0, 0, tzinfo=timezone.utc),
        span_days=10,
        duplicate_rate=0.05,
        invalid_rate=0.04,
    )
    inc_csv = target_dir / "incremental_orders_batch.csv"
    generate_ecommerce_dataset(inc_csv, file_format="csv", config=inc_cfg)

    # Append 5 late-arriving updates for existing orders (e.g., SHIPPED -> DELIVERED)
    valid_hist = [
        r for r in hist_rows
        if int(r["quantity"]) > 0 and float(r["order_amount"]) >= 0 and r["customer_id"]
        and r["order_status"] in {"PLACED", "SHIPPED"}
    ][:5]
    if valid_hist:
        with open(inc_csv, "r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            fieldnames = list(reader.fieldnames or [])
            existing_inc = list(reader)
        for row in valid_hist:
            updated = dict(row)
            dt = datetime.fromisoformat(updated["updated_at"]) + timedelta(hours=6)
            updated["updated_at"] = dt.isoformat()
            updated["order_status"] = "DELIVERED"
            updated["delivery_delay_mins"] = str(int(updated["delivery_delay_mins"]) + 10)
            existing_inc.append(updated)
        with open(inc_csv, "w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(existing_inc)

    # 4. Offline Weather Fixtures for canonical locations across Oct-Nov dates
    mapper = LocationMapper()
    fixtures = []
    base = datetime(2026, 10, 1, 12, 0, 0, tzinfo=timezone.utc)
    for day_offset in range(0, 60):
        obs_dt = base + timedelta(days=day_offset)
        for loc in mapper.locations:
            fixtures.append(WeatherClient.simulate_openweather_payload(loc, obs_dt))
    with open(target_dir / "offline_weather_fixtures.json", "w", encoding="utf-8") as fh:
        json.dump(fixtures, fh, indent=2)


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic OmniPulse datasets.")
    parser.add_argument("--records", type=int, default=1000, help="Number of records to generate")
    parser.add_argument("--format", choices=["csv", "jsonl"], default="csv", help="Output file format")
    parser.add_argument("--output", type=Path, required=False, help="Output file path")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    parser.add_argument(
        "--init-samples",
        action="store_true",
        help="Regenerate all default files in sample_data/",
    )
    args = parser.parse_args()

    configure_logging(level="INFO")
    if args.init_samples:
        create_sample_datasets()
        return

    out = args.output or (PROJECT_ROOT / "data" / f"synthetic_orders_{args.records}.{args.format}")
    cfg = SyntheticDataConfig(num_records=args.records, seed=args.seed)
    generate_ecommerce_dataset(out, file_format=args.format, config=cfg)


if __name__ == "__main__":
    main()
