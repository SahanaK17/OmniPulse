"""E-Commerce CSV and JSON ingestion service (historical and incremental batches)."""

from __future__ import annotations

import csv
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ingestion.common.logging_utils import get_logger
from ingestion.common.schemas import (
    validate_ecommerce_records,
    validate_ecommerce_schema_columns,
)

logger = get_logger("ecommerce.ingestor")


@dataclass
class IngestionResult:
    """Summary and extracted records from an e-commerce ingestion batch."""

    batch_id: str
    source_file: str
    source_system: str
    ingested_at: str
    total_raw_records: int
    valid_records: list[dict[str, Any]] = field(default_factory=list)
    rejected_records: list[dict[str, Any]] = field(default_factory=list)
    duplicate_count_in_batch: int = 0
    schema_valid: bool = True
    missing_columns: list[str] = field(default_factory=list)


class EcommerceIngestor:
    """Reads CSV, JSON array, or JSONL files, validates schemas, and flags duplicates."""

    def __init__(self, source_system: str = "ecommerce_orders") -> None:
        self.source_system = source_system

    @staticmethod
    def _read_raw_records(file_path: Path) -> tuple[list[str], list[dict[str, Any]]]:
        suffix = file_path.suffix.lower()
        if suffix == ".csv":
            with open(file_path, "r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh)
                columns = list(reader.fieldnames or [])
                rows = [dict(row) for row in reader]
            return columns, rows

        if suffix in {".json", ".jsonl"}:
            with open(file_path, "r", encoding="utf-8") as fh:
                content = fh.read().strip()
            if not content:
                return [], []
            if content.startswith("["):
                rows = json.loads(content)
            else:
                rows = [json.loads(line) for line in content.splitlines() if line.strip()]
            columns = list(rows[0].keys()) if rows else []
            return columns, rows

        raise ValueError(f"Unsupported e-commerce input format: {file_path.suffix}")

    @staticmethod
    def _normalize_raw_types(row: dict[str, Any]) -> dict[str, Any]:
        """Normalize empty/missing strings from CSV into defaults without masking invalid zeros."""
        cleaned = dict(row)
        if cleaned.get("order_item_id") in (None, ""):
            cleaned["order_item_id"] = 1
        if cleaned.get("discount") in (None, ""):
            cleaned["discount"] = 0.0
        if cleaned.get("delivery_delay_mins") in (None, ""):
            cleaned["delivery_delay_mins"] = 0
        if cleaned.get("customer_segment") in (None, ""):
            cleaned["customer_segment"] = "Consumer"
        return cleaned

    @staticmethod
    def _count_batch_duplicates(records: list[dict[str, Any]]) -> int:
        seen: set[tuple[str, Any]] = set()
        dups = 0
        for rec in records:
            key = (str(rec.get("order_id", "")), rec.get("order_item_id", 1))
            if key in seen:
                dups += 1
            else:
                seen.add(key)
        return dups

    def ingest_file(
        self,
        file_path: Path,
        batch_id: str | None = None,
        source_system: str | None = None,
    ) -> IngestionResult:
        """Ingest a single historical or incremental e-commerce file."""
        path = Path(file_path)
        if not path.exists():
            raise FileNotFoundError(f"E-commerce input file not found: {path}")

        resolved_batch_id = batch_id or f"batch_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
        resolved_source = source_system or self.source_system
        ingested_at = datetime.now(timezone.utc).isoformat()

        columns, raw_rows = self._read_raw_records(path)
        schema_ok, missing_cols = validate_ecommerce_schema_columns(columns)

        if not schema_ok:
            logger.error(
                "Schema validation failed for %s; missing columns: %s",
                path,
                missing_cols,
            )
            return IngestionResult(
                batch_id=resolved_batch_id,
                source_file=str(path),
                source_system=resolved_source,
                ingested_at=ingested_at,
                total_raw_records=len(raw_rows),
                valid_records=[],
                rejected_records=[
                    {**r, "_rejection_reason": f"Missing required columns: {missing_cols}"}
                    for r in raw_rows
                ],
                schema_valid=False,
                missing_columns=missing_cols,
            )

        normalized_rows = [self._normalize_raw_types(r) for r in raw_rows]
        valid_records, rejected_records = validate_ecommerce_records(normalized_rows)
        dup_count = self._count_batch_duplicates(valid_records)

        for rec in valid_records:
            rec["_ingested_at"] = ingested_at
            rec["source_system"] = resolved_source
            rec["batch_id"] = resolved_batch_id
            rec["source_file"] = path.name

        for rec in rejected_records:
            rec["_ingested_at"] = ingested_at
            rec["source_system"] = resolved_source
            rec["batch_id"] = resolved_batch_id
            rec["source_file"] = path.name

        logger.info(
            "Ingested %s (batch=%s): total=%d valid=%d rejected=%d batch_dups=%d",
            path.name,
            resolved_batch_id,
            len(raw_rows),
            len(valid_records),
            len(rejected_records),
            dup_count,
        )

        return IngestionResult(
            batch_id=resolved_batch_id,
            source_file=str(path),
            source_system=resolved_source,
            ingested_at=ingested_at,
            total_raw_records=len(raw_rows),
            valid_records=valid_records,
            rejected_records=rejected_records,
            duplicate_count_in_batch=dup_count,
            schema_valid=True,
        )
