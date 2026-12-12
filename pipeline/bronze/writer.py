"""Bronze layer writer preserving raw e-commerce & weather payloads with metadata."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from config.settings import Settings, get_settings, resolve_execution_engine
from ingestion.common.logging_utils import get_logger
from ingestion.ecommerce.ingestor import IngestionResult
from ingestion.weather.client import WeatherFetchResult

logger = get_logger("pipeline.bronze")


@dataclass
class BronzeWriteSummary:
    """Metadata summary returned after persisting raw Bronze batches."""

    batch_id: str
    ingestion_date: str
    orders_written: int
    orders_quarantined: int
    weather_written: int
    storage_format: str
    orders_path: str
    weather_path: str


class BronzeWriter:
    """Persists raw ingested payloads without overwriting historical partitions."""

    def __init__(self, settings: Settings | None = None, engine: str | None = None) -> None:
        self.settings = settings or get_settings()
        self.settings.ensure_directories()
        self.engine = resolve_execution_engine(engine or self.settings.omnipulse_engine)

    def _append_manifest(self, entry: dict[str, Any]) -> None:
        meta_dir = self.settings.bronze_dir / "_metadata"
        meta_dir.mkdir(parents=True, exist_ok=True)
        with open(meta_dir / "batches.jsonl", "a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, default=str) + "\n")

    def _write_quarantine(self, records: list[dict[str, Any]], batch_id: str, stage: str) -> None:
        if not records:
            return
        q_dir = self.settings.quarantine_dir / stage
        q_dir.mkdir(parents=True, exist_ok=True)
        safe_batch = re.sub(r"[^A-Za-z0-9_.-]+", "_", batch_id)
        q_file = q_dir / f"{safe_batch}_rejected.jsonl"
        now_iso = datetime.now(timezone.utc).isoformat()
        with open(q_file, "w", encoding="utf-8") as fh:
            for rec in records:
                row = dict(rec)
                row.setdefault("_quarantined_at", now_iso)
                row.setdefault("batch_id", batch_id)
                row.setdefault("stage", stage)
                fh.write(json.dumps(row, default=str) + "\n")

    @staticmethod
    def _safe_sql_literal(value: str) -> str:
        return re.sub(r"[^A-Za-z0-9_.:-]+", "_", value)

    def write_ecommerce_batch(self, ingestion_result: IngestionResult) -> Path:
        """Append raw e-commerce records to Bronze partitioned by ingestion_date."""
        ingestion_date = ingestion_result.ingested_at[:10]
        batch_id = ingestion_result.batch_id

        # Quarantine schema/validation rejects from ingestion without losing them
        self._write_quarantine(ingestion_result.rejected_records, batch_id, stage="ingestion")

        orders_base = self.settings.bronze_dir / "ecommerce_orders"
        if not ingestion_result.valid_records:
            return orders_base

        rows = []
        for rec in ingestion_result.valid_records:
            row = dict(rec)
            row["ingestion_date"] = ingestion_date
            rows.append(row)

        if self.engine == "spark":
            from transformations.spark_transformations import (
                BRONZE_ORDERS_SPARK_SCHEMA,
                create_spark_session,
            )

            spark = create_spark_session("OmniPulse-Bronze")
            df = spark.createDataFrame(rows, schema=BRONZE_ORDERS_SPARK_SCHEMA).withColumn(
                "ingestion_date",
                __import__("pyspark.sql.functions", fromlist=["lit"]).lit(ingestion_date),
            )
            safe_batch = self._safe_sql_literal(batch_id)
            try:
                (
                    df.write.format("delta")
                    .mode("overwrite")
                    .option("replaceWhere", f"batch_id = '{safe_batch}' AND ingestion_date = '{ingestion_date}'")
                    .partitionBy("ingestion_date")
                    .save(str(orders_base))
                )
                fmt = "delta"
            except Exception:
                df.write.mode("append").partitionBy("ingestion_date").parquet(str(orders_base))
                fmt = "parquet"
        else:
            part_dir = orders_base / f"ingestion_date={ingestion_date}"
            part_dir.mkdir(parents=True, exist_ok=True)
            out_parquet = part_dir / f"{batch_id}.parquet"
            pd.DataFrame(rows).to_parquet(out_parquet, index=False)
            # Also store raw JSONL copy for human-readable raw payload preservation
            out_jsonl = part_dir / f"{batch_id}.jsonl"
            with open(out_jsonl, "w", encoding="utf-8") as fh:
                for row in rows:
                    fh.write(json.dumps(row, default=str) + "\n")
            fmt = "parquet+jsonl"

        self._append_manifest(
            {
                "dataset": "ecommerce_orders",
                "batch_id": batch_id,
                "source_system": ingestion_result.source_system,
                "ingestion_date": ingestion_date,
                "record_count": len(rows),
                "quarantined_count": len(ingestion_result.rejected_records),
                "storage_format": fmt,
                "written_at": datetime.now(timezone.utc).isoformat(),
            }
        )
        logger.info(
            "Bronze ecommerce batch written: batch=%s rows=%d format=%s",
            batch_id,
            len(rows),
            fmt,
        )
        return orders_base

    def write_weather_batch(self, weather_result: WeatherFetchResult) -> Path:
        """Append raw OpenWeatherMap JSON responses & normalized payloads to Bronze."""
        ingestion_date = weather_result.fetched_at[:10]
        batch_id = weather_result.batch_id
        weather_base = self.settings.bronze_dir / "weather_observations"
        raw_json_dir = self.settings.bronze_dir / "weather_raw_json" / f"ingestion_date={ingestion_date}"

        if weather_result.raw_payloads:
            raw_json_dir.mkdir(parents=True, exist_ok=True)
            with open(raw_json_dir / f"{batch_id}.jsonl", "w", encoding="utf-8") as fh:
                for item in weather_result.raw_payloads:
                    fh.write(json.dumps(item, default=str) + "\n")

        if not weather_result.normalized_records:
            return weather_base

        rows = []
        for rec in weather_result.normalized_records:
            row = dict(rec)
            row["ingestion_date"] = ingestion_date
            rows.append(row)

        if self.engine == "spark":
            from transformations.spark_transformations import (
                BRONZE_WEATHER_SPARK_SCHEMA,
                create_spark_session,
            )

            spark = create_spark_session("OmniPulse-Bronze")
            df = spark.createDataFrame(rows, schema=BRONZE_WEATHER_SPARK_SCHEMA).withColumn(
                "ingestion_date",
                __import__("pyspark.sql.functions", fromlist=["lit"]).lit(ingestion_date),
            )
            safe_batch = self._safe_sql_literal(batch_id)
            try:
                (
                    df.write.format("delta")
                    .mode("overwrite")
                    .option("replaceWhere", f"batch_id = '{safe_batch}' AND ingestion_date = '{ingestion_date}'")
                    .partitionBy("ingestion_date")
                    .save(str(weather_base))
                )
                fmt = "delta"
            except Exception:
                df.write.mode("append").partitionBy("ingestion_date").parquet(str(weather_base))
                fmt = "parquet"
        else:
            part_dir = weather_base / f"ingestion_date={ingestion_date}"
            part_dir.mkdir(parents=True, exist_ok=True)
            pd.DataFrame(rows).to_parquet(part_dir / f"{batch_id}.parquet", index=False)
            fmt = "parquet+jsonl"

        self._append_manifest(
            {
                "dataset": "weather_observations",
                "batch_id": batch_id,
                "source_system": f"weather_{weather_result.mode}",
                "ingestion_date": ingestion_date,
                "record_count": len(rows),
                "failures": len(weather_result.failures),
                "storage_format": fmt,
                "written_at": datetime.now(timezone.utc).isoformat(),
            }
        )
        return weather_base

    def write_all(
        self,
        ingestion_result: IngestionResult,
        weather_result: WeatherFetchResult,
    ) -> BronzeWriteSummary:
        """Persist both e-commerce and weather batches to Bronze."""
        orders_path = self.write_ecommerce_batch(ingestion_result)
        weather_path = self.write_weather_batch(weather_result)
        fmt = "delta" if self.engine == "spark" else "parquet+jsonl"
        return BronzeWriteSummary(
            batch_id=ingestion_result.batch_id,
            ingestion_date=ingestion_result.ingested_at[:10],
            orders_written=len(ingestion_result.valid_records),
            orders_quarantined=len(ingestion_result.rejected_records),
            weather_written=len(weather_result.normalized_records),
            storage_format=fmt,
            orders_path=str(orders_path),
            weather_path=str(weather_path),
        )
