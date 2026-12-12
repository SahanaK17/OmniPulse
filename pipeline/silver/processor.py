"""Silver layer processor reading Bronze partitions and producing cleansed tables (WAP)."""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from config.settings import Settings, get_settings, resolve_execution_engine
from ingestion.common.logging_utils import get_logger
from transformations.local_transformations import (
    transform_orders_silver_local,
    transform_weather_silver_local,
)

logger = get_logger("pipeline.silver")


@dataclass
class SilverProcessingSummary:
    """Metrics produced by a Silver processing run."""

    run_id: str
    engine: str
    total_orders_input: int
    valid_orders: int
    rejected_orders: int
    duplicates_removed: int
    null_violations: int
    weather_daily_rows: int
    silver_orders_path: str
    silver_weather_path: str


class SilverProcessor:
    """Transforms Bronze raw records into staged/published Silver datasets."""

    def __init__(self, settings: Settings | None = None, engine: str | None = None) -> None:
        self.settings = settings or get_settings()
        self.settings.ensure_directories()
        self.engine = resolve_execution_engine(engine or self.settings.omnipulse_engine)

    @staticmethod
    def _read_parquet_tree_local(base_dir: Path) -> pd.DataFrame:
        if not base_dir.exists():
            return pd.DataFrame()
        files = sorted(base_dir.rglob("*.parquet"))
        if not files:
            return pd.DataFrame()
        frames = [pd.read_parquet(f) for f in files]
        return pd.concat(frames, ignore_index=True)

    def _staging_root(self, run_id: str) -> Path:
        return self.settings.silver_dir / "_staging" / run_id

    def _write_silver_quarantine_local(self, rejected_df: pd.DataFrame, run_id: str) -> None:
        if rejected_df.empty:
            return
        q_dir = self.settings.quarantine_dir / "silver"
        q_dir.mkdir(parents=True, exist_ok=True)
        q_path = q_dir / f"{run_id}_rejected.jsonl"
        records = rejected_df.to_dict(orient="records")
        with open(q_path, "w", encoding="utf-8") as fh:
            for rec in records:
                rec["run_id"] = run_id
                rec["stage"] = "silver"
                fh.write(json.dumps(rec, default=str) + "\n")

    def promote_staging(self, run_id: str) -> None:
        """Atomically promote validated staged Silver outputs into published Silver paths."""
        staging_root = self._staging_root(run_id)
        if not staging_root.exists():
            return
        for table_name in ("orders_clean", "weather_daily"):
            staged = staging_root / table_name
            target = self.settings.silver_dir / table_name
            if staged.exists():
                if target.exists():
                    shutil.rmtree(target)
                shutil.move(str(staged), str(target))
        shutil.rmtree(staging_root, ignore_errors=True)
        logger.info("Promoted Silver staging tables for run_id=%s", run_id)

    def load_orders_dataframe(self, run_id: str | None = None, staged: bool = False) -> pd.DataFrame:
        """Read Silver orders DataFrame from either staging or published Silver."""
        base = self._staging_root(run_id) if (staged and run_id) else self.settings.silver_dir
        orders_dir = base / "orders_clean"
        pq = orders_dir / "orders_clean.parquet"
        if pq.exists():
            return pd.read_parquet(pq)
        parts = sorted(orders_dir.rglob("*.parquet")) if orders_dir.exists() else []
        if not parts:
            return pd.DataFrame()
        return pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)

    def run(self, run_id: str, promote: bool = True) -> SilverProcessingSummary:
        """Execute Silver cleansing, deduplication, weather aggregation, and quarantine.

        When `promote=False` (Write-Audit-Publish), outputs remain in `silver/_staging/<run_id>`
        until `promote_staging(run_id)` is called after Data Quality passes.
        """
        bronze_orders_dir = self.settings.bronze_dir / "ecommerce_orders"
        bronze_weather_dir = self.settings.bronze_dir / "weather_observations"
        staging_root = self._staging_root(run_id)
        silver_orders_dir = staging_root / "orders_clean"
        silver_weather_dir = staging_root / "weather_daily"

        if self.engine == "spark":
            from transformations.spark_transformations import (
                BRONZE_WEATHER_SPARK_SCHEMA,
                create_spark_session,
                transform_orders_silver_spark,
                transform_weather_silver_spark,
            )

            spark = create_spark_session("OmniPulse-Silver")
            try:
                bronze_orders_df = spark.read.format("delta").load(str(bronze_orders_dir))
                use_delta = True
            except Exception:
                bronze_orders_df = spark.read.parquet(str(bronze_orders_dir))
                use_delta = False

            if bronze_weather_dir.exists() and any(bronze_weather_dir.rglob("*")):
                try:
                    bronze_weather_df = spark.read.format("delta").load(str(bronze_weather_dir))
                except Exception:
                    bronze_weather_df = spark.read.parquet(str(bronze_weather_dir))
            else:
                bronze_weather_df = spark.createDataFrame([], schema=BRONZE_WEATHER_SPARK_SCHEMA)

            silver_orders_df, rejected_df, metrics = transform_orders_silver_spark(
                bronze_orders_df, spark
            )
            silver_weather_df = transform_weather_silver_spark(bronze_weather_df)

            if use_delta:
                silver_orders_df.write.format("delta").mode("overwrite").save(str(silver_orders_dir))
                silver_weather_df.write.format("delta").mode("overwrite").save(str(silver_weather_dir))
                if metrics["rejected_records"] > 0:
                    rejected_df.write.format("delta").mode("append").save(
                        str(self.settings.quarantine_dir / "silver_orders")
                    )
            else:
                silver_orders_df.write.mode("overwrite").parquet(str(silver_orders_dir))
                silver_weather_df.write.mode("overwrite").parquet(str(silver_weather_dir))
                if metrics["rejected_records"] > 0:
                    rejected_df.write.mode("append").parquet(
                        str(self.settings.quarantine_dir / "silver_orders")
                    )

            weather_count = silver_weather_df.count()
            summary = SilverProcessingSummary(
                run_id=run_id,
                engine="spark",
                total_orders_input=metrics["total_input"],
                valid_orders=metrics["valid_records"],
                rejected_orders=metrics["rejected_records"],
                duplicates_removed=metrics["duplicates_removed"],
                null_violations=0,
                weather_daily_rows=weather_count,
                silver_orders_path=str(self.settings.silver_dir / "orders_clean"),
                silver_weather_path=str(self.settings.silver_dir / "weather_daily"),
            )
        else:
            bronze_orders_df = self._read_parquet_tree_local(bronze_orders_dir)
            bronze_weather_df = self._read_parquet_tree_local(bronze_weather_dir)

            silver_orders_df, rejected_df, metrics = transform_orders_silver_local(bronze_orders_df)
            silver_weather_df = transform_weather_silver_local(bronze_weather_df)

            self._write_silver_quarantine_local(rejected_df, run_id)

            silver_orders_dir.mkdir(parents=True, exist_ok=True)
            silver_weather_dir.mkdir(parents=True, exist_ok=True)
            silver_orders_df.to_parquet(silver_orders_dir / "orders_clean.parquet", index=False)
            silver_weather_df.to_parquet(silver_weather_dir / "weather_daily.parquet", index=False)

            summary = SilverProcessingSummary(
                run_id=run_id,
                engine="local",
                total_orders_input=metrics["total_input"],
                valid_orders=metrics["valid_records"],
                rejected_orders=metrics["rejected_records"],
                duplicates_removed=metrics["duplicates_removed"],
                null_violations=metrics["null_violations"],
                weather_daily_rows=len(silver_weather_df),
                silver_orders_path=str(self.settings.silver_dir / "orders_clean" / "orders_clean.parquet"),
                silver_weather_path=str(self.settings.silver_dir / "weather_daily" / "weather_daily.parquet"),
            )

        if promote:
            self.promote_staging(run_id)

        logger.info(
            "Silver processing complete (engine=%s, promote=%s): input=%d valid=%d rejected=%d dups_removed=%d weather_rows=%d",
            summary.engine,
            promote,
            summary.total_orders_input,
            summary.valid_orders,
            summary.rejected_orders,
            summary.duplicates_removed,
            summary.weather_daily_rows,
        )
        return summary
