"""Gold layer builder producing Star Schema tables from validated Silver datasets."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from config.settings import Settings, get_settings, resolve_execution_engine
from data_quality.validator import DataQualityValidator
from ingestion.common.logging_utils import get_logger
from transformations.local_transformations import build_gold_star_schema_local

logger = get_logger("pipeline.gold")


@dataclass
class GoldBuildSummary:
    """Row counts and paths for generated Star Schema tables."""

    run_id: str
    engine: str
    table_counts: dict[str, int]
    gold_dir: str


class GoldBuilder:
    """Materializes Star Schema dimensions and fact_orders (order-item grain)."""

    GOLD_TABLES = (
        "dim_customers",
        "dim_products",
        "dim_locations",
        "dim_date",
        "dim_weather_daily",
        "fact_orders",
    )

    def __init__(self, settings: Settings | None = None, engine: str | None = None) -> None:
        self.settings = settings or get_settings()
        self.settings.ensure_directories()
        self.engine = resolve_execution_engine(engine or self.settings.omnipulse_engine)
        self.dq_validator = DataQualityValidator(settings=self.settings)

    def build(self, run_id: str, validate_ri: bool = True) -> GoldBuildSummary:
        """Build Star Schema tables from Silver and persist to Gold storage."""
        silver_orders_dir = self.settings.silver_dir / "orders_clean"
        silver_weather_dir = self.settings.silver_dir / "weather_daily"

        if self.engine == "spark":
            from transformations.spark_transformations import (
                build_gold_star_schema_spark,
                create_spark_session,
            )

            spark = create_spark_session("OmniPulse-Gold")
            try:
                silver_orders_df = spark.read.format("delta").load(str(silver_orders_dir))
                silver_weather_df = spark.read.format("delta").load(str(silver_weather_dir))
                use_delta = True
            except Exception:
                silver_orders_df = spark.read.parquet(str(silver_orders_dir))
                silver_weather_df = spark.read.parquet(str(silver_weather_dir))
                use_delta = False

            
            spark_tables = build_gold_star_schema_spark(silver_orders_df, silver_weather_df)
            table_counts: dict[str, int] = {}
            pandas_tables: dict[str, pd.DataFrame] = {}

            for name, sdf in spark_tables.items():
                out_dir = self.settings.gold_dir / name
                out_dir.mkdir(parents=True, exist_ok=True)

                if use_delta:
                    sdf.write.format("delta").mode("overwrite").save(str(out_dir))
                else:
                    sdf.write.mode("overwrite").parquet(str(out_dir))

                pdf = sdf.toPandas()

                # Save the latest Spark output as the canonical
                # Parquet snapshot consumed by the PostgreSQL loader.
                pdf.to_parquet(out_dir / f"{name}.parquet", index=False)

                pandas_tables[name] = pdf
                table_counts[name] = len(pdf)

            if validate_ri:
                self.dq_validator.validate_gold_referential_integrity(
                    pandas_tables, run_id=run_id
                )

        else:
            orders_path = silver_orders_dir / "orders_clean.parquet"
            weather_path = silver_weather_dir / "weather_daily.parquet"

            silver_orders_pdf = pd.read_parquet(orders_path)
            silver_weather_pdf = (
                pd.read_parquet(weather_path)
                if weather_path.exists()
                else pd.DataFrame()
            )

            pandas_tables = build_gold_star_schema_local(
                silver_orders_pdf, silver_weather_pdf
            )

            if validate_ri:
                self.dq_validator.validate_gold_referential_integrity(
                    pandas_tables, run_id=run_id
                )

            table_counts = {}

            for name, pdf in pandas_tables.items():
                out_dir = self.settings.gold_dir / name
                out_dir.mkdir(parents=True, exist_ok=True)

                pdf.to_parquet(out_dir / f"{name}.parquet", index=False)
                table_counts[name] = len(pdf)

        logger.info(
            "Gold star schema built (engine=%s): %s",
            self.engine,
            table_counts,
        )

        return GoldBuildSummary(
            run_id=run_id,
            engine=self.engine,
            table_counts=table_counts,
            gold_dir=str(self.settings.gold_dir),
        )

