"""Idempotent PostgreSQL Star Schema loader with UPSERT, transactions, and incremental sync."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from config.settings import PROJECT_ROOT, Settings, get_settings
from ingestion.common.logging_utils import get_logger
from ingestion.common.retry import retry_with_backoff

logger = get_logger("warehouse.loader")


@dataclass
class WarehouseLoadSummary:
    """Counts and metadata from synchronizing Gold tables into PostgreSQL."""

    run_id: str
    table_upserts: dict[str, int]
    incremental_watermark_used: str | None
    status: str


class PostgresWarehouseLoader:
    """Loads Gold Star Schema Parquet/Delta tables idempotently into PostgreSQL."""

    def __init__(
        self,
        settings: Settings | None = None,
        connect_fn: Callable[..., Any] | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.connect_fn = connect_fn or psycopg2.connect
        self.schema_dir = PROJECT_ROOT / "warehouse" / "schemas"

    def _get_connection(self):
        def _connect():
            return self.connect_fn(
                host=self.settings.postgres_host,
                port=self.settings.postgres_port,
                dbname=self.settings.postgres_db,
                user=self.settings.postgres_user,
                password=self.settings.postgres_password,
                connect_timeout=5,
            )

        return retry_with_backoff(
            _connect,
            max_retries=2,
            base_delay_seconds=0.5,
            retryable_exceptions=(psycopg2.OperationalError,),
        )

    def ensure_schema(self) -> None:
        """Execute DDL and index creation scripts idempotently."""
        sql_files = sorted(self.schema_dir.glob("*.sql"))
        conn = self._get_connection()
        try:
            with conn:
                with conn.cursor() as cur:
                    for sql_path in sql_files:
                        cur.execute(sql_path.read_text(encoding="utf-8"))
            logger.info("PostgreSQL warehouse schema verified (%d scripts).", len(sql_files))
        finally:
            conn.close()

    @staticmethod
    def _read_gold_table(gold_dir: Path, table_name: str) -> pd.DataFrame:
        table_dir = gold_dir / table_name
        parquet_file = table_dir / f"{table_name}.parquet"
        if parquet_file.exists():
            return pd.read_parquet(parquet_file)
        parts = sorted(table_dir.glob("*.parquet"))
        if not parts:
            return pd.DataFrame()
        return pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)

    def _get_last_watermark(self, cur: Any) -> datetime | None:
        cur.execute(
            """
            SELECT MAX(COALESCE(max_ingested_at, max_updated_at))
            FROM warehouse.etl_batch_runs
            WHERE status = 'SUCCEEDED'
            """
        )
        row = cur.fetchone()
        return row[0] if row and row[0] is not None else None

    def _upsert_dataframe(
        self,
        cur: Any,
        sql: str,
        rows: list[tuple[Any, ...]],
    ) -> int:
        if not rows:
            return 0
        execute_values(cur, sql, rows, page_size=1000)
        return len(rows)

    def load_gold_tables(
        self,
        run_id: str,
        batch_id: str,
        source_file: str = "",
        incremental: bool = True,
    ) -> WarehouseLoadSummary:
        """Load Gold Star Schema into PostgreSQL within a single atomic transaction."""
        gold_dir = self.settings.gold_dir
        tables = {
            name: self._read_gold_table(gold_dir, name)
            for name in (
                "dim_customers",
                "dim_products",
                "dim_locations",
                "dim_date",
                "dim_weather_daily",
                "fact_orders",
            )
        }

        conn = self._get_connection()
        upserts: dict[str, int] = {}
        watermark_str: str | None = None

        try:
            with conn:
                with conn.cursor() as cur:
                    last_wm = self._get_last_watermark(cur) if incremental else None
                    if last_wm is not None:
                        watermark_str = last_wm.isoformat()

                    # 1. dim_customers
                    cust_df = tables["dim_customers"]
                    cust_rows = [
                        (int(r.customer_key), str(r.customer_id), str(r.customer_name), str(r.customer_segment))
                        for r in cust_df.itertuples(index=False)
                    ]
                    upserts["dim_customers"] = self._upsert_dataframe(
                        cur,
                        """
                        INSERT INTO warehouse.dim_customers (customer_key, customer_id, customer_name, customer_segment)
                        VALUES %s
                        ON CONFLICT (customer_key) DO UPDATE SET
                            customer_name = EXCLUDED.customer_name,
                            customer_segment = EXCLUDED.customer_segment,
                            loaded_at = NOW()
                        """,
                        cust_rows,
                    )

                    # 2. dim_products
                    prod_df = tables["dim_products"]
                    prod_rows = [
                        (int(r.product_key), str(r.product_id), str(r.product_name), str(r.category), float(r.unit_price))
                        for r in prod_df.itertuples(index=False)
                    ]
                    upserts["dim_products"] = self._upsert_dataframe(
                        cur,
                        """
                        INSERT INTO warehouse.dim_products (product_key, product_id, product_name, category, unit_price)
                        VALUES %s
                        ON CONFLICT (product_key) DO UPDATE SET
                            product_name = EXCLUDED.product_name,
                            category = EXCLUDED.category,
                            unit_price = EXCLUDED.unit_price,
                            loaded_at = NOW()
                        """,
                        prod_rows,
                    )

                    # 3. dim_locations
                    loc_df = tables["dim_locations"]
                    loc_rows = [
                        (int(r.location_key), str(r.city), str(r.state), str(r.pincode))
                        for r in loc_df.itertuples(index=False)
                    ]
                    upserts["dim_locations"] = self._upsert_dataframe(
                        cur,
                        """
                        INSERT INTO warehouse.dim_locations (location_key, city, state, pincode)
                        VALUES %s
                        ON CONFLICT (location_key) DO UPDATE SET
                            city = EXCLUDED.city,
                            state = EXCLUDED.state,
                            pincode = EXCLUDED.pincode,
                            loaded_at = NOW()
                        """,
                        loc_rows,
                    )

                    # 4. dim_date
                    date_df = tables["dim_date"]
                    date_rows = [
                        (int(r.date_key), str(r.full_date), int(r.day), int(r.month), int(r.quarter), int(r.year), str(r.weekday))
                        for r in date_df.itertuples(index=False)
                    ]
                    upserts["dim_date"] = self._upsert_dataframe(
                        cur,
                        """
                        INSERT INTO warehouse.dim_date (date_key, full_date, day, month, quarter, year, weekday)
                        VALUES %s
                        ON CONFLICT (date_key) DO UPDATE SET
                            full_date = EXCLUDED.full_date,
                            weekday = EXCLUDED.weekday
                        """,
                        date_rows,
                    )

                    # 5. dim_weather_daily
                    weather_df = tables["dim_weather_daily"]
                    weather_rows = [
                        (
                            int(r.weather_key),
                            int(r.location_key),
                            str(r.weather_date),
                            float(r.average_temperature),
                            float(r.precipitation),
                            float(r.average_wind_speed),
                            str(r.weather_condition),
                        )
                        for r in weather_df.itertuples(index=False)
                    ]
                    upserts["dim_weather_daily"] = self._upsert_dataframe(
                        cur,
                        """
                        INSERT INTO warehouse.dim_weather_daily (
                            weather_key, location_key, weather_date,
                            average_temperature, precipitation, average_wind_speed, weather_condition
                        )
                        VALUES %s
                        ON CONFLICT (weather_key) DO UPDATE SET
                            average_temperature = EXCLUDED.average_temperature,
                            precipitation = EXCLUDED.precipitation,
                            average_wind_speed = EXCLUDED.average_wind_speed,
                            weather_condition = EXCLUDED.weather_condition,
                            loaded_at = NOW()
                        """,
                        weather_rows,
                    )

                    # 6. fact_orders (processing-time watermark preserves late-arriving historical records)
                    fact_df = tables["fact_orders"].copy()
                    if not fact_df.empty:
                        fact_df["updated_at"] = pd.to_datetime(fact_df["updated_at"], utc=True)
                        if "ingested_at" in fact_df.columns:
                            fact_df["ingested_at"] = pd.to_datetime(fact_df["ingested_at"], utc=True)
                            if last_wm is not None:
                                wm_ts = (
                                    pd.Timestamp(last_wm).tz_convert("UTC")
                                    if last_wm.tzinfo
                                    else pd.Timestamp(last_wm, tz="UTC")
                                )
                                fact_df = fact_df[fact_df["ingested_at"] >= wm_ts]

                    fact_rows = [
                        (
                            str(r.order_id),
                            int(r.order_item_id),
                            int(r.customer_key),
                            int(r.product_key),
                            int(r.location_key),
                            int(r.date_key),
                            None if pd.isna(r.weather_key) else int(r.weather_key),
                            int(r.quantity),
                            float(r.revenue),
                            int(r.delivery_delay_mins),
                            str(r.order_status),
                            r.updated_at.to_pydatetime() if hasattr(r.updated_at, "to_pydatetime") else r.updated_at,
                        )
                        for r in fact_df.itertuples(index=False)
                    ]
                    upserts["fact_orders"] = self._upsert_dataframe(
                        cur,
                        """
                        INSERT INTO warehouse.fact_orders (
                            order_id, order_item_id, customer_key, product_key,
                            location_key, date_key, weather_key, quantity,
                            revenue, delivery_delay_mins, order_status, updated_at
                        )
                        VALUES %s
                        ON CONFLICT (order_id, order_item_id) DO UPDATE SET
                            customer_key = EXCLUDED.customer_key,
                            product_key = EXCLUDED.product_key,
                            location_key = EXCLUDED.location_key,
                            date_key = EXCLUDED.date_key,
                            weather_key = EXCLUDED.weather_key,
                            quantity = EXCLUDED.quantity,
                            revenue = EXCLUDED.revenue,
                            delivery_delay_mins = EXCLUDED.delivery_delay_mins,
                            order_status = EXCLUDED.order_status,
                            updated_at = EXCLUDED.updated_at,
                            loaded_at = NOW()
                        WHERE EXCLUDED.updated_at >= warehouse.fact_orders.updated_at
                        """,
                        fact_rows,
                    )

                    max_updated = (
                        tables["fact_orders"]["updated_at"].max()
                        if not tables["fact_orders"].empty
                        else datetime.now(timezone.utc)
                    )
                    if hasattr(max_updated, "to_pydatetime"):
                        max_updated = max_updated.to_pydatetime()

                    max_ingested = (
                        pd.to_datetime(tables["fact_orders"]["ingested_at"], utc=True).max()
                        if (not tables["fact_orders"].empty and "ingested_at" in tables["fact_orders"].columns)
                        else datetime.now(timezone.utc)
                    )
                    if hasattr(max_ingested, "to_pydatetime"):
                        max_ingested = max_ingested.to_pydatetime()

                    cur.execute(
                        """
                        INSERT INTO warehouse.etl_batch_runs (
                            run_id, batch_id, source_file, status, records_loaded,
                            max_updated_at, max_ingested_at, completed_at
                        )
                        VALUES (%s, %s, %s, 'SUCCEEDED', %s, %s, %s, NOW())
                        ON CONFLICT (run_id) DO UPDATE SET
                            status = 'SUCCEEDED',
                            records_loaded = EXCLUDED.records_loaded,
                            max_updated_at = EXCLUDED.max_updated_at,
                            max_ingested_at = EXCLUDED.max_ingested_at,
                            completed_at = NOW()
                        """,
                        (run_id, batch_id, source_file, upserts["fact_orders"], max_updated, max_ingested),
                    )
            logger.info("PostgreSQL sync succeeded for run_id=%s: %s", run_id, upserts)
            return WarehouseLoadSummary(
                run_id=run_id,
                table_upserts=upserts,
                incremental_watermark_used=watermark_str,
                status="SUCCEEDED",
            )
        except Exception:
            logger.exception("PostgreSQL sync failed and rolled back for run_id=%s", run_id)
            raise
