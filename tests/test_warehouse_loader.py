"""Tests for PostgreSQL UPSERT loader, transaction handling, and idempotency."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pandas as pd
import pytest

from warehouse.loaders.postgres_loader import PostgresWarehouseLoader


def _write_gold_fixtures(gold_dir):
    tables = {
        "dim_customers": pd.DataFrame(
            [{"customer_key": 101, "customer_id": "CUST-1", "customer_name": "Alice", "customer_segment": "VIP"}]
        ),
        "dim_products": pd.DataFrame(
            [{"product_key": 201, "product_id": "PROD-1", "product_name": "Lamp", "category": "Home", "unit_price": 49.0}]
        ),
        "dim_locations": pd.DataFrame(
            [{"location_key": 301, "city": "Mumbai", "state": "Maharashtra", "pincode": "400001"}]
        ),
        "dim_date": pd.DataFrame(
            [{"date_key": 20261015, "full_date": "2026-10-15", "day": 15, "month": 10, "quarter": 4, "year": 2026, "weekday": "Thursday"}]
        ),
        "dim_weather_daily": pd.DataFrame(
            [
                {
                    "weather_key": 401,
                    "location_key": 301,
                    "weather_date": "2026-10-15",
                    "average_temperature": 28.5,
                    "precipitation": 1.2,
                    "average_wind_speed": 4.0,
                    "weather_condition": "Clouds",
                }
            ]
        ),
        "fact_orders": pd.DataFrame(
            [
                {
                    "order_id": "ORD-1",
                    "order_item_id": 1,
                    "customer_key": 101,
                    "product_key": 201,
                    "location_key": 301,
                    "date_key": 20261015,
                    "weather_key": 401,
                    "quantity": 2,
                    "revenue": 98.0,
                    "delivery_delay_mins": 20,
                    "order_status": "DELIVERED",
                    "updated_at": datetime(2026, 10, 15, 12, 0, tzinfo=timezone.utc),
                    "ingested_at": datetime(2026, 10, 15, 12, 5, tzinfo=timezone.utc),
                }
            ]
        ),
    }
    for name, df in tables.items():
        tdir = gold_dir / name
        tdir.mkdir(parents=True, exist_ok=True)
        df.to_parquet(tdir / f"{name}.parquet", index=False)


def test_postgres_loader_executes_upserts_and_watermark(isolated_settings, monkeypatch):
    _write_gold_fixtures(isolated_settings.gold_dir)

    executed_sql: list[str] = []

    mock_cur = MagicMock()
    mock_cur.fetchone.return_value = (None,)
    mock_cur.__enter__ = MagicMock(return_value=mock_cur)
    mock_cur.__exit__ = MagicMock(return_value=False)

    mock_conn = MagicMock()
    mock_conn.cursor.return_value = mock_cur
    mock_conn.__enter__ = MagicMock(return_value=mock_conn)
    mock_conn.__exit__ = MagicMock(return_value=False)

    def fake_execute_values(cur, sql, argslist, page_size=1000):
        executed_sql.append(sql)

    monkeypatch.setattr("warehouse.loaders.postgres_loader.execute_values", fake_execute_values)

    loader = PostgresWarehouseLoader(settings=isolated_settings, connect_fn=lambda **kw: mock_conn)
    summary = loader.load_gold_tables(run_id="run_wh_1", batch_id="b1", source_file="orders.csv")

    assert summary.status == "SUCCEEDED"
    assert summary.table_upserts["fact_orders"] == 1
    assert summary.table_upserts["dim_customers"] == 1
    assert len(executed_sql) == 6
    assert all("ON CONFLICT" in sql for sql in executed_sql)
    assert any("ON CONFLICT (order_id, order_item_id) DO UPDATE" in sql for sql in executed_sql)


def test_postgres_loader_propagates_failure_inside_transaction(isolated_settings, monkeypatch):
    _write_gold_fixtures(isolated_settings.gold_dir)

    mock_cur = MagicMock()
    mock_cur.fetchone.return_value = (None,)
    mock_cur.__enter__ = MagicMock(return_value=mock_cur)
    mock_cur.__exit__ = MagicMock(return_value=False)

    mock_conn = MagicMock()
    mock_conn.cursor.return_value = mock_cur
    mock_conn.__enter__ = MagicMock(return_value=mock_conn)
    mock_conn.__exit__ = MagicMock(return_value=False)

    def failing_execute_values(cur, sql, argslist, page_size=1000):
        if "fact_orders" in sql:
            raise RuntimeError("Simulated constraint violation")

    monkeypatch.setattr("warehouse.loaders.postgres_loader.execute_values", failing_execute_values)

    loader = PostgresWarehouseLoader(settings=isolated_settings, connect_fn=lambda **kw: mock_conn)
    with pytest.raises(RuntimeError, match="Simulated constraint violation"):
        loader.load_gold_tables(run_id="run_wh_fail", batch_id="b1")
    # Context manager __exit__ called with exception so psycopg2 rolls back
    assert mock_conn.__exit__.call_args[0][0] is RuntimeError


def test_postgres_loader_preserves_late_arriving_records_with_ingested_at_watermark(
    isolated_settings, monkeypatch
):
    _write_gold_fixtures(isolated_settings.gold_dir)
    # Overwrite fact_orders with a late-arriving historical order (updated_at=Oct 10, ingested_at=Oct 20)
    fact_path = isolated_settings.gold_dir / "fact_orders" / "fact_orders.parquet"
    fact_df = pd.read_parquet(fact_path)
    fact_df["updated_at"] = datetime(2026, 10, 10, 9, 0, tzinfo=timezone.utc)
    fact_df["ingested_at"] = datetime(2026, 10, 20, 9, 0, tzinfo=timezone.utc)
    fact_df.to_parquet(fact_path, index=False)

    executed_batches: list[tuple[str, int]] = []
    mock_cur = MagicMock()
    # Previous watermark was Oct 15 (newer than late record's updated_at Oct 10, older than ingested_at Oct 20)
    mock_cur.fetchone.return_value = (datetime(2026, 10, 15, 12, 0, tzinfo=timezone.utc),)
    mock_cur.__enter__ = MagicMock(return_value=mock_cur)
    mock_cur.__exit__ = MagicMock(return_value=False)

    mock_conn = MagicMock()
    mock_conn.cursor.return_value = mock_cur
    mock_conn.__enter__ = MagicMock(return_value=mock_conn)
    mock_conn.__exit__ = MagicMock(return_value=False)

    def fake_execute_values(cur, sql, argslist, page_size=1000):
        executed_batches.append((sql, len(argslist)))

    monkeypatch.setattr("warehouse.loaders.postgres_loader.execute_values", fake_execute_values)

    loader = PostgresWarehouseLoader(settings=isolated_settings, connect_fn=lambda **kw: mock_conn)
    summary = loader.load_gold_tables(run_id="run_late_1", batch_id="b_late")
    assert summary.table_upserts["fact_orders"] == 1
    fact_sql = [s for s, _ in executed_batches if "fact_orders" in s][0]
    assert "WHERE EXCLUDED.updated_at >= warehouse.fact_orders.updated_at" in fact_sql


@pytest.mark.postgres
def test_live_postgres_idempotent_upsert(isolated_settings):
    if not os.getenv("OMNIPULSE_TEST_LIVE_POSTGRES"):
        pytest.skip("Set OMNIPULSE_TEST_LIVE_POSTGRES=1 with a running Postgres instance to execute.")
    _write_gold_fixtures(isolated_settings.gold_dir)
    loader = PostgresWarehouseLoader(settings=isolated_settings)
    loader.ensure_schema()
    s1 = loader.load_gold_tables(run_id="run_live_1", batch_id="b1", incremental=False)
    s2 = loader.load_gold_tables(run_id="run_live_2", batch_id="b2", incremental=False)
    assert s1.table_upserts["fact_orders"] == 1
    assert s2.table_upserts["fact_orders"] == 1
