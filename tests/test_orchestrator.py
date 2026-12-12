"""Integration tests for end-to-end orchestration, idempotency, failure handling, and recovery."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from config.settings import PROJECT_ROOT
from data_quality.validator import DataQualityError
from ingestion.common.retry import RetryError
from pipeline.orchestrator.runner import DuplicateBatchError, PipelineOrchestrator


def test_end_to_end_historical_and_incremental_pipeline(isolated_settings):
    orch = PipelineOrchestrator(settings=isolated_settings)
    hist_src = PROJECT_ROOT / "sample_data" / "historical_orders.csv"
    inc_src = PROJECT_ROOT / "sample_data" / "incremental_orders_batch.csv"

    s1 = orch.run_pipeline(source_file=hist_src, skip_warehouse=True)
    assert s1.status == "SUCCEEDED"
    assert s1.records_ingested == 250
    assert s1.records_transformed == 215
    assert s1.records_rejected > 0
    assert Path(s1.summary_path).exists()
    assert Path(s1.dq_report_path).exists()
    dq_report = json.loads(
        Path(s1.dq_report_path).read_text(encoding="utf-8")
    )

    assert dq_report["overall_passed"] is True
    assert dq_report["total_records_processed"] == (
        dq_report["valid_records"]
        + dq_report["rejected_records"]
        + dq_report["duplicate_records"]
    )

    # Duplicate processing prevention
    with pytest.raises(DuplicateBatchError):
        orch.run_pipeline(source_file=hist_src, skip_warehouse=True)

    # Incremental batch processing updates total Gold facts
    s2 = orch.run_pipeline(source_file=inc_src, skip_warehouse=True)
    assert s2.status == "SUCCEEDED"
    assert s2.records_transformed > s1.records_transformed

    fact_df = pd.read_parquet(isolated_settings.gold_dir / "fact_orders" / "fact_orders.parquet")
    assert len(fact_df) == s2.records_transformed


def test_pipeline_failure_records_failed_summary_and_supports_recovery(isolated_settings, monkeypatch):
    orch = PipelineOrchestrator(settings=isolated_settings)
    hist_src = PROJECT_ROOT / "sample_data" / "historical_orders.csv"

    # Simulate Gold failure on first attempt after Bronze/Silver/DQ pass
    def boom(*args, **kwargs):
        raise RuntimeError("Simulated Gold write failure")

    monkeypatch.setattr(orch.gold_builder, "build", boom)
    with pytest.raises((RuntimeError, RetryError), match="Simulated Gold write failure"):
        orch.run_pipeline(
            source_file=hist_src,
            skip_warehouse=True,
            resume_run_id="run_recover_test",
        )

    failed_summary = json.loads(
        (isolated_settings.omnipulse_log_dir / "execution_summary_run_recover_test.json").read_text(
            encoding="utf-8"
        )
    )
    assert failed_summary["status"] == "FAILED"
    assert "data_quality" in failed_summary["completed_stages"]
    assert "gold" not in failed_summary["completed_stages"]

    # Restore Gold builder and resume from checkpoint without re-running ingestion/bronze/silver
    monkeypatch.undo()
    orch_resumed = PipelineOrchestrator(settings=isolated_settings)
    resumed_summary = orch_resumed.run_pipeline(
        source_file=hist_src,
        skip_warehouse=True,
        resume_run_id="run_recover_test",
    )
    assert resumed_summary.status == "SUCCEEDED"
    assert "gold" in resumed_summary.completed_stages


def test_pipeline_halts_before_gold_when_all_records_invalid(isolated_settings, tmp_path: Path):
    bad_csv = tmp_path / "all_invalid.csv"
    bad_csv.write_text(
        "order_id,order_item_id,customer_id,product_id,product_name,category,"
        "order_timestamp,updated_at,quantity,unit_price,discount,order_amount,"
        "shipping_city,shipping_state,shipping_pincode,order_status,delivery_delay_mins\n"
        "ORD-1,1,CUST-1,PROD-1,Item,Cat,2026-10-10T10:00:00Z,2026-10-10T10:00:00Z,-5,10,0,10,Mumbai,MH,400001,PLACED,0\n",
        encoding="utf-8",
    )
    orch = PipelineOrchestrator(settings=isolated_settings)
    with pytest.raises(DataQualityError):
        orch.run_pipeline(source_file=bad_csv, skip_warehouse=True)
    assert not (isolated_settings.gold_dir / "fact_orders").exists()


def test_resume_from_bronze_failure_restores_staged_ingestion(isolated_settings, monkeypatch):
    orch = PipelineOrchestrator(settings=isolated_settings)
    hist_src = PROJECT_ROOT / "sample_data" / "historical_orders.csv"

    def fail_bronze(*args, **kwargs):
        raise RuntimeError("Simulated Bronze disk error")

    monkeypatch.setattr(orch.bronze_writer, "write_all", fail_bronze)
    with pytest.raises((RuntimeError, RetryError), match="Simulated Bronze disk error"):
        orch.run_pipeline(
            source_file=hist_src,
            skip_warehouse=True,
            resume_run_id="run_bronze_recover",
        )

    monkeypatch.undo()
    orch_resumed = PipelineOrchestrator(settings=isolated_settings)
    resumed = orch_resumed.run_pipeline(
        source_file=hist_src,
        skip_warehouse=True,
        resume_run_id="run_bronze_recover",
    )
    assert resumed.status == "SUCCEEDED"
    assert resumed.records_transformed == 215

    # Re-running an already SUCCEEDED run_id without force=True is blocked
    with pytest.raises(DuplicateBatchError):
        orch_resumed.run_pipeline(
            source_file=hist_src,
            skip_warehouse=True,
            resume_run_id="run_bronze_recover",
        )


def test_wap_preserves_existing_silver_when_subsequent_batch_fails_dq(isolated_settings, tmp_path: Path):
    orch = PipelineOrchestrator(settings=isolated_settings)
    hist_src = PROJECT_ROOT / "sample_data" / "historical_orders.csv"
    s1 = orch.run_pipeline(source_file=hist_src, skip_warehouse=True)
    assert s1.status == "SUCCEEDED"

    bad_csv = tmp_path / "corrupted_inc.csv"
    bad_csv.write_text(
        "order_id,order_item_id,customer_id,product_id,product_name,category,"
        "order_timestamp,updated_at,quantity,unit_price,discount,order_amount,"
        "shipping_city,shipping_state,shipping_pincode,order_status,delivery_delay_mins\n"
        "ORD-BAD-1,1,CUST-1,PROD-1,Item,Cat,2026-10-10T10:00:00Z,2026-10-10T10:00:00Z,-1,10,0,10,Mumbai,MH,400001,PLACED,0\n",
        encoding="utf-8",
    )

    with pytest.raises(DataQualityError):
        orch.run_pipeline(source_file=bad_csv, skip_warehouse=True)

    # Published Silver still contains the 215 valid historical rows intact
    silver_df = pd.read_parquet(isolated_settings.silver_dir / "orders_clean" / "orders_clean.parquet")
    assert len(silver_df) == 215
