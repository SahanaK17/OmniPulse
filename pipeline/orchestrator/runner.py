"""Automated OmniPulse pipeline orchestrator with recovery, retries, and scheduling."""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from config.settings import Settings, get_settings, resolve_execution_engine
from data_quality.validator import DataQualityError, DataQualityReport, DataQualityValidator
from ingestion.common.logging_utils import configure_logging, get_logger
from ingestion.common.retry import retry_with_backoff
from ingestion.ecommerce.ingestor import EcommerceIngestor, IngestionResult
from ingestion.weather.client import WeatherClient, WeatherFetchResult
from ingestion.weather.location_mapper import LocationMapper
from pipeline.bronze.writer import BronzeWriteSummary, BronzeWriter
from pipeline.gold.builder import GoldBuildSummary, GoldBuilder
from pipeline.silver.processor import SilverProcessingSummary, SilverProcessor
from warehouse.loaders.postgres_loader import PostgresWarehouseLoader, WarehouseLoadSummary

logger = get_logger("pipeline.orchestrator")


class DuplicateBatchError(RuntimeError):
    """Raised when an identical source file batch has already been processed."""


@dataclass
class PipelineExecutionSummary:
    """Structured execution report persisted as JSON at the end of each pipeline run."""

    run_id: str
    batch_id: str
    source_file: str
    engine: str
    status: str
    started_at: str
    completed_at: str
    duration_seconds: float
    completed_stages: list[str] = field(default_factory=list)
    records_ingested: int = 0
    records_transformed: int = 0
    records_rejected: int = 0
    duplicates_removed: int = 0
    weather_records: int = 0
    weather_api_failures: int = 0
    warehouse_status: str = "SKIPPED"
    warehouse_upserts: dict[str, int] = field(default_factory=dict)
    dq_report_path: str = ""
    error_message: str | None = None
    summary_path: str = ""


class PipelineOrchestrator:
    """Coordinates Ingestion -> Bronze -> Silver -> DQ -> Gold -> PostgreSQL -> Reporting."""

    STAGES = (
        "ingestion",
        "bronze",
        "silver",
        "data_quality",
        "gold",
        "warehouse",
    )

    def __init__(
        self,
        settings: Settings | None = None,
        engine: str | None = None,
        weather_client: WeatherClient | None = None,
        warehouse_loader: PostgresWarehouseLoader | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.settings.ensure_directories()
        self.engine = resolve_execution_engine(engine or self.settings.omnipulse_engine)
        self.mapper = LocationMapper()
        self.ingestor = EcommerceIngestor()
        self.weather_client = weather_client or WeatherClient(
            settings=self.settings, location_mapper=self.mapper
        )
        self.bronze_writer = BronzeWriter(settings=self.settings, engine=self.engine)
        self.silver_processor = SilverProcessor(settings=self.settings, engine=self.engine)
        self.dq_validator = DataQualityValidator(settings=self.settings)
        self.gold_builder = GoldBuilder(settings=self.settings, engine=self.engine)
        self.warehouse_loader = warehouse_loader or PostgresWarehouseLoader(settings=self.settings)

    def _processed_files_path(self) -> Path:
        return self.settings.checkpoints_dir / "processed_files.json"

    def _run_checkpoint_path(self, run_id: str) -> Path:
        cp_dir = self.settings.checkpoints_dir / "runs"
        cp_dir.mkdir(parents=True, exist_ok=True)
        return cp_dir / f"{run_id}.json"

    @staticmethod
    def _file_sha256(file_path: Path) -> str:
        hasher = hashlib.sha256()
        with open(file_path, "rb") as fh:
            for chunk in iter(lambda: fh.read(65536), b""):
                hasher.update(chunk)
        return hasher.hexdigest()

    def _is_already_processed(self, file_hash: str) -> bool:
        path = self._processed_files_path()
        if not path.exists():
            return False
        with open(path, "r", encoding="utf-8") as fh:
            registry = json.load(fh)
        return file_hash in registry

    def _mark_file_processed(self, file_hash: str, source_file: str, run_id: str) -> None:
        path = self._processed_files_path()
        registry: dict[str, Any] = {}
        if path.exists():
            with open(path, "r", encoding="utf-8") as fh:
                registry = json.load(fh)
        registry[file_hash] = {
            "source_file": source_file,
            "run_id": run_id,
            "processed_at": datetime.now(timezone.utc).isoformat(),
        }
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(registry, fh, indent=2)

    def _load_checkpoint(self, run_id: str) -> dict[str, Any]:
        cp_path = self._run_checkpoint_path(run_id)
        if not cp_path.exists():
            return {"run_id": run_id, "completed_stages": []}
        with open(cp_path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def _save_checkpoint(self, run_id: str, state: dict[str, Any]) -> None:
        with open(self._run_checkpoint_path(run_id), "w", encoding="utf-8") as fh:
            json.dump(state, fh, indent=2, default=str)

    def _ingestion_checkpoint_path(self, run_id: str) -> Path:
        cp_dir = self.settings.checkpoints_dir / "runs"
        cp_dir.mkdir(parents=True, exist_ok=True)
        return cp_dir / f"{run_id}_ingestion.json"

    def _save_ingestion_stage(
        self,
        run_id: str,
        ingestion_res: IngestionResult,
        weather_res: WeatherFetchResult,
    ) -> None:
        payload = {
            "ingestion": asdict(ingestion_res),
            "weather": asdict(weather_res),
        }
        with open(self._ingestion_checkpoint_path(run_id), "w", encoding="utf-8") as fh:
            json.dump(payload, fh, default=str)

    def _load_ingestion_stage(self, run_id: str) -> tuple[IngestionResult, WeatherFetchResult] | None:
        path = self._ingestion_checkpoint_path(run_id)
        if not path.exists():
            return None
        with open(path, "r", encoding="utf-8") as fh:
            payload = json.load(fh)
        return (
            IngestionResult(**payload["ingestion"]),
            WeatherFetchResult(**payload["weather"]),
        )

    def _extract_city_date_pairs(self, valid_records: list[dict[str, Any]]) -> list[tuple[str, str]]:
        pairs: set[tuple[str, str]] = set()
        for rec in valid_records:
            city = str(rec.get("shipping_city", "")).strip()
            ts = str(rec.get("order_timestamp", ""))[:10]
            if city and len(ts) == 10:
                loc = self.mapper.resolve(
                    city=city,
                    pincode=str(rec.get("shipping_pincode", "")),
                    state=str(rec.get("shipping_state", "")),
                )
                canonical = loc.canonical_city if loc else city
                pairs.add((canonical, ts))
        return sorted(pairs)

    def _run_stage(self, stage_name: str, fn: Callable[[], Any], max_retries: int) -> Any:
        logger.info("Starting stage '%s'", stage_name)
        return retry_with_backoff(
            fn,
            max_retries=max_retries,
            base_delay_seconds=0.5,
            non_retryable_exceptions=(DuplicateBatchError, FileNotFoundError, ValueError),
        )

    def run_pipeline(
        self,
        source_file: Path,
        batch_id: str | None = None,
        skip_warehouse: bool = False,
        force: bool = False,
        resume_run_id: str | None = None,
        weather_fixture_path: Path | None = None,
    ) -> PipelineExecutionSummary:
        """Execute the full OmniPulse pipeline with checkpointing and JSON reporting."""
        start_perf = time.perf_counter()
        started_at = datetime.now(timezone.utc).isoformat()
        run_id = resume_run_id or f"run_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"
        resolved_batch_id = batch_id or f"batch_{run_id}"
        src_path = Path(source_file)

        cp_state = self._load_checkpoint(run_id)
        completed_stages: list[str] = list(cp_state.get("completed_stages", []))
        max_retries = self.settings.omnipulse_max_stage_retries

        ingestion_res: IngestionResult | None = None
        weather_res: WeatherFetchResult | None = None
        bronze_res: BronzeWriteSummary | None = None
        silver_res: SilverProcessingSummary | None = None
        dq_res: DataQualityReport | None = None
        gold_res: GoldBuildSummary | None = None
        wh_res: WarehouseLoadSummary | None = None

        status = "FAILED"
        error_msg: str | None = None

        try:
            if not src_path.exists():
                raise FileNotFoundError(f"Source file not found: {src_path}")

            if cp_state.get("status") == "SUCCEEDED" and not force:
                raise DuplicateBatchError(
                    f"Run '{run_id}' already succeeded. Pass force=True to re-run."
                )

            file_hash = self._file_sha256(src_path)
            if not force and not resume_run_id and self._is_already_processed(file_hash):
                raise DuplicateBatchError(
                    f"Source file '{src_path}' (sha256={file_hash[:12]}) was already processed. "
                    "Pass force=True to reprocess."
                )

            # Stage 1: Ingestion
            if "ingestion" not in completed_stages:
                ingestion_res = self._run_stage(
                    "ingestion.ecommerce",
                    lambda: self.ingestor.ingest_file(src_path, batch_id=resolved_batch_id),
                    max_retries=max_retries,
                )
                if ingestion_res.total_raw_records > 0 and not ingestion_res.valid_records:
                    self.bronze_writer._write_quarantine(
                        ingestion_res.rejected_records, resolved_batch_id, stage="ingestion"
                    )
                    raise DataQualityError(
                        f"All {ingestion_res.total_raw_records} records in '{src_path.name}' "
                        "failed ingestion schema validation; quarantined and halted before Bronze/Silver/Gold."
                    )
                city_dates = self._extract_city_date_pairs(ingestion_res.valid_records)
                fixture = weather_fixture_path or (
                    Path(self.settings.omnipulse_sample_dir) / "offline_weather_fixtures.json"
                )
                weather_res = self._run_stage(
                    "ingestion.weather",
                    lambda: self.weather_client.fetch_for_cities_and_dates(
                        city_dates=city_dates,
                        batch_id=resolved_batch_id,
                        fixture_path=fixture if fixture.exists() else None,
                    ),
                    max_retries=max_retries,
                )
                self._save_ingestion_stage(run_id, ingestion_res, weather_res)
                completed_stages.append("ingestion")
                cp_state["completed_stages"] = completed_stages
                cp_state["ingestion_counts"] = {
                    "raw": ingestion_res.total_raw_records,
                    "valid": len(ingestion_res.valid_records),
                    "rejected": len(ingestion_res.rejected_records),
                    "weather": len(weather_res.normalized_records),
                    "weather_failures": len(weather_res.failures),
                }
                self._save_checkpoint(run_id, cp_state)
            elif "bronze" not in completed_stages:
                restored = self._load_ingestion_stage(run_id)
                if restored is not None:
                    ingestion_res, weather_res = restored

            # Stage 2: Bronze
            if "bronze" not in completed_stages:
                if ingestion_res is None or weather_res is None:
                    raise RuntimeError("Cannot run Bronze without ingestion state; use force=True.")
                bronze_res = self._run_stage(
                    "bronze",
                    lambda: self.bronze_writer.write_all(ingestion_res, weather_res),
                    max_retries=max_retries,
                )
                completed_stages.append("bronze")
                cp_state["completed_stages"] = completed_stages
                self._save_checkpoint(run_id, cp_state)

            # Stage 3: Silver (Write-Audit-Publish: stage first, promote only after DQ passes)
            if "silver" not in completed_stages:
                silver_res = self._run_stage(
                    "silver",
                    lambda: self.silver_processor.run(run_id=run_id, promote=False),
                    max_retries=max_retries,
                )
                completed_stages.append("silver")
                cp_state["completed_stages"] = completed_stages
                cp_state["silver_metrics"] = asdict(silver_res)
                self._save_checkpoint(run_id, cp_state)
            else:
                sm = cp_state.get("silver_metrics", {})
                silver_res = SilverProcessingSummary(**sm) if sm else None

            # Stage 4: Data Quality Gate + Silver Promotion
            if "data_quality" not in completed_stages:
                silver_orders_df = self.silver_processor.load_orders_dataframe(
                    run_id=run_id, staged=True
                )
                if silver_orders_df.empty:
                    silver_orders_df = self.silver_processor.load_orders_dataframe()
                total_rejected = (
                    silver_res.rejected_orders if silver_res else 0
                )
                total_input = (
                    silver_res.total_orders_input
                    if silver_res
                    else len(silver_orders_df)
                )
                dups = silver_res.duplicates_removed if silver_res else 0
                null_v = silver_res.null_violations if silver_res else 0
                dq_res = self.dq_validator.validate_silver_orders(
                    silver_orders_df=silver_orders_df,
                    run_id=run_id,
                    total_processed=total_input,
                    rejected_count=total_rejected,
                    duplicate_count=dups,
                    null_violations=null_v,
                    enforce_gate=True,
                )
                self.silver_processor.promote_staging(run_id)
                completed_stages.append("data_quality")
                cp_state["completed_stages"] = completed_stages
                cp_state["dq_report_path"] = dq_res.report_path
                self._save_checkpoint(run_id, cp_state)

            # Stage 5: Gold Star Schema
            if "gold" not in completed_stages:
                gold_res = self._run_stage(
                    "gold",
                    lambda: self.gold_builder.build(run_id=run_id, validate_ri=True),
                    max_retries=max_retries,
                )
                completed_stages.append("gold")
                cp_state["completed_stages"] = completed_stages
                self._save_checkpoint(run_id, cp_state)

            # Stage 6: PostgreSQL Warehouse Sync
            if not skip_warehouse and "warehouse" not in completed_stages:
                self.warehouse_loader.ensure_schema()
                wh_res = self._run_stage(
                    "warehouse",
                    lambda: self.warehouse_loader.load_gold_tables(
                        run_id=run_id,
                        batch_id=resolved_batch_id,
                        source_file=str(src_path),
                        incremental=True,
                    ),
                    max_retries=max_retries,
                )
                completed_stages.append("warehouse")
                cp_state["completed_stages"] = completed_stages
                self._save_checkpoint(run_id, cp_state)

            self._mark_file_processed(file_hash, str(src_path), run_id)
            status = "SUCCEEDED"
            cp_state["status"] = "SUCCEEDED"
            self._save_checkpoint(run_id, cp_state)

        except DuplicateBatchError:
            raise
        except Exception as exc:
            error_msg = str(exc)
            logger.exception("Pipeline run_id=%s failed: %s", run_id, exc)
            raise_exc = exc
        else:
            raise_exc = None

        completed_at = datetime.now(timezone.utc).isoformat()
        duration = round(time.perf_counter() - start_perf, 3)

        ing_counts = cp_state.get("ingestion_counts", {})
        silver_metrics = cp_state.get("silver_metrics", {})
        summary_file = Path(self.settings.omnipulse_log_dir) / f"execution_summary_{run_id}.json"
        summary_file.parent.mkdir(parents=True, exist_ok=True)

        summary = PipelineExecutionSummary(
            run_id=run_id,
            batch_id=resolved_batch_id,
            source_file=str(src_path),
            engine=self.engine,
            status=status,
            started_at=started_at,
            completed_at=completed_at,
            duration_seconds=duration,
            completed_stages=completed_stages,
            records_ingested=int(ing_counts.get("raw", 0)),
            records_transformed=int(silver_metrics.get("valid_orders", 0)),
            records_rejected=int(ing_counts.get("rejected", 0)) + int(silver_metrics.get("rejected_orders", 0)),
            duplicates_removed=int(silver_metrics.get("duplicates_removed", 0)),
            weather_records=int(ing_counts.get("weather", 0)),
            weather_api_failures=int(ing_counts.get("weather_failures", 0)),
            warehouse_status=wh_res.status if wh_res else ("SKIPPED" if skip_warehouse else "FAILED"),
            warehouse_upserts=wh_res.table_upserts if wh_res else {},
            dq_report_path=str(cp_state.get("dq_report_path", dq_res.report_path if dq_res else "")),
            error_message=error_msg,
            summary_path=str(summary_file),
        )

        with open(summary_file, "w", encoding="utf-8") as fh:
            json.dump(asdict(summary), fh, indent=2)

        logger.info(
            "Pipeline finished run_id=%s status=%s duration=%.3fs summary=%s",
            run_id,
            status,
            duration,
            summary_file,
        )

        if raise_exc is not None:
            raise raise_exc
        return summary

    def run_scheduler(
        self,
        source_files: list[Path],
        interval_seconds: int | None = None,
        max_runs: int | None = None,
        skip_warehouse: bool = False,
        force: bool = False,
    ) -> list[PipelineExecutionSummary]:
        """Lightweight Python scheduler loop for recurring local execution."""
        interval = interval_seconds or self.settings.omnipulse_schedule_interval_seconds
        summaries: list[PipelineExecutionSummary] = []
        iteration = 0

        while max_runs is None or iteration < max_runs:
            iteration += 1
            for src in source_files:
                try:
                    summary = self.run_pipeline(
                        source_file=src,
                        skip_warehouse=skip_warehouse,
                        force=force,
                    )
                    summaries.append(summary)
                except DuplicateBatchError as exc:
                    logger.info("Scheduler skipping already-processed source: %s", exc)
            if max_runs is not None and iteration >= max_runs:
                break
            time.sleep(interval)
        return summaries
