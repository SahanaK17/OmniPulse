"""Automated Data Quality validation rules, reporting, and Gold promotion gatekeeper."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import yaml

from config.settings import PROJECT_ROOT, Settings, get_settings
from ingestion.common.logging_utils import get_logger

logger = get_logger("data_quality")


class DataQualityError(RuntimeError):
    """Raised when blocking Data Quality checks fail and halt Gold promotion."""


@dataclass
class CheckResult:
    """Individual data quality check outcome."""

    name: str
    passed: bool
    severity: str
    details: str
    metric_value: Any = None


@dataclass
class DataQualityReport:
    """Full Data Quality report generated per pipeline execution."""

    run_id: str
    executed_at: str
    total_records_processed: int
    valid_records: int
    rejected_records: int
    duplicate_records: int
    null_violations: int
    overall_passed: bool
    checks: list[CheckResult] = field(default_factory=list)
    report_path: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "executed_at": self.executed_at,
            "total_records_processed": self.total_records_processed,
            "valid_records": self.valid_records,
            "rejected_records": self.rejected_records,
            "duplicate_records": self.duplicate_records,
            "null_violations": self.null_violations,
            "overall_passed": self.overall_passed,
            "checks": [asdict(c) for c in self.checks],
            "report_path": self.report_path,
        }


class DataQualityValidator:
    """Executes Silver & Gold validation suites and persists JSON reports."""

    def __init__(
        self,
        settings: Settings | None = None,
        rules_path: Path | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.settings.ensure_directories()
        path = rules_path or (PROJECT_ROOT / "config" / "dq_rules.yaml")
        with open(path, "r", encoding="utf-8") as fh:
            self.rules = yaml.safe_load(fh)

    def _baseline_path(self) -> Path:
        return self.settings.checkpoints_dir / "dq_baseline.json"

    def _load_previous_count(self) -> int | None:
        bp = self._baseline_path()
        if not bp.exists():
            return None
        with open(bp, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        return int(data.get("valid_records", 0))

    def _save_baseline_count(self, count: int, run_id: str) -> None:
        with open(self._baseline_path(), "w", encoding="utf-8") as fh:
            json.dump(
                {
                    "run_id": run_id,
                    "valid_records": count,
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                },
                fh,
                indent=2,
            )

    def validate_silver_orders(
        self,
        silver_orders_df: pd.DataFrame,
        run_id: str,
        total_processed: int,
        rejected_count: int,
        duplicate_count: int,
        null_violations: int,
        enforce_gate: bool = True,
    ) -> DataQualityReport:
        """Run all Silver-stage quality checks prior to Gold promotion."""
        order_rules = self.rules["orders"]
        checks: list[CheckResult] = []

        # 1. Non-empty dataset check
        non_empty = len(silver_orders_df) > 0
        checks.append(
            CheckResult(
                name="non_empty_silver_dataset",
                passed=non_empty,
                severity="ERROR",
                details=f"Silver orders row count = {len(silver_orders_df)}",
                metric_value=len(silver_orders_df),
            )
        )

        # 2. Schema compatibility
        required_cols = set(order_rules["required_columns"])
        missing_cols = sorted(required_cols - set(silver_orders_df.columns))
        checks.append(
            CheckResult(
                name="schema_compatibility",
                passed=len(missing_cols) == 0,
                severity="ERROR",
                details="All required columns present" if not missing_cols else f"Missing: {missing_cols}",
                metric_value=len(missing_cols),
            )
        )

        if non_empty and not missing_cols:
            # 3. Non-null critical identifiers
            crit_cols = [c for c in order_rules["critical_non_null"] if c in silver_orders_df.columns]
            null_counts = {
                col: int(
                    silver_orders_df[col].isna().sum()
                    + (silver_orders_df[col].astype(str).str.strip() == "").sum()
                )
                for col in crit_cols
            }
            total_crit_nulls = sum(null_counts.values())
            checks.append(
                CheckResult(
                    name="non_null_critical_identifiers",
                    passed=total_crit_nulls == 0,
                    severity="ERROR",
                    details=f"Critical identifier nulls: {null_counts}",
                    metric_value=total_crit_nulls,
                )
            )

            # 4. Primary key uniqueness & duplicate detection
            pk_cols = order_rules["primary_key"]
            dup_pk_count = int(silver_orders_df.duplicated(subset=pk_cols).sum())
            checks.append(
                CheckResult(
                    name="primary_key_uniqueness",
                    passed=dup_pk_count == 0,
                    severity="ERROR",
                    details=f"Duplicate composite keys {pk_cols}: {dup_pk_count}",
                    metric_value=dup_pk_count,
                )
            )

            # 5. Valid quantities
            qty_min = order_rules["numeric_bounds"]["quantity_min"]
            bad_qty = int((silver_orders_df["quantity"] < qty_min).sum())
            checks.append(
                CheckResult(
                    name="valid_quantities",
                    passed=bad_qty == 0,
                    severity="ERROR",
                    details=f"Rows with quantity < {qty_min}: {bad_qty}",
                    metric_value=bad_qty,
                )
            )

            # 6. Valid order amounts & unit prices
            amt_min = order_rules["numeric_bounds"]["order_amount_min"]
            price_min = order_rules["numeric_bounds"]["unit_price_min"]
            bad_amt = int(
                ((silver_orders_df["order_amount"] < amt_min) | (silver_orders_df["unit_price"] < price_min)).sum()
            )
            checks.append(
                CheckResult(
                    name="valid_order_amounts",
                    passed=bad_amt == 0,
                    severity="ERROR",
                    details=f"Rows violating amount/unit_price bounds: {bad_amt}",
                    metric_value=bad_amt,
                )
            )

            # 7. Valid timestamps
            order_ts = pd.to_datetime(silver_orders_df["order_timestamp"], utc=True, errors="coerce")
            updated_ts = pd.to_datetime(silver_orders_df["updated_at"], utc=True, errors="coerce")
            bad_ts = int((order_ts.isna() | updated_ts.isna()).sum())
            checks.append(
                CheckResult(
                    name="valid_timestamps",
                    passed=bad_ts == 0,
                    severity="ERROR",
                    details=f"Null/unparseable timestamps: {bad_ts}",
                    metric_value=bad_ts,
                )
            )

            # 8. Unexpected record count drop check
            prev_count = self._load_previous_count()
            threshold = float(self.settings.omnipulse_count_anomaly_threshold)
            if prev_count and prev_count > 0:
                drop_ratio = (prev_count - len(silver_orders_df)) / prev_count
                count_ok = drop_ratio <= threshold
                detail = (
                    f"Current={len(silver_orders_df)}, Previous={prev_count}, "
                    f"DropRatio={drop_ratio:.3f} (max={threshold})"
                )
            else:
                count_ok = True
                detail = f"Baseline initialized at {len(silver_orders_df)} valid records."
            checks.append(
                CheckResult(
                    name="record_count_stability",
                    passed=count_ok,
                    severity="ERROR",
                    details=detail,
                    metric_value=len(silver_orders_df),
                )
            )

        overall_passed = all(c.passed for c in checks if c.severity == "ERROR")
        executed_at = datetime.now(timezone.utc).isoformat()
        report_file = self.settings.reports_dir / f"dq_report_{run_id}.json"

        report = DataQualityReport(
            run_id=run_id,
            executed_at=executed_at,
            total_records_processed=total_processed,
            valid_records=len(silver_orders_df),
            rejected_records=rejected_count,
            duplicate_records=duplicate_count,
            null_violations=null_violations,
            overall_passed=overall_passed,
            checks=checks,
            report_path=str(report_file),
        )
        with open(report_file, "w", encoding="utf-8") as fh:
            json.dump(report.to_dict(), fh, indent=2)

        if overall_passed:
            self._save_baseline_count(len(silver_orders_df), run_id)
            logger.info("Data Quality gate PASSED for run_id=%s (%d valid rows).", run_id, len(silver_orders_df))
        else:
            failed_names = [c.name for c in checks if not c.passed]
            logger.error("Data Quality gate FAILED for run_id=%s: %s", run_id, failed_names)
            if enforce_gate:
                raise DataQualityError(
                    f"Gold promotion blocked for run_id={run_id}; failed checks: {failed_names}"
                )
        return report

    def validate_gold_referential_integrity(
        self,
        gold_tables: dict[str, pd.DataFrame],
        run_id: str,
        enforce_gate: bool = True,
    ) -> list[CheckResult]:
        """Verify foreign-key integrity between fact_orders and all Gold dimensions."""
        fact = gold_tables["fact_orders"]
        checks: list[CheckResult] = []

        fk_specs = [
            ("customer_key", "dim_customers", "customer_key", False),
            ("product_key", "dim_products", "product_key", False),
            ("location_key", "dim_locations", "location_key", False),
            ("date_key", "dim_date", "date_key", False),
            ("weather_key", "dim_weather_daily", "weather_key", True),
        ]

        for fk_col, dim_name, dim_pk, nullable in fk_specs:
            dim_df = gold_tables[dim_name]
            dim_keys = set(dim_df[dim_pk].dropna().tolist()) if not dim_df.empty else set()
            series = fact[fk_col].dropna() if nullable else fact[fk_col]
            orphans = int((~series.isin(dim_keys)).sum()) if len(series) > 0 else 0
            checks.append(
                CheckResult(
                    name=f"referential_integrity_{fk_col}_to_{dim_name}",
                    passed=orphans == 0,
                    severity="ERROR",
                    details=f"Orphan {fk_col} count = {orphans}",
                    metric_value=orphans,
                )
            )

        # Fact table grain uniqueness: (order_id, order_item_id)
        fact_dups = int(fact.duplicated(subset=["order_id", "order_item_id"]).sum())
        checks.append(
            CheckResult(
                name="fact_orders_grain_uniqueness",
                passed=fact_dups == 0,
                severity="ERROR",
                details=f"Duplicate (order_id, order_item_id) in fact_orders: {fact_dups}",
                metric_value=fact_dups,
            )
        )

        # Append Gold RI checks to existing DQ report if present
        report_file = self.settings.reports_dir / f"dq_report_{run_id}.json"
        if report_file.exists():
            with open(report_file, "r", encoding="utf-8") as fh:
                payload = json.load(fh)
            payload["checks"].extend([asdict(c) for c in checks])
            payload["overall_passed"] = payload["overall_passed"] and all(c.passed for c in checks)
            with open(report_file, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, indent=2)

        failed = [c.name for c in checks if not c.passed]
        if failed and enforce_gate:
            raise DataQualityError(f"Gold referential integrity failed: {failed}")
        return checks
