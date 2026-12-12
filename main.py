"""OmniPulse CLI entry point for running pipelines, scheduling, data generation, and analytics."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from pathlib import Path

from config.settings import get_settings
from ingestion.common.logging_utils import configure_logging
from pipeline.orchestrator.runner import PipelineOrchestrator
from scripts.generate_data import create_sample_datasets
from ingestion.ecommerce.generator import SyntheticDataConfig, generate_ecommerce_dataset
from scripts.run_analytics import run_analytical_queries
from warehouse.loaders.postgres_loader import PostgresWarehouseLoader


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="omnipulse",
        description="OmniPulse — Automated E-Commerce & Weather Telemetry Data Pipeline",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # run
    run_p = sub.add_parser("run", help="Execute a single end-to-end pipeline run")
    run_p.add_argument("--source", type=Path, required=True, help="Input CSV or JSONL file")
    run_p.add_argument("--engine", choices=["auto", "spark", "local"], default=None)
    run_p.add_argument("--skip-warehouse", action="store_true", help="Skip PostgreSQL sync")
    run_p.add_argument("--force", action="store_true", help="Reprocess even if file hash exists")
    run_p.add_argument("--resume-run-id", type=str, default=None, help="Resume a failed run ID")

    # schedule
    sched_p = sub.add_parser("schedule", help="Run pipeline on a recurring interval")
    sched_p.add_argument("--source", type=Path, nargs="+", required=True, help="Source files")
    sched_p.add_argument("--interval", type=int, default=300, help="Seconds between iterations")
    sched_p.add_argument("--max-runs", type=int, default=1, help="Max iterations (default 1)")
    sched_p.add_argument("--skip-warehouse", action="store_true")
    sched_p.add_argument("--force", action="store_true")

    # generate-data
    gen_p = sub.add_parser("generate-data", help="Generate synthetic e-commerce data")
    gen_p.add_argument("--records", type=int, default=1000)
    gen_p.add_argument("--format", choices=["csv", "jsonl"], default="csv")
    gen_p.add_argument("--output", type=Path, required=False)
    gen_p.add_argument("--init-samples", action="store_true")

    # init-db
    sub.add_parser("init-db", help="Create PostgreSQL warehouse tables and indexes")

    # analytics
    sub.add_parser("analytics", help="Execute analytical SQL queries against PostgreSQL")

    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    settings = get_settings()
    configure_logging(log_dir=settings.omnipulse_log_dir, level=settings.omnipulse_log_level)

    if args.command == "run":
        orch = PipelineOrchestrator(settings=settings, engine=args.engine)
        summary = orch.run_pipeline(
            source_file=args.source,
            skip_warehouse=args.skip_warehouse,
            force=args.force,
            resume_run_id=args.resume_run_id,
        )
        print(json.dumps(asdict(summary), indent=2))

    elif args.command == "schedule":
        orch = PipelineOrchestrator(settings=settings)
        summaries = orch.run_scheduler(
            source_files=args.source,
            interval_seconds=args.interval,
            max_runs=args.max_runs,
            skip_warehouse=args.skip_warehouse,
            force=args.force,
        )
        print(json.dumps([asdict(s) for s in summaries], indent=2))

    elif args.command == "generate-data":
        if args.init_samples:
            create_sample_datasets()
        else:
            out = args.output or (settings.omnipulse_data_dir / f"orders_{args.records}.{args.format}")
            generate_ecommerce_dataset(
                out,
                file_format=args.format,
                config=SyntheticDataConfig(num_records=args.records),
            )

    elif args.command == "init-db":
        PostgresWarehouseLoader(settings=settings).ensure_schema()

    elif args.command == "analytics":
        for title, cols, rows in run_analytical_queries():
            print(f"\n=== {title} ===")
            print(" | ".join(cols))
            for row in rows[:10]:
                print(" | ".join(str(v) for v in row))


if __name__ == "__main__":
    main()
