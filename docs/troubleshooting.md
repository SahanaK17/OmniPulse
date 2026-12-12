# OmniPulse Troubleshooting Guide

## 1. `pytest` vs `python -m pytest` uses wrong Python environment
If multiple Python versions are installed (e.g., Python 3.11 and Python 3.14), `pytest` may point to a different interpreter than `python`. Always run:
```bash
python -m pytest -v
```

## 2. `OMNIPULSE_ENGINE=spark` fails on Windows without Java
PySpark requires Java (JDK 11/17) at runtime.
- **Recommended**: Run the containerized PySpark + Delta Lake + PostgreSQL stack via `docker compose up --build`.
- **Local fallback**: Leave `OMNIPULSE_ENGINE=auto` (or set `OMNIPULSE_ENGINE=local`) to execute the local Parquet/JSONL engine.

## 3. `DuplicateBatchError: Source file was already processed`
OmniPulse tracks SHA-256 hashes of processed files in `data/checkpoints/processed_files.json` to prevent accidental double ingestion. Pass `--force` to intentionally reprocess a file:
```bash
python main.py run --source sample_data/historical_orders.csv --force
```

## 4. Recovering a Failed Pipeline Run
Check `logs/execution_summary_<run_id>.json` for `completed_stages`, fix the underlying issue (e.g., PostgreSQL unreachable), and resume from the checkpoint:
```bash
python main.py run --source sample_data/historical_orders.csv --resume-run-id <run_id>
```

## 5. Docker Compose daemon connection error
Ensure Docker Desktop is running before executing `docker compose up --build`.
