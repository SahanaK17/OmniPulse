# OmniPulse Architecture & Design Decisions

## 1. Medallion Architecture

OmniPulse separates data refinement into three progressive layers plus a Quarantine zone:

| Layer | Purpose | Storage Format | Write Mode |
| --- | --- | --- | --- |
| **Bronze** | Immutable raw payloads, ingestion metadata (`_ingested_at`, `source_system`, `batch_id`, `ingestion_date`) | Delta Lake (Spark) / Parquet + JSONL (Local fallback) | Append-only, partitioned by `ingestion_date` |
| **Silver** | Cleansed, typed, UTC-standardized, deduplicated orders & daily weather aggregations | Delta Lake (Spark) / Parquet (Local fallback) | Overwrite snapshot built from Bronze |
| **Quarantine** | Schema-invalid or rule-violating rows preserved with `_rejection_reason` and `_quarantined_at` | Delta / JSONL | Append-only |
| **Gold** | Star Schema analytical tables (`fact_orders` + 5 dimensions) | Delta Lake (Spark) / Parquet (Local fallback) | Overwrite post-DQ gate |

## 2. Key Architectural Decisions

### 2.1 Explicit Fact Grain: Order-Item (`order_id`, `order_item_id`)
E-commerce orders can contain multiple line items (products) per `order_id`. Modeling `fact_orders` at the **order-item grain** with composite primary key `(order_id, order_item_id)` avoids double-counting or dropping multi-item lines while keeping `COUNT(DISTINCT order_id)` exact for order-level metrics.

### 2.2 Deduplication via Window Function
Late-arriving status updates (e.g., `PLACED` -> `SHIPPED` -> `DELIVERED`) arrive across incremental batches. Silver applies:
```sql
ROW_NUMBER() OVER (
    PARTITION BY order_id, order_item_id
    ORDER BY updated_at DESC, _ingested_at DESC
)
```
Implemented natively via `pyspark.sql.Window` in `transformations/spark_transformations.py` and equivalently via sorted `drop_duplicates(keep="first")` in `transformations/local_transformations.py`.

### 2.3 Deterministic 60-Bit Surrogate Keys
Dimension surrogate keys (`customer_key`, `product_key`, `location_key`, `weather_key`) are derived deterministically from the natural business keys using the first 15 hex digits of SHA-256 (`BIGINT` safe). Both PySpark (`F.conv(F.substring(F.sha2(..., 256), 1, 15), 16, 10)`) and Python (`int(sha256(...).hexdigest()[:15], 16)`) generate bit-identical keys, guaranteeing idempotent incremental UPSERTs in PostgreSQL without lookup race conditions. `date_key` uses standard integer `YYYYMMDD`.

### 2.4 Dual Execution Engine (Spark + Local Fallback)
`resolve_execution_engine()` inspects whether PySpark and a JVM are available (`OMNIPULSE_ENGINE=auto`). Inside Docker (Python 3.11 + OpenJDK 17 + PySpark 3.5.3 + Delta Lake 3.2.1), the full Spark + Delta path executes. On hosts without Java, OmniPulse transparently falls back to Parquet/JSONL + Pandas/PyArrow using identical business rules.

### 2.5 Idempotency, Write-Audit-Publish (WAP) & Recovery
- **Write-Audit-Publish (Silver -> DQ -> Gold)**: `SilverProcessor` writes cleansed outputs into `silver/_staging/<run_id>/`. `DataQualityValidator` audits the staged dataset first; only when all blocking rules pass does `promote_staging()` move the tables into published `silver/`.
- **File Fingerprint Registry** (`checkpoints/processed_files.json`): SHA-256 hashes prevent accidental duplicate reprocessing unless `--force` is passed.
- **Stage Checkpointing** (`checkpoints/runs/<run_id>.json` + `<run_id>_ingestion.json`): Allows resuming failed runs via `--resume-run-id` from any stage (including `bronze`) without re-executing completed stages.
- **PostgreSQL UPSERT + Processing-Time Watermark**: All Gold loads execute inside a single transaction using `INSERT ... ON CONFLICT (...) DO UPDATE` (guarded by `WHERE EXCLUDED.updated_at >= warehouse.fact_orders.updated_at` so stale replays cannot overwrite newer rows), tracked via `max_ingested_at` in `warehouse.etl_batch_runs` so late-arriving historical events are never skipped.
