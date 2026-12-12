# OmniPulse — Automated E-Commerce & Weather Telemetry Pipeline

OmniPulse is a production-style, end-to-end **Data Engineering** platform that unifies historical and incremental e-commerce order streams with weather telemetry from the **OpenWeatherMap API**, processes them through a **Bronze / Silver / Gold Medallion Architecture**, validates records through an automated **Data Quality Gatekeeper**, and synchronizes a **Star Schema** data warehouse in **PostgreSQL** via idempotent `UPSERT` operations.

---

## Business Problem

E-commerce fulfillment teams struggle to quantify how regional weather conditions (heavy rain, storms, extreme heat, wind) affect last-mile delivery delays, order cancellations, and product-level revenue across cities. Order feeds arrive asynchronously in mixed CSV/JSON formats with duplicate records, late status updates, inconsistent city spellings (`"Bangalore"` vs `"BLR"` vs `"Bengaluru"`), and malformed records.

OmniPulse solves this by:
1. Ingesting historical and incremental order batches alongside city-level weather telemetry.
2. Quarantining invalid records with explicit rejection reasons rather than silently dropping data.
3. Deduplicating late-arriving order updates with `ROW_NUMBER()` window semantics.
4. Blocking corrupted datasets from reaching Gold analytics via automated Data Quality gates.
5. Modeling analytics-ready Star Schema tables at an explicit **order-item grain** (`order_id`, `order_item_id`) in PostgreSQL.

---

## Architecture Diagram

```text
+-------------------------------------------------------------------+
|                           DATA SOURCES                            |
|  - Historical E-Commerce (CSV / JSONL)                            |
|  - Incremental Order Batches (CSV / JSONL)                        |
|  - OpenWeatherMap REST API (live + deterministic offline mode)    |
+---------------------------------+---------------------------------+
                                  |
                                  v
+-------------------------------------------------------------------+
|                     PYTHON INGESTION SERVICES                     |
|  - Schema validation (Pydantic)     - Exponential backoff retries |
|  - Rate-limit (429) & cache (TTL)   - Structured JSON logging     |
+---------------------------------+---------------------------------+
                                  |
             +--------------------+--------------------+
             | (valid)                                 | (invalid)
             v                                         v
+-------------------------------+       +---------------------------+
|         BRONZE LAYER          |       |      QUARANTINE ZONE      |
|  - Append-only raw payloads   |       |  - Rejection reasons      |
|  - _ingested_at, batch_id     |       |  - _quarantined_at        |
|  - Partitioned: ingestion_date|       |  - Ingestion & Silver     |
|  - Delta Lake / Parquet+JSONL |       +---------------------------+
+---------------+---------------+                      ^
                |                                      |
                v                                      |
+------------------------------------------------------+------------+
|                      SILVER LAYER (PySpark / Local)               |
|  - Schema & type enforcement     - UTC timestamp standardization  |
|  - ROW_NUMBER() deduplication    - Canonical city/pincode mapping |
|  - Daily weather aggregation     - Invalid transaction filtering  |
+---------------------------------+---------------------------------+
                                  |
                                  v
+-------------------------------------------------------------------+
|                   DATA QUALITY GATEKEEPER                         |
|  - PK uniqueness, non-null IDs, numeric bounds, count stability   |
|  - Generates data/reports/dq_report_<run_id>.json                 |
|  - Halts Gold promotion on failure                                |
+---------------------------------+---------------------------------+
                                  |
                                  v
+-------------------------------------------------------------------+
|                      GOLD LAYER (Star Schema)                     |
|  - fact_orders (order-item grain)                                 |
|  - dim_customers | dim_products | dim_locations                   |
|  - dim_weather_daily | dim_date                                   |
+---------------------------------+---------------------------------+
                                  |
                                  v
+-------------------------------------------------------------------+
|                   POSTGRESQL DATA WAREHOUSE                       |
|  - Atomic transactions + INSERT ... ON CONFLICT DO UPDATE         |
|  - Watermark-based incremental sync & FK/analytical indexes       |
+-------------------------------------------------------------------+
```

---

## Technology Stack

- **Language & Runtime**: Python 3.11+ (Docker uses Python 3.11 + OpenJDK 17; host fallback compatible with Python 3.11–3.14)
- **Distributed Processing**: PySpark 3.5.3 & Delta Lake 3.2.1 (with documented Parquet/JSONL local fallback when JVM is absent)
- **Database & Warehouse**: PostgreSQL 16 (`psycopg2-binary`, SQL DDL, indexes, analytical queries)
- **Validation & Config**: Pydantic v2, `pydantic-settings`, PyYAML, `python-dotenv`
- **Containerization**: Docker & Docker Compose
- **Testing**: Pytest (`pytest`, `pytest-cov`)
- **Cloud Compatibility**: Databricks notebooks & Workflows JSON (`databricks/`)

---

## Medallion Architecture & Data Flow

1. **Ingestion (`ingestion/`)**:
   - `EcommerceIngestor` reads CSV, JSON arrays, or JSONL files, validates required columns and row schemas, detects intra-batch duplicates, and stamps `_ingested_at`, `source_system`, and `batch_id`.
   - `WeatherClient` maps delivery cities/pincodes via `LocationMapper` (`config/locations.json`), checks TTL cache (`weather_cache/`) to avoid redundant API calls, calls OpenWeatherMap with timeout + exponential backoff + 429 handling (or runs deterministic offline simulation when `OMNIPULSE_WEATHER_MODE=offline`).
2. **Bronze (`pipeline/bronze/`)**:
   - Appends raw order records and raw weather JSON payloads partitioned by `ingestion_date=YYYY-MM-DD`. Never overwrites historical partitions.
3. **Silver (`pipeline/silver/`, `transformations/`)**:
   - Casts types, standardizes timestamps to UTC, quarantines invalid records, deduplicates via `ROW_NUMBER() OVER (PARTITION BY order_id, order_item_id ORDER BY updated_at DESC)`, resolves city aliases, and aggregates daily weather metrics.
4. **Data Quality (`data_quality/`)**:
   - Validates PK uniqueness, non-null critical columns, numeric bounds, timestamp validity, count stability, and Gold referential integrity. Writes `data/reports/dq_report_<run_id>.json`.
5. **Gold (`pipeline/gold/`)**:
   - Builds `fact_orders` (grain: one row per `(order_id, order_item_id)`), `dim_customers`, `dim_products`, `dim_locations`, `dim_weather_daily`, and `dim_date`.
6. **PostgreSQL Warehouse (`warehouse/`)**:
   - Synchronizes all Star Schema tables inside an atomic transaction using `INSERT ... ON CONFLICT DO UPDATE` and tracks watermarks in `warehouse.etl_batch_runs`.

---

## Dataset Details & Scalable Generator

The repository ships with reproducible sample datasets in `sample_data/`:
- `sample_data/historical_orders.csv` (250 rows including multi-item orders, city aliases, duplicates, and 9 intentionally invalid rows)
- `sample_data/historical_orders.jsonl` (60 JSONL rows)
- `sample_data/incremental_orders_batch.csv` (55 rows including 5 late-arriving updates to historical orders)
- `sample_data/offline_weather_fixtures.json` (simulated OpenWeatherMap JSON payloads)

To generate a large dataset (e.g., **1,000,000 records**) in bounded memory:
```bash
python main.py generate-data --records 1000000 --format csv --output data/orders_1m.csv
```

---

## Project Structure

```text
omni/
├── config/                  # Settings, locations.json mapping, dq_rules.yaml
├── ingestion/
│   ├── common/              # Structured JSON logging, retry backoff, Pydantic schemas
│   ├── ecommerce/           # CSV/JSON ingestor & scalable synthetic generator
│   └── weather/             # OpenWeatherMap API client, cache, offline simulator, LocationMapper
├── pipeline/
│   ├── bronze/              # Append-only raw writer (Delta / Parquet+JSONL)
│   ├── silver/              # Silver processor & quarantine writer
│   ├── gold/                # Star schema builder
│   └── orchestrator/        # Workflow runner, checkpointing, scheduler, JSON execution summaries
├── transformations/         # Shared PySpark & Pandas transformation modules
├── data_quality/            # Validation suite, report writer, Gold promotion gate
├── warehouse/
│   ├── schemas/             # 01_init_schema.sql, 02_indexes.sql
│   ├── loaders/             # Idempotent PostgreSQL UPSERT loader
│   └── sql/                 # 7 analytical SQL queries
├── databricks/
│   ├── notebooks/           # 01_bronze_ingestion.py, 02_silver_cleansing.py, 03_gold_star_schema.py
│   └── jobs/                # omnipulse_workflow.json
├── scripts/                 # Data generator & SQL analytics runner
├── tests/                   # Pytest unit & integration test suite
├── sample_data/             # Reproducible historical, incremental & weather fixtures
├── docs/                    # Architecture, data dictionary, DQ rules, troubleshooting
├── logs/                    # Structured JSONL logs & execution summaries
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── requirements-spark.txt
├── pytest.ini
├── .env.example
├── .gitignore
└── main.py
```

---

## Installation & Environment Setup

### Option A: Docker Compose (Full PySpark + Delta Lake + PostgreSQL 16 Stack)

1. Copy environment template:
   ```bash
   cp .env.example .env
   ```
   *(Optional)* Add a real `OPENWEATHER_API_KEY` and set `OMNIPULSE_WEATHER_MODE=live` in `.env`, or leave `offline` for deterministic offline telemetry.
2. Start PostgreSQL and run the PySpark pipeline container:
   ```bash
   docker compose up --build
   ```
   *(After `omnipulse-pipeline` exits, `omnipulse-postgres` remains healthy for follow-up runs and SQL analytics.)*
3. Run incremental batch & analytics inside the container:
   ```bash
   docker compose run --rm pipeline python main.py run --source sample_data/incremental_orders_batch.csv --force
   docker compose run --rm pipeline python main.py analytics
   ```

### Option B: Local Python Setup (Parquet/JSONL Fallback Mode)

```bash
python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
# Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Run historical and incremental batches locally (skipping PostgreSQL if no local DB is running):
```bash
python main.py run --source sample_data/historical_orders.csv --skip-warehouse --force
python main.py run --source sample_data/incremental_orders_batch.csv --skip-warehouse --force
```

Run the recurring Python scheduler (1 iteration example):
```bash
python main.py schedule --source sample_data/historical_orders.jsonl --interval 60 --max-runs 1 --skip-warehouse --force
```

---

## Testing

Run the automated test suite:
```bash
python -m pytest -v
```

### Observed Local Test Results (Windows Host, Python 3.14.2, No Host JVM/PostgreSQL)
- **26 passed, 2 skipped** (`10.74s`):
  - `test_data_quality.py`: 4 passed (DQ reports, PK uniqueness gate, count drop anomaly detection, Gold referential integrity)
  - `test_ingestion_ecommerce.py`: 5 passed (CSV/JSON/JSONL ingestion, missing schema check, zero-value rejection, synthetic generator)
  - `test_ingestion_weather.py`: 6 passed (backoff retries, mocked 429/500 recovery, 401 fail-fast, TTL caching, alias/pincode resolution, API key redaction)
  - `test_transformations.py`: 3 passed (`ROW_NUMBER()` deduplication, timestamp-order quarantine, latest dim attributes, Star Schema & weather join)
  - `test_warehouse_loader.py`: 3 passed (mocked `psycopg2` `ON CONFLICT DO UPDATE` with stale-replay guard, processing-time `ingested_at` watermark for late arrivals, transaction rollback), 1 skipped (live PostgreSQL test gated on `OMNIPULSE_TEST_LIVE_POSTGRES=1`)
  - `test_orchestrator.py`: 5 passed (end-to-end historical+incremental, duplicate batch guard, Bronze & Gold checkpoint recovery, WAP Silver protection, DQ Gold gate)
  - `test_pyspark_pipeline.py`: 1 skipped (Java/PySpark absent on host; designed to run inside Docker)

---

## Sample Execution Output (Observed Local Run)

```json
{
  "run_id": "run_20261211T065732Z_457d71",
  "batch_id": "batch_run_20261211T065732Z_457d71",
  "source_file": "sample_data\\historical_orders.csv",
  "engine": "local",
  "status": "SUCCEEDED",
  "duration_seconds": 1.07,
  "completed_stages": ["ingestion", "bronze", "silver", "data_quality", "gold"],
  "records_ingested": 250,
  "records_transformed": 215,
  "records_rejected": 9,
  "duplicates_removed": 26,
  "weather_records": 169,
  "weather_api_failures": 0
}
```
Subsequent incremental run (`sample_data/incremental_orders_batch.csv`, 55 raw rows including 5 updates to existing orders) merged into Silver and updated Gold `fact_orders` from `215` to `258` rows.

---

## Analytical SQL Queries

All 7 queries live in [`warehouse/sql/analytical_queries.sql`](warehouse/sql/analytical_queries.sql), covering:
1. Total revenue by month
2. Top-performing products
3. Revenue by city
4. Average delivery delay by location
5. Weather vs. delivery-delay analysis
6. Monthly order trends & cancellation rate (`LAG()` window function)
7. Customer purchasing patterns by segment

---

## Documentation Index

- [Architecture & Design Decisions](docs/architecture.md)
- [Data Dictionary](docs/data_dictionary.md)
- [Data Quality Rules](docs/data_quality_rules.md)
- [Troubleshooting Guide](docs/troubleshooting.md)

---

## Known Limitations

- **Host Environment**: On hosts without Java/JVM, PySpark cannot start a local Spark driver; OmniPulse falls back automatically to the Parquet/JSONL engine (`OMNIPULSE_ENGINE=local`). Running `docker compose up --build` is required to execute the PySpark + Delta Lake + PostgreSQL stack locally.
- **Docker & Databricks Verification**: `Dockerfile`, `docker-compose.yml`, and `databricks/` notebooks/workflow definitions were authored against standard Spark 3.5 / Delta 3.2 / PostgreSQL 16 / Databricks specifications, and were **not** executed against a live Docker daemon (daemon was stopped on host) or a live Databricks workspace in this session.
- **SCD Type 1 Dimensions**: `dim_customers` and `dim_products` currently use Type 1 overwrites via `ON CONFLICT DO UPDATE` rather than Type 2 historical versioning.

## Future Improvements

- Add Slowly Changing Dimension (SCD Type 2) effective dating for `dim_customers` and `dim_products`.
- Add an Apache Airflow DAG wrapper calling `PipelineOrchestrator` stage methods.
- Add Prometheus/Grafana metrics export and Slack/email alerting on `DataQualityError`.
- Run automated CI workflow (GitHub Actions) executing the Docker Compose Spark + PostgreSQL integration tests on every push.
