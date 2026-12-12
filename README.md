# OmniPulse — Automated E-Commerce & Weather Telemetry Pipeline

An end-to-end Data Engineering project that integrates e-commerce transactions and weather telemetry, processes data through a Bronze–Silver–Gold Medallion Architecture, applies automated data quality checks, and loads analytics-ready Star Schema tables into PostgreSQL.

**Built with:** Python · PySpark · Pandas · PostgreSQL · Docker · SQL · Pytest

**Repository:** [SahanaK17/OmniPulse](https://github.com/SahanaK17/OmniPulse)

---

## 1. Project Overview

OmniPulse is designed to demonstrate an end-to-end data engineering workflow for analyzing the relationship between regional weather conditions and e-commerce delivery performance.

E-commerce order data arrives in historical and incremental batches, while weather information is collected for multiple delivery locations across India.

The pipeline handles:

- Historical and incremental CSV/JSONL ingestion.
- Weather telemetry ingestion using OpenWeatherMap integration and offline fixtures.
- Append-only Bronze data storage.
- Silver data cleansing, validation and deduplication.
- Automated data quality checks and quarantine handling.
- Gold Star Schema construction.
- PostgreSQL warehouse synchronization using idempotent UPSERT operations.
- Execution logging, checkpoints and pipeline summaries.

The project supports both a local Pandas-based execution engine and a PySpark-based processing implementation.

## 2. Business Problem

E-commerce fulfillment teams need to understand how weather conditions such as heavy rainfall, storms and extreme temperatures affect:

- Delivery delays.
- Order cancellations.
- Regional order performance.
- Product-level revenue.
- Customer purchasing patterns.

Order feeds may contain duplicate records, late-arriving updates, inconsistent city names and invalid values.

OmniPulse addresses these challenges through a structured and testable data pipeline.

## 3. Architecture

```text
             DATA SOURCES
                   |
       +-----------+-----------+
       |                       |
 E-Commerce Orders       Weather Telemetry
 CSV / JSONL             API / Offline Fixtures
       |                       |
       +-----------+-----------+
                   |
          PYTHON INGESTION
       Schema Validation / Retry
       Duplicate Detection / Mapping
                   |
          +--------+--------+
          |                 |
          v                 v
       BRONZE            QUARANTINE
     Raw Records       Invalid Records
          |
          v
       SILVER
  Cleansing / Deduplication
  Type Conversion / Enrichment
          |
          v
    DATA QUALITY GATE
  PK / Null / Numeric / Count
  Referential Integrity Checks
          |
          v
        GOLD
      Star Schema
          |
          v
      POSTGRESQL
     DATA WAREHOUSE
          |
          v
    ANALYTICAL SQL
```

### Medallion Architecture

**Bronze Layer**
- Preserves raw ingested order and weather payloads.
- Uses ingestion metadata and batch identifiers.
- Supports append-only historical storage.
- Supports Parquet and JSONL in local execution, with Delta Lake support in the Spark implementation.

**Silver Layer**
- Standardizes data types and timestamps.
- Handles invalid records.
- Resolves city aliases and location information.
- Removes duplicates using the composite key `(order_id, order_item_id)`.
- Retains the latest available order update.

**Gold Layer**

Builds an analytics-ready Star Schema containing:

| Table | Description |
|---|---|
| fact_orders | Order-item-level transactional facts |
| dim_customers | Customer information |
| dim_products | Product information |
| dim_locations | Delivery location information |
| dim_weather_daily | Daily weather aggregates |
| dim_date | Date dimension |

**Data Quality Gatekeeper**

Validates:
- Primary key uniqueness.
- Required field completeness.
- Numeric bounds.
- Timestamp validity.
- Record-count stability.
- Referential integrity.

Failed quality checks prevent invalid Silver data from being promoted into Gold.

**PostgreSQL Warehouse**

- Atomic database transactions.
- `INSERT ... ON CONFLICT DO UPDATE`.
- Watermark-based incremental synchronization.
- Warehouse schema and index initialization.
- SQL analytical queries.

## 4. Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python |
| Data Processing | Pandas, PySpark |
| Architecture | Medallion Architecture |
| Storage Formats | CSV, JSONL, Parquet, Delta Lake |
| Database | PostgreSQL 16 |
| Database Connectivity | psycopg2 |
| Containerization | Docker, Docker Compose |
| Validation | Pydantic, PyYAML |
| Testing | Pytest |
| Cloud Compatibility | Databricks notebooks and workflow definitions |
| External Data | OpenWeatherMap API |

## 5. Project Structure

```text
omni/
├── config/
│   ├── settings.py
│   ├── dq_rules.yaml
│   └── locations.json
├── data_quality/
│   └── validator.py
├── databricks/
│   ├── notebooks/
│   └── jobs/
├── docs/
│   ├── architecture.md
│   ├── data_dictionary.md
│   ├── data_quality_rules.md
│   └── troubleshooting.md
├── ingestion/
│   ├── common/
│   ├── ecommerce/
│   └── weather/
├── pipeline/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── orchestrator/
├── transformations/
│   ├── local_transformations.py
│   └── spark_transformations.py
├── warehouse/
│   ├── loaders/
│   ├── schemas/
│   └── sql/
├── scripts/
├── tests/
├── sample_data/
├── logs/
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── requirements-spark.txt
├── main.py
└── README.md
```

## 6. Sample Datasets

The repository includes reproducible synthetic datasets:

| File | Description |
|---|---|
| `historical_orders.csv` | Historical e-commerce orders |
| `historical_orders.jsonl` | Historical orders in JSONL format |
| `incremental_orders_batch.csv` | Incremental order batch with late updates |
| `offline_weather_fixtures.json` | Simulated weather observations for multiple Indian cities |

The datasets include duplicate records and intentional data quality issues to demonstrate validation, rejection handling and deduplication.

A scalable synthetic data generator is also available.

Generate one million records:

```bash
python main.py generate-data --records 1000000 --format csv --output data/orders_1m.csv
```

## 7. Setup and Execution

### Prerequisites

- Python 3.11+
- Git
- Docker Desktop
- Docker Compose

### Step 1: Clone the Repository

```bash
git clone https://github.com/SahanaK17/OmniPulse.git
cd OmniPulse
```

### Step 2: Configure Environment Variables

Create a local environment file:

**Windows CMD:**

```cmd
copy .env.example .env
```

Configure the PostgreSQL settings and weather mode in `.env`.

For the local offline setup:

```env
OMNIPULSE_ENGINE=auto
OMNIPULSE_WEATHER_MODE=offline

POSTGRES_HOST=localhost
POSTGRES_PORT=5433
POSTGRES_DB=omnipulse_dw
POSTGRES_USER=omnipulse
POSTGRES_PASSWORD=your_local_password
POSTGRES_SCHEMA=warehouse
```

Use your own local PostgreSQL password. Never commit `.env` or expose API keys.

### Step 3: Install Python Dependencies

```bash
python -m venv .venv
```

Activate the environment on Windows CMD:

```cmd
.venv\Scripts\activate
```

Install dependencies:

```bash
pip install -r requirements.txt
```

### Step 4: Start PostgreSQL Using Docker

Start the PostgreSQL service:

```bash
docker compose up -d postgres
```

Verify the container:

```bash
docker compose ps
```

The PostgreSQL container uses port 5432 internally and maps it to the configured host port.

For the verified local setup, the host port is 5433.

### Step 5: Initialize the Warehouse

```bash
python main.py init-db
```

This initializes the PostgreSQL warehouse schema and indexes.

### Step 6: Run the Historical Pipeline

```bash
python main.py run --source sample_data/historical_orders.csv --engine local --force
```

The local engine processes the data using the Pandas-based transformation implementation.

The pipeline executes:

1. E-commerce ingestion.
2. Weather ingestion.
3. Bronze storage.
4. Silver transformation.
5. Data quality validation.
6. Gold Star Schema construction.
7. PostgreSQL warehouse synchronization.

### Step 7: Run Analytical Queries

```bash
python main.py analytics
```

### Optional: Connect to PostgreSQL

```bash
docker exec -it omnipulse-postgres psql -U omnipulse -d omnipulse_dw
```

List warehouse tables:

```sql
\dt warehouse.*
```

Inspect fact table records:

```sql
SELECT COUNT(*) FROM warehouse.fact_orders;
```

Exit:

```sql
\q
```

## 8. Verified Execution Results

The following results were observed during local execution on December 12, 2026.

### Environment Verification

| Component | Observed result |
|---|---|
| Docker Engine | Docker 29.1.3 |
| Docker Compose | 5.0.0 |
| PostgreSQL | 16 Alpine container |
| Container status | Healthy |
| Host PostgreSQL port | 5433 |
| Python database connection | Successful |
| Warehouse schema | Initialized |
| Warehouse tables | 7 |

Python successfully connected to the Dockerized PostgreSQL database using `psycopg2`.

The database contained six Gold tables and one ETL batch tracking table.

### End-to-End Pipeline Execution

**Execution:** Historical orders CSV  
**Engine:** Local  
**Weather mode:** Offline simulated fixtures

| Metric | Observed result |
|---|---:|
| Raw historical input records | 250 |
| Ingestion-valid records | 241 |
| Ingestion-rejected records | 9 |
| Offline weather records fetched | 169 |
| Silver input records across Bronze history | 593 |
| Silver valid records after deduplication | 310 |
| Duplicate records removed | 283 |
| Data quality gate | Passed |
| Pipeline stages completed | 6 |
| Pipeline duration | 2.006 seconds |
| PostgreSQL synchronization | Successful |

All six pipeline stages completed successfully.

### PostgreSQL Warehouse Verification

The following counts were independently queried from the running PostgreSQL container after pipeline execution.

| Warehouse table | Rows |
|---|---:|
| dim_customers | 81 |
| dim_products | 10 |
| dim_locations | 8 |
| dim_date | 56 |
| dim_weather_daily | 238 |
| fact_orders | 310 |
| **Total across six Gold tables** | **703** |

The database row counts matched the pipeline's reported warehouse synchronization results.

### Automated Test Results

Full test suite:

```text
28 tests collected

26 passed
2 skipped
0 failed
```

The skipped tests are:

- PySpark transformation integration test, designed to run inside Docker.
- Live PostgreSQL test, which is gated by the test configuration.

The PostgreSQL connection and actual warehouse synchronization were separately verified through the running Docker container.

## 9. Testing

Run the test suite:

```bash
python -m pytest -v
```

Run a focused orchestration test:

```bash
python -m pytest tests/test_orchestrator.py::test_end_to_end_historical_and_incremental_pipeline -v
```

The test suite covers:

- E-commerce ingestion.
- Weather ingestion and retry handling.
- Data quality validation.
- Local transformations.
- Pipeline orchestration and checkpoints.
- Warehouse loader behavior.
- Duplicate handling and idempotent database operations.

## 10. Current Verification Status

| Capability | Status |
|---|---|
| Python ingestion | Verified |
| Local Pandas pipeline | Verified |
| Bronze and Silver processing | Verified |
| Data quality gate | Verified |
| Gold Star Schema | Verified |
| Docker PostgreSQL container | Verified |
| Python–PostgreSQL connectivity | Verified |
| PostgreSQL warehouse synchronization | Verified |
| Automated test suite | 26 passed, 2 skipped |
| Full Dockerized PySpark pipeline | Pending execution verification |
| Live OpenWeatherMap API | Pending live API verification |
| Databricks workflow execution | Pending workspace verification |

The project includes PySpark and Delta Lake implementations, Docker pipeline configuration and Databricks notebook/workflow definitions. Their full execution in a Spark-enabled Docker environment and a live Databricks workspace remains to be validated.

## 11. Analytical SQL

The project includes seven analytical queries in `warehouse/sql/analytical_queries.sql`:

1. Total revenue by month.
2. Top-performing products.
3. Revenue by city.
4. Average delivery delay by location.
5. Weather versus delivery-delay analysis.
6. Monthly order trends and cancellation rate using `LAG()`.
7. Customer purchasing patterns by segment.

## 12. Future Improvements

- Execute and validate the complete Dockerized PySpark and Delta Lake pipeline.
- Validate the pipeline using live OpenWeatherMap API data.
- Deploy and execute the workflow in Databricks.
- Implement Slowly Changing Dimensions (SCD Type 2).
- Introduce Apache Airflow orchestration.
- Add monitoring and alerting using Prometheus and Grafana.
- Add GitHub Actions CI/CD for automated testing and integration validation.

---

## Author

**Sahana K.**

GitHub: [SahanaK17](https://github.com/SahanaK17)

Project: [OmniPulse](https://github.com/SahanaK17/OmniPulse)

*An end-to-end Data Engineering project focused on reliable ingestion, scalable transformations, data quality and analytical warehouse design.*
