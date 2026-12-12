# OmniPulse — End-to-End E-Commerce & Weather Data Engineering Pipeline

**A Dockerized data engineering platform built with Python, Apache Spark, Delta Lake, PostgreSQL, and Medallion Architecture.**

OmniPulse is an end-to-end data engineering project that integrates e-commerce transactions with weather telemetry, processes data through Bronze, Silver, and Gold layers, enforces data quality, and loads analytical datasets into a PostgreSQL data warehouse.

The project demonstrates practical data engineering concepts including batch ingestion, PySpark transformations, Delta Lake storage, data quality validation, dimensional modeling, incremental processing, and transactional warehouse synchronization.

**Key technologies:** Python 3.11 · PySpark 3.5.3 · Delta Lake 3.2.1 · PostgreSQL 16 · Docker Compose

---

## Table of Contents

- [Project Overview](#project-overview)
- [Quickstart](#quickstart)
- [Business Problem](#business-problem)
- [Architecture](#architecture)
- [Medallion Data Architecture](#medallion-data-architecture)
- [Technology Stack](#technology-stack)
- [Key Features](#key-features)
- [Data Quality Framework](#data-quality-framework)
- [Gold Data Warehouse](#gold-data-warehouse)
- [Project Structure](#project-structure)
- [Execution Results](#execution-results)
- [Testing](#testing)
- [Analytical Capabilities](#analytical-capabilities)
- [Configuration](#configuration)
- [Verification Status](#verification-status)
- [Future Enhancements](#future-enhancements)
- [Author](#author)

---

## Project Overview

Modern e-commerce platforms generate transactional data alongside external contextual information such as weather conditions.

Combining these sources reliably requires handling different data formats, update frequencies, data quality issues, and processing requirements.

OmniPulse addresses this challenge through a modular ETL pipeline that integrates transactional and weather data into a unified analytical data platform.

### What the pipeline does

1. Ingests historical and incremental e-commerce order datasets.
2. Retrieves weather telemetry through an OpenWeatherMap API client or deterministic offline fixtures.
3. Persists raw data in a Bronze layer.
4. Cleans, standardizes, and deduplicates records in a Silver layer.
5. Validates data quality before downstream promotion.
6. Builds dimensional datasets and a fact table in a Gold layer.
7. Synchronizes analytical datasets into PostgreSQL.
8. Maintains batch execution metadata and incremental processing watermarks.

The project supports both local processing and Dockerized PySpark execution.

---

## Quickstart

### Prerequisites

- Docker Desktop
- Docker Compose
- Git

### 1. Clone the repository

```bash
git clone https://github.com/SahanaK17/OmniPulse.git
cd OmniPulse
```

### 2. Configure environment variables

Create a local `.env` file using `.env.example` as a template.

Configure PostgreSQL and weather settings according to your environment.

For offline weather execution, a live API key is not required.

### 3. Start PostgreSQL

```bash
docker compose up -d postgres
```

Check container status:

```bash
docker compose ps
```

### 4. Build the pipeline image

```bash
docker compose build pipeline
```

### 5. Execute the complete pipeline

```bash
docker compose run --rm pipeline
```

The Dockerized pipeline uses the Spark execution path and performs ingestion, Bronze persistence, Silver transformations, data quality validation, Gold generation, and PostgreSQL synchronization.

For local development and additional configuration options, see [Getting Started and Configuration](#configuration).

---

## Business Problem

E-commerce analytics often involves combining multiple data sources that differ in structure, quality, and update frequency.

Common challenges include:

- Duplicate transactions across ingestion batches.
- Missing or invalid business attributes.
- Inconsistent customer and location information.
- Late-arriving historical records.
- External API failures and rate limits.
- Maintaining reliable analytical datasets during incremental loads.
- Preventing invalid records from reaching reporting tables.

OmniPulse addresses these challenges through a structured ETL workflow with explicit ingestion, transformation, validation, quarantine, and warehouse-loading stages.

---

## Architecture

```mermaid
flowchart TD
    A["Historical & Incremental E-commerce Data"] --> C["Ingestion Layer"]
    B["Weather API / Offline Fixtures"] --> C

    C --> D["Bronze Layer<br/>Raw Data + Delta Lake"]
    D --> E["Silver Layer<br/>PySpark / Local Processing"]

    E --> F["Data Quality Gatekeeper"]

    F -->|Passed| G["Gold Layer<br/>Dimensional Star Schema"]
    F -->|Failed| H["Reject / Quarantine"]

    G --> I["PostgreSQL Data Warehouse"]

    I --> J["Analytical SQL Queries"]

    K["Execution Metadata & Watermarks"] --> C
    E --> K
    I --> K
```

### Pipeline execution flow

| Stage | Responsibility |
|---|---|
| Ingestion | Reads e-commerce datasets and retrieves weather telemetry |
| Bronze | Persists raw ingested records |
| Silver | Cleans, standardizes, and deduplicates records |
| Data Quality | Validates datasets and controls downstream promotion |
| Gold | Builds dimensional and fact datasets |
| Warehouse | Performs transactional PostgreSQL synchronization |
| Metadata | Tracks execution status, batch history, and processing watermarks |

---

## Medallion Data Architecture

OmniPulse follows the Medallion Architecture to separate raw, refined, and analytical datasets.

### 1. Bronze Layer — Raw Data

The Bronze layer stores ingested data with minimal transformation.

**Responsibilities:**

- Preserve raw e-commerce records.
- Support append-oriented batch ingestion.
- Store raw weather observations.
- Maintain ingestion metadata and batch manifests.
- Retain rejected records with associated rejection information.

**Storage formats:**

- Delta Lake for the Dockerized Spark execution path.
- Parquet and JSONL for the local execution path.

### 2. Silver Layer — Cleansed Data

The Silver layer transforms raw data into structured and validated datasets.

Processing includes:

- Schema standardization.
- Data type normalization.
- Timestamp handling.
- Customer and product attribute normalization.
- Location canonicalization.
- Invalid record handling.
- Composite-key deduplication.
- Weather data enrichment.

The order-item grain is maintained using the composite business key:

`(order_id, order_item_id)`

Both PySpark and local processing implementations are available.

### 3. Gold Layer — Analytical Data

The Gold layer contains business-oriented dimensional datasets designed for analytical queries.

It builds a Star Schema consisting of:

- Customer dimension.
- Product dimension.
- Location dimension.
- Date dimension.
- Daily weather dimension.
- Order-item fact table.

Spark execution writes Gold datasets using Delta Lake and also produces canonical Parquet snapshots for PostgreSQL loading.

The resulting datasets are synchronized into PostgreSQL.

---

## Technology Stack

| Category | Technologies |
|---|---|
| Programming Language | Python 3.11 |
| Distributed Processing | Apache Spark 3.5.3, PySpark |
| Lakehouse Storage | Delta Lake 3.2.1 |
| Local Data Processing | Pandas, PyArrow |
| Database | PostgreSQL 16 |
| Database Connectivity | Psycopg2 |
| Data Validation | Pydantic |
| API Integration | OpenWeatherMap API client |
| Containerization | Docker, Docker Compose |
| Testing | Pytest |
| Data Formats | CSV, JSONL, Parquet, Delta |
| Analytics | SQL |
| Version Control | Git, GitHub |

---

## Key Features

### 1. Historical and Incremental Ingestion

- Supports historical and incremental e-commerce CSV/JSONL datasets.
- Tracks ingestion batches and execution metadata.
- Supports repeated processing through batch-aware orchestration.
- Maintains processing watermarks for incremental warehouse synchronization.

### 2. Weather Telemetry Integration

- OpenWeatherMap API client integration.
- Configurable offline fixture mode.
- Response caching.
- Retry and backoff handling.
- API rate-limit handling.
- Deterministic offline execution without requiring a live API key.

### 3. PySpark and Delta Lake Processing

- PySpark-based distributed transformations.
- Delta Lake integration for Bronze and Gold persistence.
- Structured Silver transformations.
- Dimensional Gold data generation.
- Local execution fallback for environments without Spark.

### 4. Data Quality Gatekeeper

The pipeline validates datasets before allowing downstream promotion.

Checks include:

- Primary-key uniqueness.
- Required-field null validation.
- Numeric boundary validation.
- Timestamp consistency.
- Record-count stability.
- Referential integrity.

Failed validation prevents invalid data from progressing into the Gold layer.

### 5. PostgreSQL Warehouse Synchronization

- Transactional warehouse loading.
- `INSERT ... ON CONFLICT DO UPDATE` operations.
- Conflict handling.
- Incremental processing watermarks.
- Execution history tracking.
- Indexed analytical tables.

### 6. Pipeline Orchestration

- Modular execution stages.
- Configurable execution engine.
- Batch-level metadata.
- Stage-level logging.
- Retry configuration.
- Execution summaries.
- Historical and incremental processing support.

### 7. Synthetic Dataset Generation

The project includes sample datasets and a configurable synthetic data generator for generating larger e-commerce datasets for scalability-oriented experimentation.

---

## Data Quality Framework

Data quality is treated as a core pipeline requirement rather than an optional reporting step.

The Data Quality Gatekeeper validates Silver datasets before promoting them to Gold.

| Validation | Purpose |
|---|---|
| Primary-key uniqueness | Prevent duplicate business keys |
| Null validation | Identify missing mandatory values |
| Numeric bounds | Detect invalid quantities and numerical values |
| Timestamp validation | Check temporal consistency |
| Count stability | Detect unexpected record-count changes |
| Referential integrity | Validate relationships between datasets |

Invalid records are handled through rejection and quarantine mechanisms, while the quality gate controls downstream promotion.

---

## Gold Data Warehouse

OmniPulse uses a dimensional Star Schema for analytical querying.

### Dimension Tables

| Table | Description |
|---|---|
| `dim_customers` | Customer attributes and customer keys |
| `dim_products` | Product names, categories, and pricing |
| `dim_locations` | Canonical city, state, and postal information |
| `dim_date` | Calendar attributes and date keys |
| `dim_weather_daily` | Daily weather observations by location |

### Fact Table

**`fact_orders`**

The fact table maintains an order-item-level grain using the composite business key:

`(order_id, order_item_id)`

It includes:

- Customer key.
- Product key.
- Location key.
- Date key.
- Weather key.
- Quantity.
- Revenue.
- Delivery delay.
- Order status.
- Update timestamp.

This model supports analytical queries across customers, products, locations, dates, and weather conditions.

---

## Project Structure

```text
OmniPulse/
│
├── config/
│   └── settings.py
│
├── data/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   ├── quarantine/
│   └── reports/
│
├── databricks/
├── data_quality/
├── docs/
│
├── ingestion/
│   ├── ecommerce/
│   └── weather/
│
├── pipeline/
│   ├── orchestrator/
│   ├── bronze.py
│   ├── silver.py
│   └── gold.py
│
├── sample_data/
├── scripts/
├── tests/
├── transformations/
│
├── warehouse/
│   ├── loaders/
│   └── schemas/
│
├── logs/
│
├── .env.example
├── .gitignore
├── docker-compose.yml
├── Dockerfile
├── main.py
├── pytest.ini
├── requirements.txt
├── requirements-spark.txt
└── README.md
```

Generated data, runtime logs, environment secrets, and other local artifacts are excluded from version control through `.gitignore`.

---

## Execution Results

### Dockerized PySpark End-to-End Execution

**<span>Verified successful execution</span>**

The complete pipeline was executed inside Docker using:

- Python 3.11.
- Apache Spark 3.5.3.
- PySpark 3.5.3.
- Delta Lake 3.2.1.
- PostgreSQL 16.
- Docker Compose.

Execution command:

```cmd
docker compose run --rm pipeline
```

### Latest Verified Execution

| Metric | Result |
|---|---:|
| Execution engine | Spark |
| Pipeline status | SUCCEEDED |
| Execution duration | 135.468 seconds |
| E-commerce records ingested | 250 |
| Ingestion-valid records | 241 |
| Ingestion-rejected records | 9 |
| Silver records transformed | 215 |
| Silver duplicates removed | 508 |
| Weather records processed | 169 |
| Weather API failures | 0 |
| Gold fact rows generated | 215 |
| PostgreSQL fact rows submitted | 215 |

The 508 duplicates removed represent the accumulated Bronze input processed by the Silver stage, not duplicates from the current ingestion batch alone.

### Completed Execution Stages

1. E-commerce ingestion.
2. Weather telemetry ingestion.
3. Bronze Delta Lake persistence.
4. Silver PySpark transformations.
5. Data Quality validation.
6. Silver promotion.
7. Gold Star Schema generation.
8. PostgreSQL warehouse synchronization.

The execution completed successfully with no pipeline error.

### Latest Warehouse Load Summary

| Warehouse table | Rows submitted by latest run |
|---|---:|
| `dim_customers` | 75 |
| `dim_products` | 10 |
| `dim_locations` | 8 |
| `dim_date` | 45 |
| `dim_weather_daily` | 169 |
| `fact_orders` | 215 |

### Independent PostgreSQL Verification

The PostgreSQL warehouse was queried independently after execution.

| Warehouse table | Current database rows |
|---|---:|
| `dim_customers` | 81 |
| `dim_products` | 10 |
| `dim_locations` | 8 |
| `dim_date` | 56 |
| `dim_weather_daily` | 238 |
| `fact_orders` | 310 |

These are accumulated warehouse row counts, not the row counts generated by the latest individual Spark run. The warehouse retains records from previous successful executions.

**Fact-table verification:**

| Metric | Result |
|---|---:|
| Total fact rows | 310 |
| Unique order-item keys | 310 |
| Duplicate order-item keys | 0 |

**Latest ETL batch metadata:**

| Metric | Result |
|---|---|
| Batch status | SUCCEEDED |
| Records loaded | 215 |
| Warehouse synchronization | Successful |

The latest Spark execution generated 215 Gold fact rows, and the PostgreSQL loader submitted all 215 rows. The previously identified five-row Gold-to-warehouse loading discrepancy was corrected by maintaining fresh canonical Parquet snapshots for Spark-generated Gold tables.

---

## Testing

OmniPulse includes automated tests covering pipeline orchestration, data transformations, validation, and warehouse-related functionality.

### Run the complete local test suite

```cmd
python -m pytest tests -v
```

**Previously verified host-side test result:**

```text
26 passed, 2 skipped
```

The two skipped tests in that run were environment-dependent tests for PySpark execution and live PostgreSQL integration.

### Run the PySpark transformation test inside Docker

```cmd
docker compose run --rm --no-deps pipeline python -m pytest tests/test_pyspark_pipeline.py -q
```

**Verified result:**

```text
collected 1 item

tests/test_pyspark_pipeline.py . [100%]

1 passed in 45.52s
```

### Run orchestrator tests

```cmd
python -m pytest tests/test_orchestrator.py -q
```

**Latest verified result after the Gold builder change:**

```text
collected 5 items

tests/test_orchestrator.py ..... [100%]

5 passed in 7.21s
```

Dockerized PySpark execution and actual PostgreSQL connectivity and warehouse synchronization were also verified separately.

---

## Analytical Capabilities

The Gold Star Schema and PostgreSQL warehouse provide a foundation for analytical SQL queries such as:

- Revenue by product category.
- Customer segment performance.
- Regional sales analysis.
- Daily and monthly order trends.
- Delivery delay analysis.
- Weather and sales relationship exploration.
- Product performance across locations.
- Customer purchasing patterns.

### Example: Revenue by Product Category

```sql
SELECT
    p.category,
    SUM(f.revenue) AS total_revenue,
    COUNT(*) AS total_order_items
FROM warehouse.fact_orders f
JOIN warehouse.dim_products p
    ON f.product_key = p.product_key
GROUP BY p.category
ORDER BY total_revenue DESC;
```

### Example: Revenue by Location

```sql
SELECT
    l.city,
    l.state,
    SUM(f.revenue) AS total_revenue,
    COUNT(*) AS total_order_items
FROM warehouse.fact_orders f
JOIN warehouse.dim_locations l
    ON f.location_key = l.location_key
GROUP BY l.city, l.state
ORDER BY total_revenue DESC;
```

These queries demonstrate how the warehouse can support downstream business intelligence and reporting.

Weather-related analysis is supported by the dimensional model; meaningful real-world correlation conclusions require appropriately representative weather and transaction data.

---

## Configuration

OmniPulse uses environment-based configuration to keep execution settings separate from application code.

### Important Configuration Groups

| Configuration | Purpose |
|---|---|
| `OMNIPULSE_ENGINE` | Selects automatic, Spark, or local execution |
| `OMNIPULSE_DATA_DIR` | Defines the data storage directory |
| `OPENWEATHER_API_KEY` | Configures live weather API access |
| `OMNIPULSE_WEATHER_MODE` | Selects offline or live weather mode |
| `POSTGRES_HOST` | PostgreSQL hostname |
| `POSTGRES_PORT` | PostgreSQL port |
| `POSTGRES_DB` | Target database |
| `POSTGRES_SCHEMA` | Target warehouse schema |
| `OMNIPULSE_MAX_STAGE_RETRIES` | Configures stage retry behavior |
| `OMNIPULSE_COUNT_ANOMALY_THRESHOLD` | Configures count anomaly sensitivity |

### Local Development Setup

For local execution, Python 3.11 or a compatible environment is recommended.

Create and activate a virtual environment on Windows:

```cmd
python -m venv .venv
.venv\Scripts\activate
```

Install dependencies:

```cmd
pip install -r requirements.txt
```

For Spark-enabled Python environments:

```cmd
pip install -r requirements-spark.txt
```

Create a local `.env` file using `.env.example` as a template.

Example configuration for the verified local Docker setup:

```env
OMNIPULSE_ENV=local
OMNIPULSE_ENGINE=auto
OMNIPULSE_LOG_LEVEL=INFO

OPENWEATHER_API_KEY=
OMNIPULSE_WEATHER_MODE=offline

POSTGRES_HOST=localhost
POSTGRES_PORT=5433
POSTGRES_DB=omnipulse_dw
POSTGRES_USER=omnipulse
POSTGRES_PASSWORD=your_local_password
POSTGRES_SCHEMA=warehouse
```

The PostgreSQL port shown above is the host-side port used in the verified local Docker setup. Adjust it for your environment.

For offline weather execution, an OpenWeatherMap API key is not required.

**Security:** Never commit `.env` files, API keys, or database credentials to GitHub.

### Local Pipeline Execution

Initialize the PostgreSQL warehouse schema:

```cmd
python main.py init-db
```

Run the pipeline using the local engine:

```cmd
python main.py run --source sample_data/historical_orders.csv --engine local --force
```

### Useful Docker Commands

Build the pipeline image:

```cmd
docker compose build pipeline
```

Start PostgreSQL:

```cmd
docker compose up -d postgres
```

Check container status:

```cmd
docker compose ps
```

Execute the complete pipeline:

```cmd
docker compose run --rm pipeline
```

Stop containers:

```cmd
docker compose down
```

To remove the PostgreSQL container and its persistent database volume, use `docker compose down -v` only when you intentionally want to delete the stored database data.

---

## Verification Status

The following table distinguishes implemented functionality from execution that has actually been verified.

| Component | Status |
|---|---|
| E-commerce ingestion | Verified |
| Historical and incremental processing implementation | Implemented |
| Weather API client | Implemented |
| Offline weather fixtures | Verified |
| Local data processing | Verified |
| Bronze data persistence | Verified |
| Dockerized Delta Lake execution | Verified |
| Dockerized PySpark transformations | Verified |
| Silver processing | Verified |
| Data Quality Gatekeeper | Verified |
| Gold Star Schema generation | Verified |
| PostgreSQL Docker container | Verified |
| Python-to-PostgreSQL connectivity | Verified |
| PostgreSQL warehouse synchronization | Verified |
| End-to-end Dockerized PySpark pipeline | Verified |
| Gold-to-warehouse five-row discrepancy correction | Verified |
| Automated local test suite | Verified |
| Targeted Dockerized PySpark test | Verified |
| Live OpenWeatherMap API execution | Pending verification |
| Databricks workspace workflow execution | Pending verification |
| One-million-record performance benchmark | Pending verification |
| Same-batch rerun regression verification | Pending verification |

---

## Future Enhancements

Potential improvements include:

- Verify live OpenWeatherMap API execution.
- Execute and validate Databricks workflows in a workspace.
- Complete same-batch idempotency regression testing.
- Benchmark processing with larger synthetic datasets.
- Introduce automated scheduling and monitoring.
- Add data lineage and richer execution observability.
- Integrate downstream BI dashboards.
- Expand automated integration and regression testing.
- Evaluate cloud object storage integration.

---

## Author

**Sahana K.**

M.Tech — Artificial Intelligence and Data Science

Interested in Data Engineering, AI/ML Engineering, and Software Development.

**GitHub:** [SahanaK17](https://github.com/SahanaK17)

**Project Repository:** [OmniPulse](https://github.com/SahanaK17/OmniPulse)

---

*OmniPulse — Turning raw e-commerce and environmental data into structured, quality-validated analytical insights.*