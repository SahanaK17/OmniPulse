# OmniPulse — End-to-End E-Commerce & Weather Data Engineering Pipeline

**A Dockerized data engineering platform built with Python, Apache Spark, Delta Lake, PostgreSQL, and a Medallion Architecture.**

OmniPulse is an end-to-end data engineering project that ingests e-commerce transactions and weather telemetry, processes data through Bronze, Silver, and Gold layers, applies data quality validations, and loads analytical datasets into a PostgreSQL data warehouse.

The pipeline supports historical and incremental ingestion, duplicate handling, invalid-record quarantine, PySpark transformations, dimensional modelling, and warehouse upserts.

It demonstrates practical data engineering concepts through a modular, reproducible, containerized workflow, with locally executed Databricks-oriented notebook implementations.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Key Features](#key-features)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Data Engineering Workflow](#data-engineering-workflow)
- [Data Quality Framework](#data-quality-framework)
- [Gold Data Model](#gold-data-model)
- [PostgreSQL Warehouse](#postgresql-warehouse)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [Running the Pipeline](#running-the-pipeline)
- [Testing](#testing)
- [Latest Verified Execution](#latest-verified-execution)
- [Analytical Capabilities](#analytical-capabilities)
- [Databricks Implementation](#databricks-implementation)
- [Scalability and Future Enhancements](#scalability-and-future-enhancements)
- [Verification Status](#verification-status)

---

## Project Overview

E-commerce platforms generate large volumes of transactional data while external conditions such as weather can provide additional operational context.

OmniPulse brings these data sources into a unified processing workflow.

The project demonstrates how raw transactional and weather data can be ingested, validated, transformed, modelled, and made available for analytical querying.

### Core objectives

- Build a reproducible end-to-end data pipeline.
- Process historical and incremental e-commerce datasets.
- Ingest weather telemetry through an API client with offline fixture support.
- Implement a Medallion Architecture using Bronze, Silver, and Gold layers.
- Apply data validation, duplicate detection, and rejection handling.
- Use PySpark for data transformations.
- Design a dimensional data model for analytical workloads.
- Load Gold datasets into a PostgreSQL data warehouse.
- Support incremental warehouse loading and upsert operations.
- Execute the processing workflow using Docker.
- Implement and locally execute Databricks-oriented processing notebooks.

---

## Key Features

| Feature | Description |
|---|---|
| Multi-source ingestion | E-commerce transactions and weather telemetry |
| Historical ingestion | Processes initial transaction datasets |
| Incremental ingestion | Supports subsequent data batches |
| Medallion Architecture | Bronze, Silver, and Gold processing layers |
| PySpark processing | Spark-based transformations |
| Delta Lake | Transactional Bronze-layer storage |
| Data quality validation | Null, uniqueness, range, and integrity checks |
| Duplicate handling | Removes duplicate order-item records |
| Quarantine | Separates invalid ingestion records |
| Star Schema | Builds fact and dimension tables |
| PostgreSQL integration | Loads analytical datasets into a warehouse |
| Incremental upserts | Uses conflict-aware database loading |
| Weather client | Supports retries, caching, and offline fixtures |
| Dockerized execution | Reproducible container-based pipeline |
| Databricks notebooks | Locally executed Bronze, Silver, and Gold notebook implementations |
| Automated tests | Tests ingestion, transformations, validation, and orchestration |

---

## Architecture

OmniPulse follows a Medallion Architecture with a modular ingestion, transformation, validation, and warehouse-loading workflow.

### High-level architecture

```mermaid
flowchart TD
    A["E-commerce CSV / JSONL"] --> B["Ingestion Layer"]
    C["Weather API Client / Offline Fixtures"] --> B

    B --> D["Bronze Layer - Raw Data"]
    D --> E["Silver Layer - Cleansing and Transformation"]
    E --> F["Data Quality Gatekeeper"]

    F -->|Passed| G["Gold Layer - Star Schema"]
    F -->|Failed| H["Pipeline Blocked / Rejected Records"]

    G --> I["PostgreSQL Data Warehouse"]
    I --> J["Analytical SQL Queries"]

    K["Docker Compose"] -.-> B
    K -.-> E
    K -.-> I
```

### Processing layers

| Layer | Responsibility | Output |
|---|---|---|
| Bronze | Preserves ingested raw data | Delta Lake datasets |
| Silver | Cleans, standardizes, and deduplicates data | Validated datasets |
| Gold | Creates analytical fact and dimension tables | Star Schema datasets |
| Warehouse | Loads and maintains analytical tables | PostgreSQL |

---

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python 3.11+ |
| Data Processing | Apache Spark, PySpark 3.5.3 |
| Storage Format | Delta Lake 3.2.1, Parquet |
| Database | PostgreSQL 16 |
| Containerization | Docker, Docker Compose |
| Data Validation | Pydantic, custom validation framework |
| Testing | Pytest |
| Data Handling | Pandas, PyArrow |
| Database Connectivity | Psycopg2 |
| External Data | OpenWeatherMap API client |
| Analytics | SQL |
| Cloud-oriented implementation | Databricks notebooks and workflow configuration |

---

## Data Engineering Workflow

### 1. Data Ingestion

The ingestion layer supports two primary data sources.

**E-commerce transactions**

- Historical CSV and JSONL datasets.
- Incremental transaction batches.
- Schema validation and normalization.
- Duplicate detection.
- Invalid-record rejection with reasons.

**Weather telemetry**

- Weather API client implementation.
- Retry and backoff handling.
- HTTP 429 rate-limit handling.
- TTL-based response caching.
- Offline simulated weather fixtures for reproducible execution.

The bundled weather fixtures allow the pipeline to execute without depending on external API availability.

### 2. Bronze Layer — Raw Data

The Bronze layer stores ingested records with an append-oriented design.

Responsibilities include:

- Preserving raw ingestion data.
- Maintaining ingestion-date partitions.
- Supporting historical batch processing.
- Storing raw e-commerce and weather datasets.
- Using Delta Lake for transactional storage.

### 3. Silver Layer — Cleansing and Transformation

The Silver layer prepares data for analytical processing.

Key operations include:

- Schema standardization.
- Data type conversion.
- Timestamp normalization.
- Invalid-record handling.
- Duplicate order-item removal.
- Weather data preparation.
- Transaction-level consistency checks.

The project includes both local Python transformations and Spark-based transformations.

### 4. Data Quality Gatekeeper

Before Gold promotion, the pipeline validates the transformed datasets.

The quality checks include:

- Primary-key uniqueness.
- Required-field null checks.
- Numeric range validation.
- Timestamp validation.
- Record-count consistency.
- Referential integrity.
- Duplicate tracking.

Gold promotion is blocked when the configured quality gate fails.

### 5. Gold Layer — Dimensional Modelling

The Gold layer transforms validated data into a dimensional Star Schema.

It produces:

- Fact orders.
- Customer dimension.
- Product dimension.
- Location dimension.
- Date dimension.
- Daily weather dimension.

The Spark implementation writes Delta Lake outputs and maintains canonical Parquet snapshots for downstream PostgreSQL loading.

### 6. PostgreSQL Warehouse

The warehouse loader:

- Loads Gold datasets into PostgreSQL.
- Uses transactional database operations.
- Supports conflict-aware `INSERT ... ON CONFLICT DO UPDATE` operations.
- Tracks ETL batch metadata.
- Maintains incremental loading state.
- Uses indexes to support analytical queries.

---

## Data Quality Framework

Data quality is treated as a pipeline requirement rather than an optional reporting step.

The validation framework checks the consistency and reliability of transformed records before they reach the analytical layer.

| Validation | Purpose |
|---|---|
| Primary-key uniqueness | Prevent duplicate business keys |
| Null validation | Identify missing required values |
| Numeric bounds | Detect invalid numeric values |
| Timestamp validation | Check timestamp consistency |
| Count stability | Track records through processing |
| Referential integrity | Validate fact-to-dimension relationships |
| Duplicate detection | Identify repeated order-item records |

Invalid ingestion records are separated into quarantine with rejection reasons.

The pipeline also generates execution and data quality reports for traceability.

---

## Gold Data Model

OmniPulse uses a dimensional Star Schema.

### Fact table

**`fact_orders`**

Grain: one row per order item.

Composite business key:

`(order_id, order_item_id)`

The fact table contains transactional measures and references to relevant dimensions.

### Dimension tables

| Dimension | Description |
|---|---|
| `dim_customers` | Customer attributes and segments |
| `dim_products` | Product attributes and categories |
| `dim_locations` | Shipping location information |
| `dim_date` | Calendar attributes |
| `dim_weather_daily` | Daily weather observations |

The model supports analytical queries across customers, products, dates, locations, and weather observations.

---

## PostgreSQL Warehouse

The project uses PostgreSQL 16 as its analytical warehouse.

The application uses the `warehouse` schema.

### Warehouse tables

```text
warehouse.dim_customers
warehouse.dim_products
warehouse.dim_locations
warehouse.dim_date
warehouse.dim_weather_daily
warehouse.fact_orders
warehouse.etl_batch_runs
```

### Warehouse loading capabilities

- Transactional loading.
- Conflict-aware upserts.
- Incremental loading support.
- Watermark tracking.
- ETL batch execution metadata.
- Database indexes.
- Analytical SQL query support.

The loader reads the latest canonical Gold snapshots generated by the pipeline.

---

## Project Structure

```text
OmniPulse/
│
├── config/
│   └── Application configuration
│
├── data_quality/
│   ├── Validation rules
│   ├── Quality checks
│   └── Data quality reporting
│
├── databricks/
│   ├── notebooks/
│   │   ├── 01_bronze_ingestion.py
│   │   ├── 02_silver_cleansing.py
│   │   └── 03_gold_star_schema.py
│   └── jobs/
│       └── omnipulse_workflow.json
│
├── docs/
│   ├── architecture.md
│   ├── data_dictionary.md
│   ├── data_quality_rules.md
│   └── troubleshooting.md
│
├── ingestion/
│   ├── common/
│   ├── ecommerce/
│   └── weather/
│
├── pipeline/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── orchestrator/
│
├── sample_data/
│   ├── historical_orders.csv
│   ├── historical_orders.jsonl
│   ├── incremental_orders_batch.csv
│   └── offline_weather_fixtures.json
│
├── scripts/
│   ├── generate_data.py
│   └── run_analytics.py
│
├── tests/
│   ├── test_data_quality.py
│   ├── test_ingestion_ecommerce.py
│   ├── test_ingestion_weather.py
│   ├── test_orchestrator.py
│   ├── test_pyspark_pipeline.py
│   ├── test_transformations.py
│   └── test_warehouse_loader.py
│
├── transformations/
│   ├── local_transformations.py
│   └── spark_transformations.py
│
├── warehouse/
│   ├── loaders/
│   │   └── postgres_loader.py
│   ├── schemas/
│   │   ├── 01_init_schema.sql
│   │   └── 02_indexes.sql
│   └── sql/
│       └── analytical_queries.sql
│
├── .env.example
├── .gitignore
├── docker-compose.yml
├── Dockerfile
├── main.py
├── pytest.ini
├── README.md
├── requirements.txt
└── requirements-spark.txt
```

Generated data, runtime logs, environment secrets, and other local artifacts are excluded from version control through `.gitignore`.

---

## Getting Started

### Prerequisites

Install the following:

- Python 3.11 or later.
- Git.
- Docker Desktop.
- Docker Compose.

Docker Desktop must be running before executing the containerized pipeline.

### 1. Clone the repository

```cmd
git clone https://github.com/SahanaK17/OmniPulse.git
cd OmniPulse
```

### 2. Configure environment variables

Create a local environment file from the example:

```cmd
copy .env.example .env
```

Update the required local configuration in `.env`.

Do not commit `.env` or expose database passwords and API keys.

### 3. Install Python dependencies

```cmd
python -m venv .venv
```

Activate the environment:

```cmd
.venv\Scripts\activate
```

Install the application dependencies:

```cmd
pip install -r requirements.txt
```

For Spark-specific Python dependencies:

```cmd
pip install -r requirements-spark.txt
```

### 4. Start PostgreSQL

Make sure Docker Desktop is running.

Start the PostgreSQL service:

```cmd
docker compose up -d postgres
```

Check the service status:

```cmd
docker compose ps
```

The PostgreSQL service should become healthy before running the complete pipeline.

### 5. Initialize the warehouse

```cmd
python main.py init-db
```

This initializes or verifies the PostgreSQL warehouse schema.

---

## Running the Pipeline

### Run using the local processing engine

```cmd
python main.py run --source sample_data/historical_orders.csv --engine local --force
```

### Run using Dockerized PySpark

Build the pipeline image:

```cmd
docker compose build pipeline
```

Execute the complete pipeline:

```cmd
docker compose run --rm pipeline
```

The containerized pipeline executes the configured ingestion, Bronze, Silver, data quality, Gold, and PostgreSQL warehouse stages.

### Run an incremental batch

An incremental sample dataset is provided:

`sample_data/incremental_orders_batch.csv`

Use the pipeline's configured source and incremental execution options to process subsequent batches.

### Generate larger datasets

The repository includes a scalable data generator:

```cmd
python scripts/generate_data.py --help
```

Refer to the script's available arguments for dataset size and generation options.

---

## Testing

OmniPulse includes automated tests covering ingestion, transformation, data quality, orchestration, and warehouse functionality.

### Run the complete host-side test suite

```cmd
python -m pytest tests -v
```

**Latest verified host-side test result — December 12, 2026:**

```text
================ 26 passed, 2 skipped in 9.98s =================
```

The two skipped tests were environment-dependent:

- The PySpark pipeline test is intended to run inside Docker.
- The PostgreSQL idempotent-upsert test requires its configured PostgreSQL test environment.

### Run the PySpark pipeline test inside Docker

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

## Latest Verified Execution

### Dockerized PySpark End-to-End Execution

**Status: Successfully executed**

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

### Latest successful execution

| Metric | Result |
|---|---:|
| Run ID | `run_20261212T114855Z_b28818` |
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

**Weather source note:** This execution used the bundled offline simulated weather fixtures. No live OpenWeatherMap API requests were made (`api_calls=0`).

### Completed execution stages

1. E-commerce ingestion.
2. Weather telemetry ingestion.
3. Bronze Delta Lake persistence.
4. Silver PySpark transformations.
5. Data Quality validation.
6. Silver promotion.
7. Gold Star Schema generation.
8. PostgreSQL warehouse synchronization.

All configured stages completed successfully, with no pipeline error.

### Latest warehouse load summary

| Warehouse table | Rows submitted by latest run |
|---|---:|
| `dim_customers` | 75 |
| `dim_products` | 10 |
| `dim_locations` | 8 |
| `dim_date` | 45 |
| `dim_weather_daily` | 169 |
| `fact_orders` | 215 |

### Independent PostgreSQL verification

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

The latest Spark execution generated 215 Gold fact rows, and the PostgreSQL loader submitted all 215 rows.

The previously identified five-row Gold-to-warehouse loading discrepancy was corrected by maintaining fresh canonical Parquet snapshots for Spark-generated Gold tables. The subsequent execution confirmed matching Gold and loader-submission counts.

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

The repository includes analytical SQL queries under:

`warehouse/sql/analytical_queries.sql`

The weather dimension enables exploratory analysis of relationships between weather observations and order activity. The bundled simulated weather data is intended for pipeline demonstration and should not be used to draw real-world statistical conclusions.

---

## Databricks Implementation

OmniPulse includes a Databricks-oriented notebook implementation of its Medallion Architecture.

### Implemented notebooks

| Notebook | Responsibility | Verification |
|---|---|---|
| `01_bronze_ingestion.py` | Raw data ingestion and Bronze-layer processing | Executed and verified locally |
| `02_silver_cleansing.py` | Data cleansing, standardization, and Silver transformations | Executed and verified locally |
| `03_gold_star_schema.py` | Gold-layer dimensional modelling and Star Schema generation | Executed and verified locally |

The repository also includes a Databricks workflow configuration:

`databricks/jobs/omnipulse_workflow.json`

### Execution and verification

The three notebook implementations were executed locally, and their outputs were verified.

The core processing pipeline was also successfully executed inside Docker using PySpark 3.5.3 and Delta Lake 3.2.1.

**Verification distinction:** Local notebook execution and Dockerized Spark execution have been verified. Execution and orchestration within a live Databricks workspace have not yet been verified.

---

## Scalability and Future Enhancements

The project includes a scalable data generator and modular processing components intended to support further development.

Potential next steps include:

- Execute and benchmark the pipeline with one million or more records.
- Validate live OpenWeatherMap API ingestion.
- Execute the notebooks and workflow in a configured Databricks workspace.
- Add a dedicated PostgreSQL same-batch rerun idempotency regression test.
- Introduce CI automation using GitHub Actions.
- Add pipeline monitoring and richer execution metrics.
- Develop dashboards using the PostgreSQL analytical layer.

These are planned verification and enhancement activities, not completed execution claims.

---

## Verification Status

| Capability | Status |
|---|---|
| Local Python pipeline | Verified |
| Docker image build | Verified |
| Dockerized PySpark execution | Verified |
| Spark 3.5.3 execution | Verified |
| Delta Lake Bronze persistence | Verified |
| Silver data transformations | Verified |
| Data quality validation | Verified |
| Gold Star Schema generation | Verified |
| PostgreSQL connectivity | Verified |
| PostgreSQL warehouse synchronization | Verified |
| Gold-to-warehouse row submission consistency | Verified |
| Databricks Bronze notebook | Executed and verified locally |
| Databricks Silver notebook | Executed and verified locally |
| Databricks Gold notebook | Executed and verified locally |
| Databricks workflow configuration | Implemented |
| Host-side automated test suite | 26 passed, 2 skipped |
| Dockerized PySpark test | 1 passed |
| Orchestrator regression tests | 5 passed |
| Live OpenWeatherMap API execution | Pending |
| Live Databricks workspace execution | Pending |
| One-million-record benchmark | Pending |
| Dedicated same-batch rerun idempotency regression test | Pending |

---

## Repository

**GitHub:** https://github.com/SahanaK17/OmniPulse

OmniPulse demonstrates an end-to-end data engineering workflow using Python, PySpark, Delta Lake, Docker, PostgreSQL, and Databricks-oriented notebook implementations, with an emphasis on data quality, reproducibility, and analytical data modelling.
