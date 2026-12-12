# OmniPulse — End-to-End E-Commerce & Weather Data Engineering Pipeline

**A Dockerized data engineering platform built with Python, Apache Spark, Delta Lake, PostgreSQL, and a Medallion Architecture.**

OmniPulse is an end-to-end data engineering project that ingests e-commerce transactions and weather telemetry, processes raw data through Bronze, Silver, and Gold layers, validates data quality, and loads analytical datasets into a PostgreSQL data warehouse.

The pipeline supports historical and incremental ingestion, batch processing, duplicate handling, data quarantine, quality validation, dimensional modeling, and idempotent warehouse synchronization.

The project is designed to demonstrate practical data engineering concepts through a modular, testable, and reproducible implementation.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Business Problem](#business-problem)
- [Architecture](#architecture)
- [Medallion Data Architecture](#medallion-data-architecture)
- [Technology Stack](#technology-stack)
- [Key Features](#key-features)
- [Data Quality Framework](#data-quality-framework)
- [Gold Data Warehouse](#gold-data-warehouse)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [Running the Pipeline](#running-the-pipeline)
- [Dockerized PySpark Execution](#dockerized-pyspark-execution)
- [Testing](#testing)
- [Analytical Capabilities](#analytical-capabilities)
- [Configuration](#configuration)
- [Execution Results](#execution-results)
- [Current Verification Status](#current-verification-status)
- [Future Enhancements](#future-enhancements)
- [Author](#author)

---

## Project Overview

Modern e-commerce platforms generate large volumes of transactional data alongside external contextual information such as weather conditions.

Analyzing these sources independently can make it difficult to understand customer behavior, product performance, regional sales patterns, and the relationship between environmental conditions and order activity.

OmniPulse addresses this challenge by bringing transactional and weather data into a unified analytical pipeline.

The platform:

1. Ingests historical and incremental e-commerce order datasets.
2. Collects weather telemetry using an OpenWeatherMap API client or deterministic offline fixtures.
3. Stores raw ingested data in a Bronze layer.
4. Cleans, standardizes, validates, and deduplicates records in a Silver layer.
5. Applies data quality checks before downstream promotion.
6. Builds dimensional models and fact tables in a Gold layer.
7. Synchronizes analytical datasets into PostgreSQL.
8. Maintains batch execution metadata and incremental processing watermarks.

The pipeline supports both local execution and Dockerized PySpark execution.

## Business Problem

E-commerce analytics often requires combining multiple data sources that differ in structure, quality, and update frequency.

Common challenges include:

- Duplicate transactions across ingestion batches.
- Missing or invalid business attributes.
- Inconsistent customer and location information.
- Late-arriving historical records.
- External API failures and rate limits.
- Maintaining reliable analytical datasets during incremental loads.
- Preventing invalid records from reaching reporting tables.

OmniPulse addresses these challenges through a structured ETL workflow with explicit validation, quarantine, transformation, and warehouse-loading stages.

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
| Ingestion | Reads e-commerce data and retrieves weather telemetry |
| Bronze | Persists raw ingested records |
| Silver | Cleans, standardizes, validates, and deduplicates data |
| Data Quality | Evaluates validation rules and controls downstream promotion |
| Gold | Builds dimensions and fact tables |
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

**Processing includes:**
- Schema standardization.
- Data type normalization.
- Timestamp handling.
- Customer and product attribute normalization.
- Location canonicalization.
- Invalid record handling.
- Composite-key deduplication.
- Weather data enrichment.

The order-item grain is maintained using:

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
| Development | Git, GitHub |

---

## Key Features

### 1. Historical and Incremental Ingestion

- Supports historical and incremental e-commerce CSV/JSONL datasets.
- Tracks ingestion batches and execution metadata.
- Supports repeated processing through batch-aware orchestration.
- Maintains processing watermarks for incremental warehouse synchronization.

### 2. Weather Telemetry Integration

- Integrates with the OpenWeatherMap API client.
- Supports configurable offline fixture mode.
- Implements response caching.
- Includes retry and backoff handling.
- Handles API rate-limit responses.
- Supports deterministic offline execution without requiring a live API key.

### 3. PySpark and Delta Lake Processing

- Distributed transformation using PySpark.
- Delta Lake integration for Bronze data persistence.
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
- Idempotent UPSERT operations.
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
│
├── data_quality/
│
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
│
├── scripts/
│
├── tests/
│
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

## Getting Started

### Prerequisites

For local execution:

- Python 3.11 or compatible Python environment.
- Git.
- PostgreSQL, if warehouse synchronization is required.

For Dockerized PySpark execution:

- Docker Desktop.
- Docker Compose.
- Sufficient memory for Spark and PostgreSQL containers.

### 1. Clone the repository

```bash
git clone https://github.com/SahanaK17/OmniPulse.git
cd OmniPulse
```

### 2. Create a virtual environment

Windows:

```cmd
python -m venv .venv
.venv\Scripts\activate
```

Linux/macOS:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 3. Install dependencies

For local execution:

```bash
pip install -r requirements.txt
```

For Spark-enabled Python environments:

```bash
pip install -r requirements-spark.txt
```

### 4. Configure environment variables

Create a local `.env` file using `.env.example` as a template.

Configure the following values according to your environment:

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

The PostgreSQL port shown above is the host-side port used in the verified local Docker setup. Adjust it if your environment uses a different port.

For offline execution, an OpenWeatherMap API key is not required.

**Security:** Never commit `.env` files, API keys, or database credentials to GitHub.

---

## Running the Pipeline

### Option 1: Local Execution

Initialize the PostgreSQL warehouse schema:

```cmd
python main.py init-db
```

Run the pipeline using the local engine:

```cmd
python main.py run --source sample_data/historical_orders.csv --engine local --force
```

The local execution path supports processing through the available local data transformation implementation.

### Option 2: Dockerized Execution

Start Docker Desktop and ensure the Docker engine is running.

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

The configured Docker pipeline executes using the Spark engine.

The pipeline service uses the PostgreSQL service name for internal container-to-container database connectivity.

### Useful Commands

Display CLI options:

```cmd
python main.py --help
```

Display pipeline execution options:

```cmd
python main.py run --help
```

Stop the PostgreSQL container:

```cmd
docker compose down
```

To remove the PostgreSQL container and its persistent database volume, use `docker compose down -v` only when you intentionally want to delete the stored database data.

---

## Dockerized PySpark Execution

**End-to-end Dockerized PySpark execution has been successfully verified.**

The pipeline was executed using:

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

### Verified Execution Output

| Metric | Result |
|---|---:|
| Execution engine | Spark |
| Pipeline status | SUCCEEDED |
| Execution duration | 116.094 seconds |
| E-commerce records ingested | 250 |
| Silver records transformed | 215 |
| Ingestion-level rejected records | 9 |
| Weather records fetched | 169 |
| Gold fact rows generated | 215 |
| PostgreSQL fact rows submitted by loader | 210 |

### Completed Execution Stages

1. E-commerce ingestion.
2. Weather telemetry ingestion.
3. Bronze Delta Lake persistence.
4. Silver PySpark transformations.
5. Data Quality validation.
6. Silver promotion.
7. Gold Star Schema generation.
8. PostgreSQL warehouse synchronization.

The execution completed with:

```text
Pipeline finished
engine=spark
status=SUCCEEDED
duration=116.094s
```

### Warehouse Verification

The PostgreSQL database was independently queried after execution.

The following records were present:

| Warehouse table | Rows |
|---|---:|
| `dim_customers` | 81 |
| `dim_products` | 10 |
| `dim_locations` | 8 |
| `dim_date` | 56 |
| `dim_weather_daily` | 238 |
| `fact_orders` | 310 |

These are accumulated warehouse row counts, not the counts generated by the latest individual Spark run.

**Reconciliation note:** The latest Spark Gold execution generated 215 fact rows, while the incremental loader reported submitting 210 rows. The five-row difference remains under investigation. The warehouse counts also include records from previous successful runs.

The warehouse synchronization and overall pipeline execution completed successfully, but these counts should not be interpreted as a fully reconciled one-to-one comparison.

---

## Testing

OmniPulse includes automated tests covering pipeline orchestration, data transformations, validation, and warehouse-related functionality.

### Run the complete test suite locally

```cmd
python -m pytest tests -v
```

### Run the PySpark transformation test inside Docker

```cmd
docker compose run --rm --no-deps pipeline python -m pytest tests/test_pyspark_pipeline.py -q
```

**Verified PySpark test result:**

```text
collected 1 item

tests/test_pyspark_pipeline.py . [100%]

1 passed in 45.52s
```

### Previously verified local test suite

```text
26 passed, 2 skipped
```

The two skipped tests in that host-side test run were environment-dependent tests for PySpark execution and live PostgreSQL integration. The Dockerized PySpark test and actual PostgreSQL connectivity and synchronization were subsequently verified separately.

---

## Analytical Capabilities

The Gold Star Schema and PostgreSQL warehouse provide a foundation for analytical SQL queries such as:

- Revenue by product category.
- Customer segment performance.
- Regional sales analysis.
- Daily and monthly order trends.
- Delivery delay analysis.
- Weather and sales correlation exploration.
- Product performance across locations.
- Customer purchasing patterns.

Example analytical query — revenue by product category:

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

Example analytical query — revenue by location:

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

---

## Configuration

OmniPulse uses environment-based configuration to keep execution settings separate from application code.

Important configuration groups include:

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

The `.env.example` file provides the configuration template.

---

## Current Verification Status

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
| Automated local test suite | Verified |
| Targeted Dockerized PySpark test | Verified |
| Live OpenWeatherMap API execution | Pending verification |
| Databricks workspace workflow execution | Pending verification |
| One-million-record performance benchmark | Pending verification |
| Gold-to-warehouse five-row reconciliation | Under investigation |

---

## Future Enhancements

Potential improvements include:

- Verify live OpenWeatherMap API execution.
- Execute and validate Databricks workflows in a workspace.
- Complete reconciliation of incremental fact loading and warehouse counts.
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