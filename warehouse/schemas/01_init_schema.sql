-- OmniPulse Star Schema DDL (PostgreSQL 16+)
-- Executed automatically by Docker entrypoint or WarehouseLoader.ensure_schema()

CREATE SCHEMA IF NOT EXISTS warehouse;

CREATE TABLE IF NOT EXISTS warehouse.dim_customers (
    customer_key BIGINT PRIMARY KEY,
    customer_id VARCHAR(64) NOT NULL UNIQUE,
    customer_name VARCHAR(255) NOT NULL,
    customer_segment VARCHAR(64) NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS warehouse.dim_products (
    product_key BIGINT PRIMARY KEY,
    product_id VARCHAR(64) NOT NULL UNIQUE,
    product_name VARCHAR(255) NOT NULL,
    category VARCHAR(128) NOT NULL,
    unit_price NUMERIC(12, 2) NOT NULL CHECK (unit_price > 0),
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS warehouse.dim_locations (
    location_key BIGINT PRIMARY KEY,
    city VARCHAR(128) NOT NULL,
    state VARCHAR(128) NOT NULL,
    pincode VARCHAR(20) NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_dim_locations_natural UNIQUE (city, state, pincode)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    day INTEGER NOT NULL CHECK (day BETWEEN 1 AND 31),
    month INTEGER NOT NULL CHECK (month BETWEEN 1 AND 12),
    quarter INTEGER NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    year INTEGER NOT NULL,
    weekday VARCHAR(16) NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse.dim_weather_daily (
    weather_key BIGINT PRIMARY KEY,
    location_key BIGINT NOT NULL REFERENCES warehouse.dim_locations (location_key),
    weather_date DATE NOT NULL,
    average_temperature NUMERIC(6, 2) NOT NULL,
    precipitation NUMERIC(8, 2) NOT NULL DEFAULT 0.0,
    average_wind_speed NUMERIC(6, 2) NOT NULL,
    weather_condition VARCHAR(64) NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_dim_weather_loc_date UNIQUE (location_key, weather_date)
);

-- Grain: one row per order line item (order_id, order_item_id)
CREATE TABLE IF NOT EXISTS warehouse.fact_orders (
    order_id VARCHAR(64) NOT NULL,
    order_item_id INTEGER NOT NULL DEFAULT 1,
    customer_key BIGINT NOT NULL REFERENCES warehouse.dim_customers (customer_key),
    product_key BIGINT NOT NULL REFERENCES warehouse.dim_products (product_key),
    location_key BIGINT NOT NULL REFERENCES warehouse.dim_locations (location_key),
    date_key INTEGER NOT NULL REFERENCES warehouse.dim_date (date_key),
    weather_key BIGINT NULL REFERENCES warehouse.dim_weather_daily (weather_key),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    revenue NUMERIC(12, 2) NOT NULL CHECK (revenue >= 0),
    delivery_delay_mins INTEGER NOT NULL DEFAULT 0 CHECK (delivery_delay_mins >= 0),
    order_status VARCHAR(32) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE IF NOT EXISTS warehouse.etl_batch_runs (
    run_id VARCHAR(64) PRIMARY KEY,
    batch_id VARCHAR(128) NOT NULL,
    source_file TEXT,
    status VARCHAR(32) NOT NULL,
    records_loaded INTEGER NOT NULL DEFAULT 0,
    max_updated_at TIMESTAMPTZ NULL,
    max_ingested_at TIMESTAMPTZ NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ NULL
);
