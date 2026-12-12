-- OmniPulse Warehouse Indexes for Analytical Queries & Foreign Keys

CREATE INDEX IF NOT EXISTS idx_fact_orders_customer_key
    ON warehouse.fact_orders (customer_key);

CREATE INDEX IF NOT EXISTS idx_fact_orders_product_key
    ON warehouse.fact_orders (product_key);

CREATE INDEX IF NOT EXISTS idx_fact_orders_location_key
    ON warehouse.fact_orders (location_key);

CREATE INDEX IF NOT EXISTS idx_fact_orders_date_key
    ON warehouse.fact_orders (date_key);

CREATE INDEX IF NOT EXISTS idx_fact_orders_weather_key
    ON warehouse.fact_orders (weather_key);

CREATE INDEX IF NOT EXISTS idx_fact_orders_updated_at
    ON warehouse.fact_orders (updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_dim_date_year_month
    ON warehouse.dim_date (year, month);

CREATE INDEX IF NOT EXISTS idx_dim_locations_city
    ON warehouse.dim_locations (city);

CREATE INDEX IF NOT EXISTS idx_dim_weather_condition
    ON warehouse.dim_weather_daily (weather_condition);
