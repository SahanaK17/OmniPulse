-- OmniPulse Analytical Warehouse SQL Queries
-- Execute against PostgreSQL `warehouse` schema.

-- 1. Total revenue by month
SELECT
    d.year,
    d.month,
    COUNT(DISTINCT f.order_id) AS total_orders,
    SUM(f.quantity) AS total_units_sold,
    ROUND(SUM(f.revenue), 2) AS total_revenue
FROM warehouse.fact_orders f
JOIN warehouse.dim_date d ON f.date_key = d.date_key
WHERE f.order_status <> 'CANCELLED'
GROUP BY d.year, d.month
ORDER BY d.year, d.month;

-- 2. Top-performing products
SELECT
    p.product_id,
    p.product_name,
    p.category,
    SUM(f.quantity) AS units_sold,
    ROUND(SUM(f.revenue), 2) AS total_revenue,
    COUNT(DISTINCT f.order_id) AS order_count
FROM warehouse.fact_orders f
JOIN warehouse.dim_products p ON f.product_key = p.product_key
WHERE f.order_status <> 'CANCELLED'
GROUP BY p.product_id, p.product_name, p.category
ORDER BY total_revenue DESC
LIMIT 10;

-- 3. Revenue by city
SELECT
    l.city,
    l.state,
    COUNT(DISTINCT f.order_id) AS total_orders,
    ROUND(SUM(f.revenue), 2) AS total_revenue
FROM warehouse.fact_orders f
JOIN warehouse.dim_locations l ON f.location_key = l.location_key
WHERE f.order_status <> 'CANCELLED'
GROUP BY l.city, l.state
ORDER BY total_revenue DESC;

-- 4. Average delivery delay by location
SELECT
    l.city,
    l.state,
    COUNT(*) AS line_items,
    ROUND(AVG(f.delivery_delay_mins), 2) AS avg_delivery_delay_mins,
    MAX(f.delivery_delay_mins) AS max_delivery_delay_mins
FROM warehouse.fact_orders f
JOIN warehouse.dim_locations l ON f.location_key = l.location_key
WHERE f.order_status IN ('SHIPPED', 'DELIVERED')
GROUP BY l.city, l.state
ORDER BY avg_delivery_delay_mins DESC;

-- 5. Weather versus delivery-delay analysis
SELECT
    COALESCE(w.weather_condition, 'Unknown') AS weather_condition,
    COUNT(*) AS shipment_items,
    ROUND(AVG(w.average_temperature), 2) AS avg_temp_c,
    ROUND(AVG(w.precipitation), 2) AS avg_precip_mm,
    ROUND(AVG(f.delivery_delay_mins), 2) AS avg_delivery_delay_mins
FROM warehouse.fact_orders f
LEFT JOIN warehouse.dim_weather_daily w ON f.weather_key = w.weather_key
WHERE f.order_status IN ('SHIPPED', 'DELIVERED')
GROUP BY COALESCE(w.weather_condition, 'Unknown')
ORDER BY avg_delivery_delay_mins DESC;

-- 6. Monthly order trends (including cancellation rate & MoM order volume)
WITH monthly_stats AS (
    SELECT
        d.year,
        d.month,
        COUNT(DISTINCT f.order_id) AS distinct_orders,
        COUNT(DISTINCT CASE WHEN f.order_status = 'CANCELLED' THEN f.order_id END) AS cancelled_orders,
        ROUND(SUM(CASE WHEN f.order_status <> 'CANCELLED' THEN f.revenue ELSE 0 END), 2) AS net_revenue
    FROM warehouse.fact_orders f
    JOIN warehouse.dim_date d ON f.date_key = d.date_key
    GROUP BY d.year, d.month
)
SELECT
    year,
    month,
    distinct_orders,
    cancelled_orders,
    ROUND((cancelled_orders::NUMERIC / NULLIF(distinct_orders, 0)) * 100, 2) AS cancellation_rate_pct,
    net_revenue,
    LAG(distinct_orders) OVER (ORDER BY year, month) AS prev_month_orders
FROM monthly_stats
ORDER BY year, month;

-- 7. Customer purchasing patterns
SELECT
    c.customer_segment,
    COUNT(DISTINCT c.customer_key) AS unique_customers,
    COUNT(DISTINCT f.order_id) AS total_orders,
    ROUND(SUM(f.revenue), 2) AS segment_revenue,
    ROUND(SUM(f.revenue) / NULLIF(COUNT(DISTINCT f.order_id), 0), 2) AS avg_order_value
FROM warehouse.fact_orders f
JOIN warehouse.dim_customers c ON f.customer_key = c.customer_key
WHERE f.order_status <> 'CANCELLED'
GROUP BY c.customer_segment
ORDER BY segment_revenue DESC;
