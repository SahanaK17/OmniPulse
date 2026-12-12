# OmniPulse Data Dictionary

## Silver Table: `orders_clean`

| Column | Type | Description |
| --- | --- | --- |
| `order_id` | string | Business order identifier (part 1 of composite key) |
| `order_item_id` | integer | Line item sequence within an order (part 2 of composite key) |
| `customer_id` | string | Unique customer business ID |
| `customer_name` | string | Customer display name |
| `customer_segment` | string | Segment (`Consumer`, `Corporate`, `Home Office`, `VIP`) |
| `product_id` | string | Unique SKU/product identifier |
| `product_name` | string | Product title |
| `category` | string | Product category |
| `order_timestamp` | timestamp (UTC) | Order creation timestamp standardized to UTC |
| `updated_at` | timestamp (UTC) | Last modification timestamp used for window deduplication |
| `quantity` | integer | Units ordered (`>= 1`) |
| `unit_price` | double | Per-unit catalog price (`> 0`) |
| `discount` | double | Line discount applied (`>= 0`) |
| `order_amount` | double | Net line-item revenue (`>= 0`) |
| `canonical_city` | string | Normalized delivery city mapped via `config/locations.json` |
| `canonical_state` | string | Normalized state |
| `canonical_pincode` | string | Normalized postal pincode |
| `order_status` | string | `PLACED`, `SHIPPED`, `DELIVERED`, `CANCELLED`, or `RETURNED` |
| `delivery_delay_mins` | integer | Delivery delay in minutes (`>= 0`) |

## Gold Star Schema (`warehouse` schema)

### `warehouse.fact_orders` (Grain: 1 row per `order_id`, `order_item_id`)
- `order_id` (PK, `VARCHAR(64)`)
- `order_item_id` (PK, `INTEGER`)
- `customer_key` (FK -> `dim_customers.customer_key`, `BIGINT`)
- `product_key` (FK -> `dim_products.product_key`, `BIGINT`)
- `location_key` (FK -> `dim_locations.location_key`, `BIGINT`)
- `date_key` (FK -> `dim_date.date_key`, `INTEGER`, `YYYYMMDD`)
- `weather_key` (Nullable FK -> `dim_weather_daily.weather_key`, `BIGINT`)
- `quantity` (`INTEGER`)
- `revenue` (`NUMERIC(12,2)`)
- `delivery_delay_mins` (`INTEGER`)
- `order_status` (`VARCHAR(32)`)
- `updated_at` (`TIMESTAMPTZ`)

### Dimensions
- `warehouse.dim_customers`: `customer_key` (PK), `customer_id` (UQ), `customer_name`, `customer_segment`
- `warehouse.dim_products`: `product_key` (PK), `product_id` (UQ), `product_name`, `category`, `unit_price`
- `warehouse.dim_locations`: `location_key` (PK), `city`, `state`, `pincode`
- `warehouse.dim_date`: `date_key` (PK, `YYYYMMDD`), `full_date` (UQ), `day`, `month`, `quarter`, `year`, `weekday`
- `warehouse.dim_weather_daily`: `weather_key` (PK), `location_key` (FK), `weather_date`, `average_temperature`, `precipitation`, `average_wind_speed`, `weather_condition`
