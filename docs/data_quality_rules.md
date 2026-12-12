# OmniPulse Data Quality Rules

Rules are configured declaratively in `config/dq_rules.yaml` and enforced by `data_quality/validator.py`.

## Blocking Silver Gate Checks (Halt Gold Promotion on Failure)

1. **`non_empty_silver_dataset`**: Silver `orders_clean` must contain at least 1 valid row.
2. **`schema_compatibility`**: All required columns in `dq_rules.yaml` must exist.
3. **`non_null_critical_identifiers`**: Zero null or empty values for `order_id`, `order_item_id`, `customer_id`, `product_id`, `order_timestamp`, `updated_at`, `shipping_city`.
4. **`primary_key_uniqueness`**: Zero duplicate `(order_id, order_item_id)` keys after Silver window deduplication.
5. **`valid_quantities`**: `quantity >= 1`.
6. **`valid_order_amounts`**: `order_amount >= 0` and `unit_price >= 0.01`.
7. **`valid_timestamps`**: `order_timestamp` and `updated_at` must parse cleanly as UTC timestamps.
8. **`record_count_stability`**: Drop from previous baseline cannot exceed `OMNIPULSE_COUNT_ANOMALY_THRESHOLD` (default `0.5`, i.e., 50%).

## Gold Referential Integrity Checks

- Every `customer_key`, `product_key`, `location_key`, and `date_key` in `fact_orders` must exist in its parent dimension.
- Every non-null `weather_key` in `fact_orders` must exist in `dim_weather_daily`.
- Composite grain `(order_id, order_item_id)` must be unique in `fact_orders`.

## Output Reports

Every pipeline run writes `data/reports/dq_report_<run_id>.json` containing:
- `total_records_processed`
- `valid_records`
- `rejected_records`
- `duplicate_records`
- `null_violations`
- `overall_passed`
- `executed_at`
- Detailed per-check `checks[]` array
