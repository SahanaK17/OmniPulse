"""PySpark transformation modules for Silver cleansing and Gold star-schema modeling.

Designed for both Dockerized local Spark/Delta and Databricks Runtime execution.
"""

from __future__ import annotations

from typing import Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from transformations import VALID_ORDER_STATUSES, build_location_lookup_rows


BRONZE_ORDERS_SPARK_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("order_item_id", IntegerType(), True),
        StructField("customer_id", StringType(), True),
        StructField("customer_name", StringType(), True),
        StructField("customer_segment", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("order_timestamp", StringType(), True),
        StructField("updated_at", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("discount", DoubleType(), True),
        StructField("order_amount", DoubleType(), True),
        StructField("shipping_city", StringType(), True),
        StructField("shipping_state", StringType(), True),
        StructField("shipping_pincode", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("delivery_delay_mins", IntegerType(), True),
        StructField("_ingested_at", StringType(), True),
        StructField("source_system", StringType(), True),
        StructField("batch_id", StringType(), True),
        StructField("source_file", StringType(), True),
    ]
)

BRONZE_WEATHER_SPARK_SCHEMA = StructType(
    [
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("country", StringType(), True),
        StructField("temperature_c", DoubleType(), True),
        StructField("humidity_pct", DoubleType(), True),
        StructField("precipitation_mm", DoubleType(), True),
        StructField("wind_speed_mps", DoubleType(), True),
        StructField("weather_condition", StringType(), True),
        StructField("weather_description", StringType(), True),
        StructField("observed_at", StringType(), True),
        StructField("source_mode", StringType(), True),
        StructField("batch_id", StringType(), True),
        StructField("_ingested_at", StringType(), True),
        StructField("source_system", StringType(), True),
        StructField("observation_date", StringType(), True),
    ]
)


def create_spark_session(app_name: str = "OmniPulse", enable_delta: bool = True) -> SparkSession:
    """Create a SparkSession configured with Delta Lake if available."""
    builder = SparkSession.builder.appName(app_name).config("spark.sql.session.timeZone", "UTC")
    if enable_delta:
        try:
            from delta import configure_spark_with_delta_pip

            builder = (
                builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config(
                    "spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog",
                )
            )
            return configure_spark_with_delta_pip(builder).getOrCreate()
        except ImportError:
            pass
    return builder.getOrCreate()


def _surrogate_key_expr(*cols: str):
    """Deterministic positive BIGINT surrogate key compatible with PostgreSQL BIGINT."""
    concat_expr = F.concat_ws("||", *[F.coalesce(F.trim(F.col(c).cast("string")), F.lit("")) for c in cols])
    # Take first 15 hex chars of SHA-256 (60 bits -> always positive signed BIGINT)
    return F.conv(F.substring(F.sha2(concat_expr, 256), 1, 15), 16, 10).cast("bigint")


def transform_orders_silver_spark(
    bronze_df: DataFrame,
    spark: SparkSession,
) -> Tuple[DataFrame, DataFrame, dict[str, int]]:
    """Cleanse, standardize, deduplicate, and quarantine Bronze e-commerce orders."""
    typed_df = (
        bronze_df.withColumn("order_id", F.trim(F.col("order_id").cast("string")))
        .withColumn("order_item_id", F.coalesce(F.col("order_item_id").cast("int"), F.lit(1)))
        .withColumn("customer_id", F.trim(F.col("customer_id").cast("string")))
        .withColumn("customer_name", F.coalesce(F.trim(F.col("customer_name")), F.col("customer_id")))
        .withColumn("customer_segment", F.coalesce(F.trim(F.col("customer_segment")), F.lit("Consumer")))
        .withColumn("product_id", F.trim(F.col("product_id").cast("string")))
        .withColumn("product_name", F.trim(F.col("product_name").cast("string")))
        .withColumn("category", F.trim(F.col("category").cast("string")))
        .withColumn("order_timestamp", F.to_utc_timestamp(F.to_timestamp("order_timestamp"), "UTC"))
        .withColumn("updated_at", F.to_utc_timestamp(F.to_timestamp("updated_at"), "UTC"))
        .withColumn("_ingested_at_ts", F.to_utc_timestamp(F.to_timestamp("_ingested_at"), "UTC"))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("discount", F.coalesce(F.col("discount").cast("double"), F.lit(0.0)))
        .withColumn("order_amount", F.col("order_amount").cast("double"))
        .withColumn("shipping_city", F.trim(F.col("shipping_city").cast("string")))
        .withColumn("shipping_state", F.trim(F.col("shipping_state").cast("string")))
        .withColumn("shipping_pincode", F.trim(F.col("shipping_pincode").cast("string")))
        .withColumn("order_status", F.upper(F.trim(F.col("order_status").cast("string"))))
        .withColumn("delivery_delay_mins", F.coalesce(F.col("delivery_delay_mins").cast("int"), F.lit(0)))
    )

    # Flag invalid records with explicit rejection reasons
    rejection_cond = (
        F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), F.lit("Null or empty order_id"))
        .when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), F.lit("Null or empty customer_id"))
        .when(F.col("product_id").isNull() | (F.col("product_id") == ""), F.lit("Null or empty product_id"))
        .when(F.col("order_timestamp").isNull() | F.col("updated_at").isNull(), F.lit("Invalid timestamp"))
        .when(F.col("updated_at") < F.col("order_timestamp"), F.lit("updated_at precedes order_timestamp"))
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit("Invalid quantity <= 0"))
        .when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), F.lit("Invalid unit_price <= 0"))
        .when(F.col("order_amount").isNull() | (F.col("order_amount") < 0), F.lit("Negative order_amount"))
        .when(F.col("delivery_delay_mins") < 0, F.lit("Negative delivery_delay_mins"))
        .when(~F.col("order_status").isin(*VALID_ORDER_STATUSES), F.lit("Invalid order_status"))
        .otherwise(F.lit(None))
    )

    flagged_df = typed_df.withColumn("_rejection_reason", rejection_cond)
    rejected_df = flagged_df.filter(F.col("_rejection_reason").isNotNull()).withColumn(
        "_quarantined_at", F.current_timestamp()
    )
    candidates_df = flagged_df.filter(F.col("_rejection_reason").isNull()).drop("_rejection_reason")

    # Window deduplication: ROW_NUMBER() OVER (PARTITION BY order_id, order_item_id ORDER BY updated_at DESC)
    dedup_window = Window.partitionBy("order_id", "order_item_id").orderBy(
        F.col("updated_at").desc(),
        F.col("_ingested_at_ts").desc(),
    )
    ranked_df = candidates_df.withColumn("_rn", F.row_number().over(dedup_window))
    duplicates_removed = ranked_df.filter(F.col("_rn") > 1).count()
    deduped_df = ranked_df.filter(F.col("_rn") == 1).withColumn(
        "ingested_at", F.coalesce(F.col("_ingested_at_ts"), F.current_timestamp())
    ).drop("_rn", "_ingested_at_ts")

    # Location matching against canonical lookup (preserve valid shipping_pincode when present)
    loc_rows = build_location_lookup_rows()
    loc_df = spark.createDataFrame(loc_rows)
    enriched_df = (
        deduped_df.withColumn("_city_lower", F.lower(F.col("shipping_city")))
        .join(F.broadcast(loc_df), F.col("_city_lower") == loc_df["city_alias"], "left")
        .withColumn("canonical_city", F.coalesce(F.col("canonical_city"), F.initcap(F.col("shipping_city"))))
        .withColumn(
            "canonical_state",
            F.coalesce(
                F.when(F.col("shipping_state") != "", F.col("shipping_state")),
                F.col("canonical_state"),
                F.lit("Unknown"),
            ),
        )
        .withColumn(
            "canonical_pincode",
            F.coalesce(
                F.when(F.col("shipping_pincode") != "", F.col("shipping_pincode")),
                F.col("canonical_pincode"),
                F.lit("000000"),
            ),
        )
        .withColumn("order_date", F.to_date(F.col("order_timestamp")))
        .drop("_city_lower", "city_alias", "country")
    )

    total_input = bronze_df.count()
    rejected_count = rejected_df.count()
    valid_count = enriched_df.count()
    metrics = {
        "total_input": total_input,
        "valid_records": valid_count,
        "rejected_records": rejected_count,
        "duplicates_removed": duplicates_removed,
    }
    return enriched_df, rejected_df, metrics


def transform_weather_silver_spark(bronze_weather_df: DataFrame) -> DataFrame:
    """Normalize and aggregate Silver daily weather telemetry per canonical city & date."""
    cleaned = (
        bronze_weather_df.withColumn("canonical_city", F.trim(F.col("city").cast("string")))
        .withColumn("observed_at_ts", F.to_utc_timestamp(F.to_timestamp("observed_at"), "UTC"))
        .withColumn("weather_date", F.to_date(F.col("observed_at_ts")))
        .withColumn("temperature_c", F.col("temperature_c").cast("double"))
        .withColumn("humidity_pct", F.col("humidity_pct").cast("double"))
        .withColumn("precipitation_mm", F.coalesce(F.col("precipitation_mm").cast("double"), F.lit(0.0)))
        .withColumn("wind_speed_mps", F.col("wind_speed_mps").cast("double"))
        .withColumn("weather_condition", F.trim(F.col("weather_condition").cast("string")))
    )

    latest_cond_window = Window.partitionBy("canonical_city", "weather_date").orderBy(
        F.col("observed_at_ts").desc()
    )
    latest_cond = (
        cleaned.withColumn("_wrn", F.row_number().over(latest_cond_window))
        .filter(F.col("_wrn") == 1)
        .select("canonical_city", "weather_date", F.col("weather_condition").alias("_latest_condition"))
    )

    daily_weather = (
        cleaned.groupBy("canonical_city", "weather_date")
        .agg(
            F.round(F.avg("temperature_c"), 2).alias("average_temperature"),
            F.round(F.sum("precipitation_mm"), 2).alias("precipitation"),
            F.round(F.avg("wind_speed_mps"), 2).alias("average_wind_speed"),
            F.max("observed_at_ts").alias("latest_observed_at"),
        )
        .join(latest_cond, ["canonical_city", "weather_date"], "left")
        .withColumnRenamed("_latest_condition", "weather_condition")
    )
    return daily_weather


def build_gold_star_schema_spark(
    silver_orders_df: DataFrame,
    silver_weather_df: DataFrame,
) -> dict[str, DataFrame]:
    """Build Star Schema dimensions and fact_orders (order-item grain) from Silver DataFrames."""
    cust_window = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())
    dim_customers = (
        silver_orders_df.withColumn("_crn", F.row_number().over(cust_window))
        .filter(F.col("_crn") == 1)
        .select("customer_id", "customer_name", "customer_segment")
        .withColumn("customer_key", _surrogate_key_expr("customer_id"))
        .select("customer_key", "customer_id", "customer_name", "customer_segment")
    )

    prod_window = Window.partitionBy("product_id").orderBy(F.col("updated_at").desc())
    dim_products = (
        silver_orders_df.withColumn("_prn", F.row_number().over(prod_window))
        .filter(F.col("_prn") == 1)
        .select("product_id", "product_name", "category", "unit_price")
        .withColumn("product_key", _surrogate_key_expr("product_id"))
        .select("product_key", "product_id", "product_name", "category", "unit_price")
    )

    dim_locations = (
        silver_orders_df.select(
            F.col("canonical_city").alias("city"),
            F.col("canonical_state").alias("state"),
            F.col("canonical_pincode").alias("pincode"),
        )
        .dropDuplicates(["city", "state", "pincode"])
        .withColumn("location_key", _surrogate_key_expr("city", "state", "pincode"))
        .select("location_key", "city", "state", "pincode")
    )

    dim_date = (
        silver_orders_df.select(F.col("order_date").alias("full_date"))
        .union(silver_weather_df.select(F.col("weather_date").alias("full_date")))
        .filter(F.col("full_date").isNotNull())
        .dropDuplicates(["full_date"])
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("day", F.dayofmonth("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("year", F.year("full_date"))
        .withColumn("weekday", F.date_format("full_date", "EEEE"))
        .select("date_key", "full_date", "day", "month", "quarter", "year", "weekday")
    )

    
    # Build weather dimension using explicitly aliased DataFrames.
    weather_source = silver_weather_df.alias("sw")
    weather_locations = dim_locations.alias("wl")

    dim_weather_daily = (
        weather_source.join(
            weather_locations,
            F.col("sw.canonical_city") == F.col("wl.city"),
            "inner",
        )
        .select(
            F.col("wl.location_key").alias("location_key"),
            F.col("sw.weather_date").alias("weather_date"),
            F.col("sw.average_temperature").alias("average_temperature"),
            F.col("sw.precipitation").alias("precipitation"),
            F.col("sw.average_wind_speed").alias("average_wind_speed"),
            F.col("sw.weather_condition").alias("weather_condition"),
        )
        .withColumn(
            "weather_key",
            _surrogate_key_expr("location_key", "weather_date"),
        )
        .select(
            "weather_key",
            "location_key",
            "weather_date",
            "average_temperature",
            "precipitation",
            "average_wind_speed",
            "weather_condition",
        )
    )

    # Use distinct aliases for every fact-table join.
    orders = silver_orders_df.alias("o")
    customers = dim_customers.alias("c")
    products = dim_products.alias("p")
    locations = dim_locations.alias("fl")
    dates = dim_date.alias("d")
    weather = dim_weather_daily.alias("w")

    fact_orders = (
        orders
        .join(
            customers,
            F.col("o.customer_id") == F.col("c.customer_id"),
            "inner",
        )
        .join(
            products,
            F.col("o.product_id") == F.col("p.product_id"),
            "inner",
        )
        .join(
            locations,
            (F.col("o.canonical_city") == F.col("fl.city"))
            & (F.col("o.canonical_state") == F.col("fl.state"))
            & (F.col("o.canonical_pincode") == F.col("fl.pincode")),
            "inner",
        )
        .join(
            dates,
            F.col("o.order_date") == F.col("d.full_date"),
            "inner",
        )
        .join(
            weather,
            (F.col("fl.location_key") == F.col("w.location_key"))
            & (F.col("o.order_date") == F.col("w.weather_date")),
            "left",
        )
        .select(
            F.col("o.order_id").alias("order_id"),
            F.col("o.order_item_id").alias("order_item_id"),
            F.col("c.customer_key").alias("customer_key"),
            F.col("p.product_key").alias("product_key"),
            F.col("fl.location_key").alias("location_key"),
            F.col("d.date_key").alias("date_key"),
            F.col("w.weather_key").alias("weather_key"),
            F.col("o.quantity").alias("quantity"),
            F.round(F.col("o.order_amount"), 2).alias("revenue"),
            F.col("o.delivery_delay_mins").alias("delivery_delay_mins"),
            F.col("o.order_status").alias("order_status"),
            F.col("o.updated_at").alias("updated_at"),
            F.col("o.ingested_at").alias("ingested_at"),
        )
    )

    return {
        "dim_customers": dim_customers,
        "dim_products": dim_products,
        "dim_locations": dim_locations,
        "dim_date": dim_date,
        "dim_weather_daily": dim_weather_daily,
        "fact_orders": fact_orders,
    }
