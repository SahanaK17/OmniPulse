# Databricks notebook source
# MAGIC %md
# MAGIC # OmniPulse — 01 Bronze Delta Ingestion
# MAGIC Reads raw e-commerce CSV/JSON files and weather telemetry into append-only Delta tables partitioned by `ingestion_date`.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F

dbutils.widgets.text("source_orders_path", "/Volumes/omnipulse/raw/orders/")
dbutils.widgets.text("bronze_base_path", "/Volumes/omnipulse/bronze")
dbutils.widgets.text("batch_id", f"dbx_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}")

source_orders_path = dbutils.widgets.get("source_orders_path")
bronze_base_path = dbutils.widgets.get("bronze_base_path")
batch_id = dbutils.widgets.get("batch_id")

raw_df = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(source_orders_path)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("source_system", F.lit("databricks_ecommerce"))
    .withColumn("batch_id", F.lit(batch_id))
    .withColumn("ingestion_date", F.to_date(F.current_timestamp()))
)

(
    raw_df.write.format("delta")
    .mode("append")
    .partitionBy("ingestion_date")
    .save(f"{bronze_base_path}/ecommerce_orders")
)
