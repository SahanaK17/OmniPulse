# Databricks notebook source
# MAGIC %md
# MAGIC # OmniPulse — 02 Silver Cleansing, Deduplication & Quarantine
# MAGIC Reuses shared `transformations.spark_transformations` PySpark logic on Databricks Delta tables.

# COMMAND ----------

from transformations.spark_transformations import (
    transform_orders_silver_spark,
    transform_weather_silver_spark,
)

dbutils.widgets.text("bronze_base_path", "/Volumes/omnipulse/bronze")
dbutils.widgets.text("silver_base_path", "/Volumes/omnipulse/silver")
dbutils.widgets.text("quarantine_base_path", "/Volumes/omnipulse/quarantine")

bronze_base_path = dbutils.widgets.get("bronze_base_path")
silver_base_path = dbutils.widgets.get("silver_base_path")
quarantine_base_path = dbutils.widgets.get("quarantine_base_path")

bronze_orders = spark.read.format("delta").load(f"{bronze_base_path}/ecommerce_orders")
bronze_weather = spark.read.format("delta").load(f"{bronze_base_path}/weather_observations")

silver_orders, rejected_orders, metrics = transform_orders_silver_spark(bronze_orders, spark)
silver_weather = transform_weather_silver_spark(bronze_weather)

silver_orders.write.format("delta").mode("overwrite").save(f"{silver_base_path}/orders_clean")
silver_weather.write.format("delta").mode("overwrite").save(f"{silver_base_path}/weather_daily")

if metrics["rejected_records"] > 0:
    rejected_orders.write.format("delta").mode("append").save(f"{quarantine_base_path}/silver_orders")

print("Silver metrics:", metrics)
