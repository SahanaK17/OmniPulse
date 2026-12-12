# Databricks notebook source
# MAGIC %md
# MAGIC # OmniPulse — 03 Gold Star Schema Delta Tables
# MAGIC Materializes `fact_orders` (order-item grain) and all 5 dimension tables from Silver Delta tables.

# COMMAND ----------

from transformations.spark_transformations import build_gold_star_schema_spark

dbutils.widgets.text("silver_base_path", "/Volumes/omnipulse/silver")
dbutils.widgets.text("gold_base_path", "/Volumes/omnipulse/gold")

silver_base_path = dbutils.widgets.get("silver_base_path")
gold_base_path = dbutils.widgets.get("gold_base_path")

silver_orders = spark.read.format("delta").load(f"{silver_base_path}/orders_clean")
silver_weather = spark.read.format("delta").load(f"{silver_base_path}/weather_daily")

star_tables = build_gold_star_schema_spark(silver_orders, silver_weather)
for table_name, df in star_tables.items():
    df.write.format("delta").mode("overwrite").save(f"{gold_base_path}/{table_name}")
    print(f"Saved Gold Delta table {table_name}: {df.count()} rows")
