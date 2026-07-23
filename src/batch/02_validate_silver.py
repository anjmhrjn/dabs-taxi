# Databricks notebook source
dbutils.widgets.text("catalog", "project_c")
dbutils.widgets.text("source_schema", "taxi_bronze")
dbutils.widgets.text("target_schema", "taxi_silver")
catalog_name = dbutils.widgets.get("catalog")
source_schema = dbutils.widgets.get("source_schema")
target_schema = dbutils.widgets.get("target_schema")
silver_table = f"{catalog_name}.{target_schema}.trips"
bronze_table = f"{catalog_name}.{source_schema}.trips"

# COMMAND ----------
from functools import reduce
from pyspark.sql import functions as F

df = spark.read.table(bronze_table)

# COMMAND ----------
valid_rows_condition = reduce(
    lambda acc, c: acc & F.col(c).isNotNull() & (F.trim(F.col(c)) != ""), 
    df.columns, 
    F.lit(True)
)
df = df.dropDuplicates()
df_silver = df.filter(
    (F.col("fare_amount") >= 0) &
    (F.col("trip_distance") > 0) &
    (F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime")) &
    valid_rows_condition
)

# COMMAND ----------
df_silver.write.mode("overwrite").saveAsTable(silver_table)
