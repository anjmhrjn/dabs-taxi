# Databricks notebook source
dbutils.widgets.text("catalog", "project_c")
dbutils.widgets.text("source_schema", "taxi_bronze")
dbutils.widgets.text("table_prefix", "stream")
dbutils.widgets.text("source_volume", "/Volumes/project_c/taxi_bronze/source_files")
dbutils.widgets.text("incoming_volume", "/Volumes/project_c/taxi_bronze/incoming")
dbutils.widgets.text("checkpoint_volume", "/Volumes/project_c/taxi_bronze/checkpoint")
dbutils.widgets.text("schema_volume", "/Volumes/project_c/taxi_bronze/schema")
catalog_name = dbutils.widgets.get("catalog")
schema_name = dbutils.widgets.get("source_schema")
table_prefix = dbutils.widgets.get("table_prefix")
source_volume = dbutils.widgets.get("source_volume")
incoming_volume = dbutils.widgets.get("incoming_volume")
checkpoint_volume = dbutils.widgets.get("checkpoint_volume")
schema_volume = dbutils.widgets.get("schema_volume")
bronze_table = f"{catalog_name}.{schema_name}.{table_prefix}_trips"
print(f"Catalog: {catalog_name}, Schema: {schema_name}, Table Prefix: {table_prefix}")
print(f"Source Volume: {source_volume}, Incoming Volume: {incoming_volume}, Checkpoint Volume: {checkpoint_volume}, Schema Volume: {schema_volume}")
print(f"Bronze Table: {bronze_table}")

# COMMAND ----------
df_sample = spark.read.table("samples.nyctaxi.trips")

# COMMAND ----------
df_sample.repartition(5).write.mode("overwrite").parquet(source_volume)

# COMMAND ----------
import os
all_files = os.listdir(source_volume)
parquet_files = [f for f in all_files if f.endswith(".parquet")]

if parquet_files:
    source_file = os.path.join(source_volume, parquet_files[0])
    dest_file = os.path.join(incoming_volume, parquet_files[0])
    
    # Safely simulate file drop using dbutils utility
    dbutils.fs.cp(source_file, dest_file)

# COMMAND ----------
from pyspark.sql.functions import *

stream = (
    spark.readStream
         .format("cloudFiles")
         .option("cloudFiles.format","parquet")
         .option(
            "cloudFiles.schemaEvolutionMode",
            "addNewColumns"
        ).option(
            "cloudFiles.schemaLocation",
            schema_volume
        ).load(
            incoming_volume
        )
    )

# COMMAND ----------

# DBTITLE 1,Write Stream to Bronze Table
(
stream.writeStream
      .option(
          "checkpointLocation",
          checkpoint_volume
      )
      .trigger(availableNow=True)
      .toTable(bronze_table)
)