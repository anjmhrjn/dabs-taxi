# Databricks notebook source
dbutils.widgets.text("catalog", "project_c")
dbutils.widgets.text("schema", "taxi_bronze")
catalog_name = dbutils.widgets.get("catalog")
schema_name = dbutils.widgets.get("schema")
print(f"Catalog: {catalog_name}, Schema: {schema_name}")

# COMMAND ----------

table_name = f"{catalog_name}.{schema_name}.trips"
df = spark.read.table("samples.nyctaxi.trips")
df.write.format("delta").mode("append").saveAsTable(table_name)
