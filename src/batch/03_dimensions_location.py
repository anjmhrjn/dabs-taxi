# Databricks notebook source
dbutils.widgets.text("catalog", "project_c")
dbutils.widgets.text("source_schema", "taxi_silver")
dbutils.widgets.text("target_schema", "taxi_gold")
dbutils.widgets.text("zip_codes_volume", "/Volumes/project_c/taxi_gold/zip_codes/nyc-zip-codes.csv")
catalog_name = dbutils.widgets.get("catalog")
source_schema = dbutils.widgets.get("source_schema")
target_schema = dbutils.widgets.get("target_schema")
root = dbutils.widgets.get("bundle_root")
silver_table = f"{catalog_name}.{source_schema}.trips"
location_table = f"{catalog_name}.{target_schema}.dim_location"
zip_codes_file_path = dbutils.widgets.get("zip_codes_volume")

# COMMAND ----------

df = spark.read.option("header", "true").option("inferSchema", "true").csv(f"file:{root}/local_data/nyc-zip-codes.csv")

# COMMAND ----------

pickup_zip = spark.table(silver_table).select("pickup_zip").distinct()
dropoff_zip = spark.table(silver_table).select("dropoff_zip").distinct()
merged_zip = pickup_zip.union(dropoff_zip).distinct().withColumnRenamed("pickup_zip", "zip_code")

# COMMAND ----------

from pyspark.sql.functions import coalesce, lit

final_df = merged_zip.join(df, merged_zip.zip_code == df.ZipCode, how="outer") \
    .withColumn("zip_code", coalesce(merged_zip.zip_code, df.ZipCode)) \
    .withColumn("borough", coalesce(df.Borough, lit("unknown"))) \
    .withColumn("neighborhood", coalesce(df.Neighborhood, lit("unknown")))

# COMMAND ----------

spark.sql(f"drop table if exists {location_table}")
spark.sql(f"""create table if not exists {location_table} (
    location_id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
    zip_code INTEGER,
    borough STRING,
    neighborhood STRING
)
USING DELTA;
""")

# COMMAND ----------

dim_locations_df = spark.table(location_table).select("zip_code")
new_records_df = final_df.join(dim_locations_df, final_df.zip_code == dim_locations_df.zip_code, how="left_anti")

# COMMAND ----------

new_records_df.select("zip_code", "borough", "neighborhood") \
    .write.format("delta") \
    .mode("overwrite") \
    .saveAsTable(location_table)

# COMMAND ----------

spark.sql(f"""
ALTER TABLE {location_table}
ALTER COLUMN location_id SET NOT NULL
""")

spark.sql(f"""
ALTER TABLE {location_table}
ADD CONSTRAINT pk_location_id PRIMARY KEY (location_id)
""")