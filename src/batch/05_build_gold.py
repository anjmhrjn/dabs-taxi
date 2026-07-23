# Databricks notebook source
dbutils.widgets.text("catalog", "project_c")
dbutils.widgets.text("source_schema", "taxi_silver")
dbutils.widgets.text("target_schema", "taxi_gold")
catalog_name = dbutils.widgets.get("catalog")
source_schema = dbutils.widgets.get("source_schema")
target_schema = dbutils.widgets.get("target_schema")
silver_table = f"{catalog_name}.{source_schema}.trips"
gold_table = f"{catalog_name}.{target_schema}.trips"
date_table = f"{catalog_name}.{target_schema}.dim_date"
minute_table = f"{catalog_name}.{target_schema}.dim_minute"
location_table = f"{catalog_name}.{target_schema}.dim_location"

# COMMAND ----------

silver_df = spark.table(silver_table)

# COMMAND ----------

spark.sql(f"drop table if exists {gold_table}")
spark.sql(f"""
    create table if not exists {gold_table} (
        tpep_pickup_datetime timestamp,
        tpep_dropoff_datetime timestamp,
        trip_distance float,
        fare_amount float,
        pickup_location_id bigint,
        dropoff_location_id bigint,
        pickup_date_id int,
        dropoff_date_id int,
        pickup_time_id bigint,
        dropoff_time_id bigint,
        time_taken_minutes int,
        time_taken_seconds int,
        avg_speed float
    )
""")

spark.sql(f"ALTER TABLE {gold_table} ADD CONSTRAINT fk_pickup_location_id FOREIGN KEY (pickup_location_id) REFERENCES {location_table}")
spark.sql(f"ALTER TABLE {gold_table} ADD CONSTRAINT fk_dropoff_location_id FOREIGN KEY (dropoff_location_id) REFERENCES {location_table}")
spark.sql(f"ALTER TABLE {gold_table} ADD CONSTRAINT fk_pickup_date_id FOREIGN KEY (pickup_date_id) REFERENCES {date_table}")
spark.sql(f"ALTER TABLE {gold_table} ADD CONSTRAINT fk_dropoff_date_id FOREIGN KEY (dropoff_date_id) REFERENCES {date_table}")
spark.sql(f"ALTER TABLE {gold_table} ADD CONSTRAINT fk_pickup_time_id FOREIGN KEY (pickup_time_id) REFERENCES {minute_table}")
spark.sql(f"ALTER TABLE {gold_table} ADD CONSTRAINT fk_dropoff_time_id FOREIGN KEY (dropoff_time_id) REFERENCES {minute_table}")

# COMMAND ----------

from pyspark.sql.functions import col, unix_timestamp, to_date, hour, minute, make_date, when

location_df = spark.table(location_table)
calendar_df = spark.table(date_table)
time_df = spark.table(minute_table)

# COMMAND ----------

pickup_loc = location_df.select(
    col("zip_code"),
    col("location_id").alias("pickup_location_id")
)

dropoff_loc = location_df.select(
    col("zip_code"),
    col("location_id").alias("dropoff_location_id")
)

gold_df_step1 = silver_df \
    .join(pickup_loc, silver_df["pickup_zip"] == pickup_loc["zip_code"], "left") \
    .drop(pickup_loc["zip_code"]) \
    .join(dropoff_loc, silver_df["dropoff_zip"] == dropoff_loc["zip_code"], "left") \
    .drop(dropoff_loc["zip_code"])

# COMMAND ----------

calendar_with_full_date = calendar_df.withColumn(
    "full_date",
    make_date(col("year"), col("month"), col("date"))
)

gold_df_step2 = gold_df_step1 \
    .withColumn("pickup_date", to_date(col("tpep_pickup_datetime"))) \
    .withColumn("dropoff_date", to_date(col("tpep_dropoff_datetime"))) \
    .join(
        calendar_with_full_date.select(
            col("full_date").alias("pickup_full_date"),
            col("date_key").alias("pickup_date_id")
        ),
        col("pickup_date") == col("pickup_full_date"),
        "left"
    ) \
    .join(
        calendar_with_full_date.select(
            col("full_date").alias("dropoff_full_date"),
            col("date_key").alias("dropoff_date_id")
        ),
        col("dropoff_date") == col("dropoff_full_date"),
        "left"
    ) \
    .drop("pickup_full_date", "dropoff_full_date", "pickup_date", "dropoff_date")

# COMMAND ----------

gold_df_step3 = gold_df_step2 \
    .withColumn(
        "pickup_minute_of_day",
        hour(col("tpep_pickup_datetime")) * 60 + minute(col("tpep_pickup_datetime"))
    ) \
    .withColumn(
        "dropoff_minute_of_day",
        hour(col("tpep_dropoff_datetime")) * 60 + minute(col("tpep_dropoff_datetime"))
    ) \
    .join(
        time_df.select(
            col("minute_key").alias("pickup_minute_key"),
            col("minute_key").alias("pickup_time_id")
        ),
        col("pickup_minute_of_day") == col("pickup_minute_key"),
        "left"
    ) \
    .join(
        time_df.select(
            col("minute_key").alias("dropoff_minute_key"),
            col("minute_key").alias("dropoff_time_id")
        ),
        col("dropoff_minute_of_day") == col("dropoff_minute_key"),
        "left"
    ) \
    .drop("pickup_minute_of_day", "dropoff_minute_of_day", "pickup_minute_key", "dropoff_minute_key")

# COMMAND ----------

gold_df = gold_df_step3 \
    .withColumn(
        "time_taken_minutes",
        ((unix_timestamp(col("tpep_dropoff_datetime")) - unix_timestamp(col("tpep_pickup_datetime"))) / 60).cast("int")
    ) \
    .withColumn(
        "time_taken_seconds",
        (unix_timestamp(col("tpep_dropoff_datetime")) - unix_timestamp(col("tpep_pickup_datetime"))).cast("int")
    ) \
    .withColumn(
        "avg_speed",
        col("trip_distance") / (col("time_taken_seconds")/ 3600.0)
    ) \
    .select(
        col("tpep_pickup_datetime"),
        col("tpep_dropoff_datetime"),
        col("trip_distance"),
        col("fare_amount"),
        col("pickup_location_id"),
        col("dropoff_location_id"),
        col("pickup_date_id"),
        col("dropoff_date_id"),
        col("pickup_time_id"),
        col("dropoff_time_id"),
        col("time_taken_minutes"),
        col("avg_speed")
    )

# COMMAND ----------
gold_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(gold_table)
