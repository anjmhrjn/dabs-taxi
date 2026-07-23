# Databricks notebook source
dbutils.widgets.text("catalog", "project_c")
dbutils.widgets.text("source_schema", "taxi_silver")
dbutils.widgets.text("target_schema", "taxi_gold")
catalog_name = dbutils.widgets.get("catalog")
source_schema = dbutils.widgets.get("source_schema")
target_schema = dbutils.widgets.get("target_schema")
silver_table = f"{catalog_name}.{source_schema}.trips"
date_table = f"{catalog_name}.{target_schema}.dim_date"
minute_table = f"{catalog_name}.{target_schema}.dim_minute"

# COMMAND ----------

silver_df = spark.table(silver_table)

# COMMAND ----------

from pyspark.sql import functions as F

earliest = silver_df.select(
    F.least(F.min("tpep_pickup_datetime"), F.min("tpep_dropoff_datetime")).alias("earliest_date")
).collect()[0]["earliest_date"]
latest = silver_df.select(
    F.greatest(F.max("tpep_pickup_datetime"), F.max("tpep_dropoff_datetime")).alias("latest_date")
).collect()[0]["latest_date"]

date_seq_df = spark.sql(f"""
SELECT sequence(
    date('{earliest}'),
    date('{latest}'),
    interval 1 day
) AS date_array
""").select(F.explode("date_array").alias("date"))

# COMMAND ----------

date_df = date_seq_df.select(
    F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
    F.year("date").alias("year"),
    F.month("date").alias("month"),
    F.dayofmonth("date").alias("date"),
    ((F.dayofweek("date") % 7)).alias("day_of_week"),  # Sunday as 0
    ((F.dayofweek("date") % 7).isin([0, 6])).alias("is_weekend")
)

# COMMAND ----------

minute_seq_df = spark.sql("""
SELECT sequence(0, 1439, 1) AS minute_array
""").select(F.explode("minute_array").alias("minute_of_day"))

minute_df = minute_seq_df.select(
    F.when((F.col("minute_of_day") / 60).cast("int") % 12 == 0, 12)
     .otherwise((F.col("minute_of_day") / 60).cast("int") % 12).alias("hour"),
    (F.col("minute_of_day") % 60).alias("minute"),
    F.when((F.col("minute_of_day") / 60).cast("int") < 12, "AM").otherwise("PM").alias("am_pm"),
    F.when((F.col("minute_of_day") >= 360) & (F.col("minute_of_day") < 600), "morning rush")
     .when((F.col("minute_of_day") >= 600) & (F.col("minute_of_day") < 960), "midday")
     .when((F.col("minute_of_day") >= 960) & (F.col("minute_of_day") < 1140), "evening rush")
     .otherwise("overnight").alias("time_of_day_bucket")
)

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {date_table}")

date_df.write.format("delta").mode("overwrite").saveAsTable(date_table)

spark.sql(f"""
ALTER TABLE {date_table}
ALTER COLUMN date_key SET NOT NULL
""")

spark.sql(f"""
ALTER TABLE {date_table}
ADD CONSTRAINT pk_date_key PRIMARY KEY (date_key)
""")

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {minute_table}")

minute_df_with_id = minute_df.withColumn("minute_key", F.monotonically_increasing_id())
minute_df_with_id.write.format("delta").mode("overwrite").saveAsTable(minute_table)

spark.sql(f"""
ALTER TABLE {minute_table}
ALTER COLUMN minute_key SET NOT NULL
""")

spark.sql(f"""
ALTER TABLE {minute_table}
ADD CONSTRAINT pk_minute_key PRIMARY KEY (minute_key)
""")