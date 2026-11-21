# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Multiple Records per Driver in One Batch
# MAGIC
# MAGIC Module 12's SCD Type 1 `MERGE`, and its Type 2 `MERGE` then `INSERT`,
# MAGIC assume one change per driver in each daily batch. A production extract can
# MAGIC send more than one row for the same driver in one file.
# MAGIC
# MAGIC This notebook uses two small lab tables for illustration. It does not
# MAGIC change the Module 12 tables.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Create a Type 1 and a Type 2 lab table for this notebook.
# MAGIC - Seed both tables with one current D006 row.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Session time zone is UTC. The two `_m13` tables below are for
# MAGIC illustration only. Module 12's `dim_driver_scd1` and `dim_driver_scd2` are
# MAGIC not read or written here.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- updated_at and the Type 2 effective timestamps are UTC
# MAGIC SET TIME ZONE 'UTC'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the target tables
# MAGIC
# MAGIC Drop and recreate only the two `_m13` lab tables, then seed one current
# MAGIC D006 row in each. For illustration only.

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd1_m13;
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd2_m13;
# MAGIC
# MAGIC CREATE TABLE rideshare_dev.processed.dim_driver_scd1_m13 (
# MAGIC   driver_id STRING,
# MAGIC   home_zone_id INT,
# MAGIC   updated_at TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC CREATE TABLE rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   -- surrogate key: one value per version (driver_id repeats)
# MAGIC   driver_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC   driver_id STRING,
# MAGIC   home_zone_id INT,
# MAGIC   updated_at TIMESTAMP,
# MAGIC   -- valid from the start up to, not including, the end (same-day versions keep the time)
# MAGIC   effective_start_ts TIMESTAMP,
# MAGIC   effective_end_ts TIMESTAMP,
# MAGIC   is_current BOOLEAN
# MAGIC );
# MAGIC
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd1_m13 (
# MAGIC   driver_id, home_zone_id, updated_at
# MAGIC ) VALUES (
# MAGIC   'D006', 19, TIMESTAMP '2026-02-12 09:00:00'
# MAGIC );
# MAGIC
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC ) VALUES (
# MAGIC   'D006', 19, TIMESTAMP '2026-02-12 09:00:00',
# MAGIC   TIMESTAMP '2026-02-12 09:00:00', NULL, true
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd1_m13

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd2_m13

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 1 — Multiple Changes for an Existing Driver
# MAGIC
# MAGIC One batch contains two changes for D006. We will use these records to test
# MAGIC the original SCD Type 1 and Type 2 logic from Module 12.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

incoming_schema = StructType(
    [
        StructField("driver_id", StringType(), False),
        StructField("home_zone_id", IntegerType(), False),
        StructField("updated_at", StringType(), False),
    ]
)

incoming_df = (
    spark.createDataFrame(  # noqa: F821
        [
            ("D006", 17, "2026-03-05 12:00:00"),
            ("D006", 10, "2026-03-05 20:00:00"),
        ],
        incoming_schema,
    )
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

incoming_df.createOrReplaceTempView("incoming_batch")

display(incoming_df.orderBy("updated_at"))  # noqa: F821
