# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 - Conflicting Timestamps Without Event Sequence
# MAGIC
# MAGIC Notebooks 02 and 03 handled multiple changes and exact duplicates. This
# MAGIC notebook sends two D006 rows with the same `updated_at` but different
# MAGIC `home_zone_id` values. Timestamp order alone cannot tell which change is
# MAGIC later, so the batch must be rejected before any SCD write.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Explain why `updated_at` alone cannot order conflicting rows with the
# MAGIC   same timestamp.
# MAGIC - Detect conflicting `home_zone_id` values for the same driver and
# MAGIC   `updated_at` with PySpark.
# MAGIC - Reject the batch before any Type 1 or Type 2 target write.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Session time zone is UTC. Running this notebook recreates the lab tables.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- updated_at and the Type 2 effective timestamps are UTC
# MAGIC SET TIME ZONE 'UTC'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the target tables
# MAGIC
# MAGIC Drop and recreate only the two `_m13` lab tables, then seed one current
# MAGIC D006 row in each.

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
# MAGIC ## Incoming Batch
# MAGIC
# MAGIC Two D006 rows share the same `updated_at` but disagree on `home_zone_id`.
# MAGIC These are conflicting changes, not exact duplicates.

# COMMAND ----------

from pyspark.sql import functions as F

incoming_schema = "driver_id STRING, home_zone_id INT, updated_at STRING"

incoming_df = (
    spark.createDataFrame(  # noqa: F821
        [
            ("D006", 17, "2026-03-05 12:00:00"),
            ("D006", 10, "2026-03-05 12:00:00"),
        ],
        schema=incoming_schema,
    )
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

incoming_df.createOrReplaceTempView("incoming_batch")

display(incoming_df.orderBy("home_zone_id"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Why timestamp-only ordering is not enough
# MAGIC
# MAGIC In Notebook 02, we used `ROW_NUMBER()` to select the latest record for each driver based on `updated_at`.
# MAGIC
# MAGIC Here, both records have the same timestamp but different home zones. Spark will assign row numbers, but **we cannot determine which home zone is the latest**.
# MAGIC
# MAGIC Therefore, we should detect the conflict instead of updating the target tables with an uncertain value.

# COMMAND ----------

from pyspark.sql.window import Window

ranked_df = incoming_df.withColumn(
    "rn",
    F.row_number().over(
        Window.partitionBy("driver_id").orderBy(F.col("updated_at").desc())
    ),
)

display(ranked_df.orderBy("rn", "home_zone_id"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Detect conflicting records
# MAGIC
# MAGIC Group the records by `driver_id` and `updated_at`.
# MAGIC
# MAGIC If the same driver has different `home_zone_id` values at the same timestamp, we have a conflict because we cannot determine which value is the latest.

# COMMAND ----------

conflicts_df = (
    incoming_df.groupBy("driver_id", "updated_at")
    .agg(F.sort_array(F.collect_set("home_zone_id")).alias("home_zone_ids"))
    .filter(F.size("home_zone_ids") > 1)
    .orderBy("driver_id", "updated_at")
)

display(conflicts_df)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify the target tables are unchanged
# MAGIC
# MAGIC Confirm both lab tables still show the seeded D006 state before the
# MAGIC rejection. No Type 1 or Type 2 write runs for a conflicting batch.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd1_m13

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC ORDER BY effective_start_ts

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reject the conflicting batch
# MAGIC
# MAGIC When conflicts exist, raise an error and stop. Do not pick zone 17 or
# MAGIC zone 10. The cell below is expected to fail with `ValueError`.

# COMMAND ----------

conflict_count = conflicts_df.count()
if conflict_count > 0:
    conflict = conflicts_df.first()
    # Expected: ValueError
    raise ValueError(
        "Conflicting home_zone_id values for "
        f"driver_id={conflict['driver_id']} at "
        f"updated_at={conflict['updated_at']}: "
        f"{conflict['home_zone_ids']}. "
        "Rejecting the batch; do not update SCD tables."
    )