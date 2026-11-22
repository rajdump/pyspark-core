# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 - Resolving Timestamp Conflicts with Event Sequence
# MAGIC
# MAGIC Notebook 03 rejected two D006 rows that shared one `updated_at` but
# MAGIC disagreed on `home_zone_id`. This notebook uses the same scenario, adds a
# MAGIC source `event_sequence`, selects the latest change, then applies SCD
# MAGIC Type 1 and Type 2.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Use source `event_sequence` with `updated_at` to order same-timestamp
# MAGIC   changes.
# MAGIC - Apply the selected latest record to SCD Type 1 and Type 2.
# MAGIC - Confirm a safe rerun leaves the targets unchanged.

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
# MAGIC Same two D006 rows as Notebook 03, plus a source `event_sequence`.
# MAGIC
# MAGIC The source system provides a reliable `event_sequence` for every record.
# MAGIC A higher sequence number means a later change.

# COMMAND ----------

from pyspark.sql import functions as F

incoming_schema = (
    "driver_id STRING, home_zone_id INT, updated_at STRING, event_sequence LONG"
)

incoming_df = (
    spark.createDataFrame(  # noqa: F821
        [
            ("D006", 17, "2026-03-05 12:00:00", 105),
            ("D006", 10, "2026-03-05 12:00:00", 106),
        ],
        schema=incoming_schema,
    )
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

incoming_df.createOrReplaceTempView("incoming_batch")

display(incoming_df.orderBy("event_sequence"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resolve the timestamp conflict
# MAGIC
# MAGIC Order by `updated_at`, then `event_sequence`. Sequence 106 is later than
# MAGIC 105, so zone 10 is the latest change.

# COMMAND ----------

from pyspark.sql.window import Window

ranked_df = incoming_df.withColumn(
    "rn",
    F.row_number().over(
        Window.partitionBy("driver_id").orderBy(
            F.col("updated_at").desc(),
            F.col("event_sequence").desc(),
        )
    ),
)

display(ranked_df.orderBy("rn"))  # noqa: F821

# COMMAND ----------

latest_df = (
    ranked_df.filter(F.col("rn") == 1)
    .select("driver_id", "home_zone_id", "updated_at")
)

latest_df.createOrReplaceTempView("latest_batch")

display(latest_df)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 1 — `MERGE` with `latest_batch`
# MAGIC
# MAGIC Expected: D006 is in zone 10.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd1_m13 AS t
# MAGIC USING latest_batch AS s
# MAGIC ON t.driver_id = s.driver_id
# MAGIC -- existing driver with a newer change: overwrite the values
# MAGIC -- (an older or repeated change is skipped)
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET
# MAGIC   t.home_zone_id = s.home_zone_id,
# MAGIC   t.updated_at = s.updated_at
# MAGIC -- new driver: insert
# MAGIC WHEN NOT MATCHED THEN INSERT (
# MAGIC   driver_id, home_zone_id, updated_at
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.home_zone_id, s.updated_at
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd1_m13

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2 — close and insert with `latest_batch`
# MAGIC
# MAGIC Both changes share the same timestamp. The sequence identifies zone 10 as
# MAGIC the latest change, so this lab writes zone 10 as the new Type 2 version.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC USING latest_batch AS s
# MAGIC ON t.driver_id = s.driver_id AND t.is_current
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at AND (
# MAGIC   s.home_zone_id IS DISTINCT FROM t.home_zone_id
# MAGIC ) THEN UPDATE SET
# MAGIC   t.effective_end_ts = s.updated_at,
# MAGIC   t.is_current = false

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC )
# MAGIC SELECT
# MAGIC   s.driver_id, s.home_zone_id, s.updated_at,
# MAGIC   s.updated_at, NULL, true
# MAGIC FROM latest_batch AS s
# MAGIC WHERE NOT EXISTS (
# MAGIC   SELECT 1 FROM rideshare_dev.processed.dim_driver_scd2_m13 AS d
# MAGIC   WHERE d.driver_id = s.driver_id
# MAGIC     AND (d.is_current OR d.updated_at >= s.updated_at)
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC ORDER BY effective_start_ts

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rerun check
# MAGIC
# MAGIC Rerun the Type 1 `MERGE`, the Type 2 close `MERGE`, and the Type 2
# MAGIC `INSERT` above without recreating the tables. Each should change **0**
# MAGIC rows. The target tables stay the same.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - **Source sequence resolves same-timestamp ties.** Order by `updated_at`,
# MAGIC   then `event_sequence`, when the source provides that sequence.
# MAGIC - **Process the selected latest record.** Feed `latest_batch` into the
# MAGIC   existing SCD Type 1 and Type 2 logic.
