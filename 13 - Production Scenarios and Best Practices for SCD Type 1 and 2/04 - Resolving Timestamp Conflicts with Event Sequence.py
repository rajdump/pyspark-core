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
# MAGIC source `event_sequence`, and processes both changes in order.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Use source `event_sequence` with `updated_at` to order same-timestamp
# MAGIC   changes.
# MAGIC - Apply the latest sequenced change to SCD Type 1.
# MAGIC - Preserve every sequenced change in SCD Type 2 with
# MAGIC   timestamp-and-sequence boundaries.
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
# MAGIC D006 row in each. The Type 2 lab table adds sequence boundary columns so
# MAGIC same-timestamp events stay distinct.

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
# MAGIC   -- valid from the start up to, not including, the end
# MAGIC   -- (start/end pairs use timestamp plus sequence)
# MAGIC   effective_start_ts TIMESTAMP,
# MAGIC   effective_start_sequence BIGINT,
# MAGIC   effective_end_ts TIMESTAMP,
# MAGIC   effective_end_sequence BIGINT,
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
# MAGIC   effective_start_ts, effective_start_sequence,
# MAGIC   effective_end_ts, effective_end_sequence, is_current
# MAGIC ) VALUES (
# MAGIC   'D006', 19, TIMESTAMP '2026-02-12 09:00:00',
# MAGIC   TIMESTAMP '2026-02-12 09:00:00', NULL,
# MAGIC   NULL, NULL, true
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
# MAGIC ### SCD Type 1 — Solution: Keep the latest record
# MAGIC
# MAGIC SCD Type 1 keeps only the latest values. Before running `MERGE`, select the
# MAGIC most recent record for each driver based on `updated_at`, then
# MAGIC `event_sequence`. Sequence 106 is later than 105, so zone 10 is latest.

# COMMAND ----------

from pyspark.sql.window import Window

latest_df = incoming_df.withColumn(
    "rn",
    F.row_number().over(
        Window.partitionBy("driver_id").orderBy(
            F.col("updated_at").desc(),
            F.col("event_sequence").desc(),
        )
    ),
)

display(latest_df.orderBy("rn"))  # noqa: F821

# COMMAND ----------

latest_df = latest_df.filter(F.col("rn") == 1).drop("rn")

latest_df.createOrReplaceTempView("latest_batch")

display(latest_df)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 1 — `MERGE` with `latest_batch`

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
# MAGIC ### SCD Type 2 — Solution: Apply every change in order
# MAGIC
# MAGIC - **`first_change_batch`:** Selects the earliest incoming change per driver, ordered by `updated_at` and then `event_sequence`, whether the driver already exists in the target or is new. It is used to close the driver's current version, if one exists.
# MAGIC - **`ordered_versions`:** Prepares every incoming change in the same order. `LEAD()` determines each version's end using the next change's timestamp and sequence; the last version for each driver has no end and is marked as current.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- one row per driver: the earliest change
# MAGIC CREATE OR REPLACE TEMPORARY VIEW first_change_batch AS
# MAGIC SELECT *
# MAGIC FROM incoming_batch
# MAGIC QUALIFY ROW_NUMBER() OVER (
# MAGIC   PARTITION BY driver_id
# MAGIC   ORDER BY updated_at ASC, event_sequence ASC
# MAGIC ) = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM first_change_batch

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW ordered_versions AS
# MAGIC SELECT
# MAGIC   driver_id,
# MAGIC   home_zone_id,
# MAGIC   updated_at,
# MAGIC   updated_at AS effective_start_ts,
# MAGIC   event_sequence AS effective_start_sequence,
# MAGIC   lead(updated_at) OVER (
# MAGIC     PARTITION BY driver_id
# MAGIC     ORDER BY updated_at ASC, event_sequence ASC
# MAGIC   ) AS effective_end_ts,
# MAGIC   lead(event_sequence) OVER (
# MAGIC     PARTITION BY driver_id
# MAGIC     ORDER BY updated_at ASC, event_sequence ASC
# MAGIC   ) AS effective_end_sequence,
# MAGIC   lead(updated_at) OVER (
# MAGIC     PARTITION BY driver_id
# MAGIC     ORDER BY updated_at ASC, event_sequence ASC
# MAGIC   ) IS NULL AS is_current
# MAGIC FROM incoming_batch

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ordered_versions
# MAGIC ORDER BY driver_id, effective_start_ts, effective_start_sequence

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — close with `first_change_batch`

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC USING first_change_batch AS s
# MAGIC ON t.driver_id = s.driver_id AND t.is_current
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at AND (
# MAGIC   s.home_zone_id IS DISTINCT FROM t.home_zone_id
# MAGIC ) THEN UPDATE SET
# MAGIC   t.effective_end_ts = s.updated_at,
# MAGIC   t.effective_end_sequence = s.event_sequence,
# MAGIC   t.is_current = false

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — insert `ordered_versions`

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_start_sequence,
# MAGIC   effective_end_ts, effective_end_sequence, is_current
# MAGIC )
# MAGIC SELECT
# MAGIC   s.driver_id, s.home_zone_id, s.updated_at,
# MAGIC   s.effective_start_ts, s.effective_start_sequence,
# MAGIC   s.effective_end_ts, s.effective_end_sequence, s.is_current
# MAGIC FROM ordered_versions AS s
# MAGIC WHERE NOT EXISTS (
# MAGIC   SELECT 1 FROM rideshare_dev.processed.dim_driver_scd2_m13 AS d
# MAGIC   WHERE d.driver_id = s.driver_id
# MAGIC     AND (d.is_current OR d.updated_at >= s.updated_at)
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC ORDER BY driver_id, effective_start_ts, effective_start_sequence NULLS FIRST

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rerun check
# MAGIC
# MAGIC Rerun the Type 1 solution `MERGE`, the Type 2 close `MERGE`, and the Type 2
# MAGIC insert. Each should change **0** rows. The target tables stay the same.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - **Source sequence resolves same-timestamp ties.** Order by `updated_at`,
# MAGIC   then `event_sequence`, when the source provides that sequence.
# MAGIC - **Type 1 keeps the latest state; Type 2 keeps every change.** Sequence
# MAGIC   boundaries let zone 17 remain in history even when timestamps match.
