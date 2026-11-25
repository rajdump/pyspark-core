# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 - Quarantine Conflicting Records and Continue Processing
# MAGIC
# MAGIC Notebook 03 rejected the entire batch because D006 had different `home_zone_id` values with the same `updated_at`.
# MAGIC
# MAGIC In this notebook, we quarantine conflicting drivers from SCD Type 2 to protect their history. SCD Type 1 can still use a driver's latest change when that latest timestamp is unambiguous.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Detect drivers with different `home_zone_id` values at the same `updated_at`.
# MAGIC - Quarantine all incoming records for those drivers from SCD Type 2, including records without timestamp conflicts.
# MAGIC - Process the latest unambiguous change per driver for SCD Type 1.
# MAGIC - Process only non-conflicting drivers for SCD Type 2.
# MAGIC - Verify that rerunning the SCD operations leaves the target tables unchanged.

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
# MAGIC Drop and recreate the three `_m13` lab tables, then seed one current row
# MAGIC for D006 and D010 in each SCD target.

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd1_m13;
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd2_m13;
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.driver_quarantine_m13;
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
# MAGIC ) VALUES
# MAGIC   ('D006', 19, TIMESTAMP '2026-02-12 09:00:00'),
# MAGIC   ('D010', 6, TIMESTAMP '2026-02-20 09:00:00');
# MAGIC
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC ) VALUES
# MAGIC   (
# MAGIC     'D006', 19, TIMESTAMP '2026-02-12 09:00:00',
# MAGIC     TIMESTAMP '2026-02-12 09:00:00', NULL, true
# MAGIC   ),
# MAGIC   (
# MAGIC     'D010', 6, TIMESTAMP '2026-02-20 09:00:00',
# MAGIC     TIMESTAMP '2026-02-20 09:00:00', NULL, true
# MAGIC   );
# MAGIC
# MAGIC CREATE TABLE rideshare_dev.processed.driver_quarantine_m13 (
# MAGIC   driver_id STRING,
# MAGIC   home_zone_id INT,
# MAGIC   updated_at TIMESTAMP,
# MAGIC   quarantine_reason STRING
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd1_m13
# MAGIC ORDER BY driver_id

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC ORDER BY driver_id, effective_start_ts

# COMMAND ----------

# MAGIC %md
# MAGIC ## Incoming Batch
# MAGIC
# MAGIC D006 has two different `home_zone_id` values at the same `updated_at` (12:00), followed by another change at 15:00. D010 has one newer change with no conflict.

# COMMAND ----------

from pyspark.sql import functions as F

incoming_schema = "driver_id STRING, home_zone_id INT, updated_at STRING"

incoming_df = (
    spark.createDataFrame(  # noqa: F821
        [
            ("D006", 17, "2026-03-05 12:00:00"),
            ("D006", 10, "2026-03-05 12:00:00"),
            ("D006", 8, "2026-03-05 15:00:00"),
            ("D010", 9, "2026-03-05 09:00:00"),
        ],
        schema=incoming_schema,
    )
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

incoming_df.createOrReplaceTempView("incoming_batch")

display(incoming_df.orderBy("driver_id", "updated_at", "home_zone_id"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Detect conflicting drivers
# MAGIC
# MAGIC Group by `driver_id` and `updated_at`. More than one distinct
# MAGIC `home_zone_id` at the same timestamp is a conflict.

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
# MAGIC ## Quarantine conflicting drivers and keep valid records
# MAGIC
# MAGIC Quarantine all incoming records for conflicting drivers from SCD Type 2, even if some records have different timestamps. Only non-conflicting drivers continue to Type 2 processing.

# COMMAND ----------

conflicting_drivers_df = conflicts_df.select("driver_id").distinct()

quarantined_df = incoming_df.join(
    conflicting_drivers_df,
    on="driver_id",
    how="inner",
)

(
    quarantined_df.withColumn(
        "quarantine_reason",
        F.lit("Driver has unresolved conflicting changes in the batch"),
    )
    .select("driver_id", "home_zone_id", "updated_at", "quarantine_reason")
    .write.mode("overwrite")
    .saveAsTable("rideshare_dev.processed.driver_quarantine_m13")
)

# Keep non-conflicting drivers for SCD Type 2.
valid_df = incoming_df.join(
    conflicting_drivers_df,
    on="driver_id",
    how="left_anti",
)

valid_df.createOrReplaceTempView("valid_batch")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.driver_quarantine_m13
# MAGIC ORDER BY driver_id, updated_at, home_zone_id

# COMMAND ----------

display(valid_df.orderBy("driver_id", "updated_at"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 1 — Solution: Keep the latest record
# MAGIC
# MAGIC Select the latest change per driver from `incoming_df`. A conflict at an
# MAGIC earlier timestamp does not block Type 1, but conflicting values at the
# MAGIC latest timestamp do.

# COMMAND ----------

from pyspark.sql.window import Window

latest_df = (
    incoming_df.withColumn(
        "rn",
        F.row_number().over(
            Window.partitionBy("driver_id").orderBy(F.col("updated_at").desc())
        ),
    )
    .filter(F.col("rn") == 1)
    .drop("rn")
    # Exclude a driver if the latest timestamp has different zone values.
    .join(
        conflicts_df.select("driver_id", "updated_at"),
        on=["driver_id", "updated_at"],
        how="left_anti",
    )
)

latest_df.createOrReplaceTempView("latest_batch")

display(latest_df)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 1 — `MERGE` with `latest_batch`
# MAGIC
# MAGIC Expected: D006 moves from zone 19 to zone 8; D010 moves from zone 6 to zone 9.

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
# MAGIC ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — Solution: Apply every change in order
# MAGIC
# MAGIC - **`first_change_batch`:** Selects the earliest incoming change per driver, whether the driver already exists in the target or is new. It is used to close the driver's current version, if one exists.
# MAGIC - **`ordered_versions`:** Prepares every incoming change in order. `LEAD()` determines when each version ends; the last version for each driver has no end and is marked as current.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- one row per driver: the earliest change
# MAGIC CREATE OR REPLACE TEMPORARY VIEW first_change_batch AS
# MAGIC SELECT *
# MAGIC FROM valid_batch
# MAGIC QUALIFY ROW_NUMBER() OVER (
# MAGIC   PARTITION BY driver_id ORDER BY updated_at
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
# MAGIC   lead(updated_at) OVER (
# MAGIC     PARTITION BY driver_id ORDER BY updated_at
# MAGIC   ) AS effective_end_ts,
# MAGIC   lead(updated_at) OVER (
# MAGIC     PARTITION BY driver_id ORDER BY updated_at
# MAGIC   ) IS NULL AS is_current
# MAGIC FROM valid_batch

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM ordered_versions ORDER BY driver_id, effective_start_ts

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
# MAGIC   t.is_current = false

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — insert `ordered_versions`

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC )
# MAGIC SELECT
# MAGIC   s.driver_id, s.home_zone_id, s.updated_at,
# MAGIC   s.effective_start_ts, s.effective_end_ts, s.is_current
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
# MAGIC ORDER BY driver_id, effective_start_ts

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rerun check
# MAGIC
# MAGIC Rerun only the Type 1 solution `MERGE`, the Type 2 close `MERGE`, and the
# MAGIC Type 2 insert. Do not recreate the tables or rewrite the quarantine rows.
# MAGIC Each SCD statement should change **0** rows. The target tables stay the
# MAGIC same.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - **SCD Type 1:** Use the latest unambiguous change per driver. An earlier timestamp conflict does not prevent a later unambiguous update.
# MAGIC - **SCD Type 2:** Quarantine every incoming record for a conflicting driver to avoid incomplete history. Other drivers continue through `valid_batch`.
