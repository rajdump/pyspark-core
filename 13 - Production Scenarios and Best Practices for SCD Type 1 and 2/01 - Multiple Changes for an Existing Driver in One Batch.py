# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - Multiple Changes for an Existing Driver in One Batch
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
# MAGIC - Reproduce the multiple-source-match error in SCD Type 1 and Type 2.
# MAGIC - Use `ROW_NUMBER()` to select the latest change for Type 1.
# MAGIC - Use `ROW_NUMBER()` and `LEAD()` to preserve multiple changes in Type 2.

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

incoming_schema = "driver_id STRING, home_zone_id INT, updated_at STRING"

incoming_df = (
    spark.createDataFrame(  # noqa: F821
        [
            ("D006", 17, "2026-03-05 12:00:00"),
            ("D006", 10, "2026-03-05 20:00:00"),
        ],
        schema=incoming_schema,
    )
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

incoming_df.createOrReplaceTempView("incoming_batch")

display(incoming_df.orderBy("updated_at"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 1 — original `MERGE`
# MAGIC
# MAGIC Same match and `updated_at` rule as Module 12, on the three lab columns.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd1_m13 AS t
# MAGIC USING incoming_batch AS s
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
# MAGIC ### SCD Type 2 — original close `MERGE`
# MAGIC
# MAGIC Same match and change check as Module 12 step 1, on the lab columns. The
# MAGIC end time is `s.updated_at` because this table uses timestamps.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC USING incoming_batch AS s
# MAGIC ON t.driver_id = s.driver_id AND t.is_current
# MAGIC -- IS DISTINCT FROM: like <>, but a change to or from NULL also counts
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at AND (
# MAGIC   s.home_zone_id IS DISTINCT FROM t.home_zone_id
# MAGIC ) THEN UPDATE SET
# MAGIC   t.effective_end_ts = s.updated_at,
# MAGIC   t.is_current = false

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — original insert
# MAGIC
# MAGIC The Type 2 `MERGE` failed, leaving D006's existing row current. The
# MAGIC following `INSERT` will not insert any records because a current row
# MAGIC already exists for D006.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC )
# MAGIC SELECT
# MAGIC   s.driver_id, s.home_zone_id, s.updated_at,
# MAGIC   s.updated_at, NULL, true
# MAGIC FROM incoming_batch AS s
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
# MAGIC ### SCD Type 1 — Solution: Keep the latest record
# MAGIC
# MAGIC SCD Type 1 keeps only the latest values. Before running `MERGE`, select the
# MAGIC most recent record for each driver based on `updated_at`.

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
)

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
# MAGIC Type 2 must keep every change. Close the current row with the earliest
# MAGIC incoming change, then insert every incoming row as a version. Use
# MAGIC `LEAD()` for each version's end time and current flag.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- one source row per driver so the close MERGE can match the current row
# MAGIC CREATE OR REPLACE TEMPORARY VIEW first_change_batch AS
# MAGIC SELECT *
# MAGIC FROM incoming_batch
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
# MAGIC FROM incoming_batch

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
# MAGIC Rerun the Type 1 solution `MERGE`, the Type 2 close `MERGE`, and the Type 2
# MAGIC insert. Each should change **0** rows. The target tables stay the same.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - **SCD Type 1:** When a batch contains multiple changes for the same
# MAGIC   driver, select the record with the latest `updated_at` before running
# MAGIC   `MERGE`. Type 1 keeps only the latest values.
# MAGIC - **SCD Type 2:** Use the earliest incoming change to close the existing
# MAGIC   current version. Use `LEAD()` to calculate when each new version ends,
# MAGIC   then insert all incoming versions. Only the latest version is marked
# MAGIC   as current.
# MAGIC - **Why preparation matters:** The original `MERGE` fails because multiple
# MAGIC   incoming records attempt to update the same target row. Preparing the
# MAGIC   source ensures each `MERGE` receives only one record per driver.
