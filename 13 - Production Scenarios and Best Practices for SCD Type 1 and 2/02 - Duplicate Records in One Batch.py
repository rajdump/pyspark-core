# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 - Duplicate Records in One Batch
# MAGIC
# MAGIC Notebook 01 sent two different changes for D006 in one batch. This notebook
# MAGIC sends two identical rows for D006, then a later change for the same driver.
# MAGIC We will observe the original Module 12 SCD Type 1 and Type 2 logic before
# MAGIC any fix.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Observe how identical duplicate source rows behave in Type 1 and Type 2.
# MAGIC - Remove exact duplicates, then reuse Scenario 1 prep so each `MERGE` gets
# MAGIC   one source row per driver.
# MAGIC - Confirm a rerun does not change the target tables.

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
# MAGIC The batch contains two identical records for D006, then a later change for
# MAGIC the same driver. We will test how the original SCD Type 1 and Type 2 logic
# MAGIC handles them.

# COMMAND ----------

from pyspark.sql import functions as F

incoming_schema = "driver_id STRING, home_zone_id INT, updated_at STRING"

incoming_df = (
    spark.createDataFrame(  # noqa: F821
        [
            ("D006", 17, "2026-03-05 12:00:00"),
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

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC ORDER BY effective_start_ts

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — original insert
# MAGIC
# MAGIC Same insert as Module 12 step 2, on the lab columns.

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
# MAGIC ### Deduplicate the incoming batch
# MAGIC
# MAGIC `dropDuplicates()` keeps one copy of each distinct row. `incoming_batch`
# MAGIC stays unchanged for comparison. The two remaining rows match Scenario 1,
# MAGIC so the same Type 1 and Type 2 prep applies next.

# COMMAND ----------

deduplicated_df = incoming_df.dropDuplicates()
deduplicated_df.createOrReplaceTempView("deduplicated_batch")

display(deduplicated_df.orderBy("updated_at"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 1 — Solution: Keep the latest record
# MAGIC
# MAGIC Same prep as Notebook 01, on `deduplicated_df`. SCD Type 1 keeps only the
# MAGIC latest values. Select the most recent record for each driver based on
# MAGIC `updated_at`.

# COMMAND ----------

from pyspark.sql.window import Window

latest_df = (
    deduplicated_df.withColumn(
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
# MAGIC - **`first_change_batch`:** Selects the earliest incoming change per driver, whether the driver already exists in the target or is new. It is used to close the driver's current version, if one exists.
# MAGIC - **`ordered_versions`:** Prepares every incoming change in order. `LEAD()` determines when each version ends; the last version for each driver has no end and is marked as current.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- one row per driver: the earliest change
# MAGIC CREATE OR REPLACE TEMPORARY VIEW first_change_batch AS
# MAGIC SELECT *
# MAGIC FROM deduplicated_batch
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
# MAGIC FROM deduplicated_batch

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
# MAGIC - **Remove exact duplicates before SCD processing.** Use `dropDuplicates()`
# MAGIC   to remove repeated records while preserving distinct changes for the same
# MAGIC   driver.
