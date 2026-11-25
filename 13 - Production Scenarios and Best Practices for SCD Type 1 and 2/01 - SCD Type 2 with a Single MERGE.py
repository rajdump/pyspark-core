# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - SCD Type 2 with a Single MERGE
# MAGIC
# MAGIC In Module 12, we used a `MERGE` followed by an `INSERT` to maintain SCD Type 2 history.
# MAGIC
# MAGIC In this notebook, we close existing versions and insert new versions using a single `MERGE`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Implement SCD Type 2 using a single `MERGE`.
# MAGIC - Create new versions only when tracked attributes change or new drivers arrive.
# MAGIC - Ensure rerunning the same batch does not create duplicate versions.
# MAGIC
# MAGIC Running this notebook recreates only the Module 13 SCD Type 2 lab table.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- updated_at and the effective timestamps are UTC
# MAGIC SET TIME ZONE 'UTC'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the target table
# MAGIC
# MAGIC Seed D006 and D010 with their existing home zones.

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd2_m13;
# MAGIC
# MAGIC CREATE TABLE rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   -- surrogate key: one value per version (driver_id repeats)
# MAGIC   driver_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC   driver_id STRING,
# MAGIC   home_zone_id INT,
# MAGIC   updated_at TIMESTAMP,
# MAGIC   -- valid from start up to, not including, end
# MAGIC   effective_start_ts TIMESTAMP,
# MAGIC   effective_end_ts TIMESTAMP,
# MAGIC   is_current BOOLEAN
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC ) VALUES
# MAGIC   ('D006', 19, TIMESTAMP '2026-02-12 09:00:00',
# MAGIC     TIMESTAMP '2026-02-12 09:00:00', NULL, true),
# MAGIC   ('D010', 6, TIMESTAMP '2026-02-20 09:00:00',
# MAGIC     TIMESTAMP '2026-02-20 09:00:00', NULL, true);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC ORDER BY driver_id, effective_start_ts

# COMMAND ----------

# MAGIC %md
# MAGIC ## Incoming batch
# MAGIC
# MAGIC - **D006:** Home zone changes from 19 to 17.
# MAGIC - **D010:** Home zone remains 6, but `updated_at` is newer.
# MAGIC - **D011:** New driver with home zone 16.
# MAGIC
# MAGIC In this lab, we track only changes to `home_zone_id`.

# COMMAND ----------

from pyspark.sql import functions as F

incoming_df = (
    spark.createDataFrame(  # noqa: F821
        [
            ("D006", 17, "2026-03-05 12:00:00"),
            ("D010", 6, "2026-03-05 09:00:00"),
            ("D011", 16, "2026-03-05 08:00:00"),
        ],
        schema="driver_id STRING, home_zone_id INT, updated_at STRING",
    )
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

incoming_df.createOrReplaceTempView("incoming_batch")
display(incoming_df.orderBy("driver_id"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Identify new drivers and newer incoming records
# MAGIC
# MAGIC Match incoming records with current target versions. Keep new drivers and records with a newer `updated_at`.
# MAGIC
# MAGIC Expected: D006, D010 and D011.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   s.driver_id,
# MAGIC   t.driver_id IS NOT NULL AS existing_driver,
# MAGIC   s.home_zone_id AS incoming_home_zone_id,
# MAGIC   t.home_zone_id AS current_home_zone_id,
# MAGIC   s.updated_at AS incoming_updated_at
# MAGIC FROM incoming_batch AS s
# MAGIC LEFT JOIN rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC   ON s.driver_id = t.driver_id AND t.is_current
# MAGIC WHERE t.driver_id IS NULL OR s.updated_at > t.updated_at

# COMMAND ----------

# MAGIC %md
# MAGIC ## Identify changes to the tracked column
# MAGIC
# MAGIC Keep new drivers and newer records whose home zone has changed.
# MAGIC
# MAGIC Expected: D006 and D011.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW changed_batch AS
# MAGIC SELECT
# MAGIC   s.driver_id,
# MAGIC   t.driver_id IS NOT NULL AS existing_driver,
# MAGIC   s.updated_at AS incoming_updated_at,
# MAGIC   s.home_zone_id AS incoming_home_zone_id,
# MAGIC   t.home_zone_id AS current_home_zone_id
# MAGIC FROM incoming_batch AS s
# MAGIC LEFT JOIN rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC   ON s.driver_id = t.driver_id AND t.is_current
# MAGIC WHERE t.driver_id IS NULL
# MAGIC    OR (s.updated_at > t.updated_at
# MAGIC        AND s.home_zone_id IS DISTINCT FROM t.home_zone_id)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM changed_batch ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare the MERGE source
# MAGIC
# MAGIC - **Close rows:** Set `merge_key` to `driver_id` to match and close existing current versions.
# MAGIC - **Insert rows:** Set `merge_key` to `NULL` to insert new versions for existing drivers and first versions for new drivers.
# MAGIC
# MAGIC Expected: one close row for D006 and two insert rows for D006 and D011.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW staged_scd2 AS
# MAGIC -- close rows: match the current version
# MAGIC SELECT driver_id AS merge_key, driver_id, incoming_home_zone_id, incoming_updated_at
# MAGIC FROM changed_batch
# MAGIC WHERE existing_driver
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- insert rows: NULL key never matches
# MAGIC SELECT CAST(NULL AS STRING) AS merge_key, driver_id, incoming_home_zone_id, incoming_updated_at
# MAGIC FROM changed_batch

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM staged_scd2
# MAGIC ORDER BY merge_key NULLS LAST, driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Close and insert versions with one MERGE
# MAGIC
# MAGIC Expected: 1 row updated and 2 rows inserted.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC USING staged_scd2 AS s
# MAGIC ON t.driver_id = s.merge_key AND t.is_current
# MAGIC -- close row: end the current version where the new one starts
# MAGIC WHEN MATCHED THEN UPDATE SET
# MAGIC   t.effective_end_ts = s.incoming_updated_at,
# MAGIC   t.is_current = false
# MAGIC -- insert row: add the new version (a close row is never inserted)
# MAGIC WHEN NOT MATCHED AND s.merge_key IS NULL THEN INSERT (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.incoming_home_zone_id, s.incoming_updated_at,
# MAGIC   s.incoming_updated_at, NULL, true
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify the target table
# MAGIC
# MAGIC Expected results:
# MAGIC
# MAGIC - D006: Zone 19 is historical and zone 17 is current.
# MAGIC - D010: Zone 6 remains unchanged.
# MAGIC - D011: First version is inserted with zone 16.
# MAGIC
# MAGIC The target contains 4 versions: 3 current and 1 historical.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC ORDER BY driver_id, effective_start_ts

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Expected: no rows (every driver has exactly one current version).
# MAGIC SELECT driver_id, count_if(is_current) AS current_versions
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC GROUP BY driver_id
# MAGIC HAVING count_if(is_current) <> 1

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rerun check
# MAGIC
# MAGIC Temporary views do not store query results. When queried again, they read the updated target table.
# MAGIC
# MAGIC - D006 and D011 already have current versions with the same `updated_at` as their incoming records.
# MAGIC - D010 has no change in `home_zone_id`.
# MAGIC
# MAGIC The MERGE source is now empty.
# MAGIC
# MAGIC Expected: 0 staged rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Expected: 0
# MAGIC SELECT COUNT(*) AS staged_rows FROM staged_scd2

# COMMAND ----------

# MAGIC %md
# MAGIC Run the `MERGE` cell again without resetting the target.
# MAGIC
# MAGIC Expected: 0 rows updated and 0 rows inserted.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - A single `MERGE` closes existing versions and inserts new versions in the same transaction.
# MAGIC - The `merge_key` determines whether a source record matches the current target version or is inserted as a new version.
# MAGIC - Filtering unchanged and already-processed records prevents unnecessary and duplicate versions.
# MAGIC
# MAGIC **Next:** `02 - Multiple Records for the Same Driver in One Batch`
