# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 - Multiple Records for the Same Driver in One Batch
# MAGIC
# MAGIC In Lesson 01, we processed one incoming record per driver using a single `MERGE` for SCD Type 2.
# MAGIC In this notebook, we process multiple changes and duplicate records for the same driver using SCD Type 2.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Remove exact duplicate records from the incoming batch.
# MAGIC - Use `LAG` to identify actual changes and `LEAD` to calculate version boundaries for SCD Type 2.
# MAGIC - Close existing versions and insert new versions using a single `MERGE`.
# MAGIC - Verify that rerunning the same batch does not update or insert any records.
# MAGIC
# MAGIC In this lab, we track changes only to `home_zone_id`.
# MAGIC
# MAGIC Running this notebook recreates the Module 13 SCD Type 2 lab table.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- updated_at and the effective timestamps are UTC
# MAGIC SET TIME ZONE 'UTC'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the target table
# MAGIC
# MAGIC Create the SCD Type 2 target table and insert the initial records for D006 (zone 19) and D010 (zone 6).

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
# MAGIC
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd2_m13;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Incoming batch
# MAGIC
# MAGIC - **D006:** Home zone changes from 19 to 17 at 10:00 and from 17 to 10 at 12:00. The batch also contains an exact duplicate of the 10:00 record and an unchanged zone 17 record at 11:00.
# MAGIC - **D011:** New driver in zone 16 at 08:00, changing to zone 20 at 14:00.
# MAGIC - **D010:** No incoming record.

# COMMAND ----------

from pyspark.sql import functions as F

incoming_df = (
    spark.createDataFrame(  # noqa: F821
        [
            ("D006", 17, "2026-03-05 10:00:00"),
            ("D006", 17, "2026-03-05 10:00:00"),
            ("D006", 17, "2026-03-05 11:00:00"),
            ("D006", 10, "2026-03-05 12:00:00"),
            ("D011", 16, "2026-03-05 08:00:00"),
            ("D011", 20, "2026-03-05 14:00:00"),
        ],
        schema="driver_id STRING, home_zone_id INT, updated_at STRING",
    )
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

incoming_df.createOrReplaceTempView("incoming_batch")
display(incoming_df.orderBy("driver_id", "updated_at"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remove exact duplicates
# MAGIC
# MAGIC Expected: 5 records after removing D006's duplicate at 10:00.
# MAGIC
# MAGIC After removing exact duplicates, this batch contains only one record
# MAGIC per driver for each `updated_at`. We handle timestamp conflicts in
# MAGIC Lesson 03.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW deduplicated_batch AS
# MAGIC SELECT DISTINCT driver_id, home_zone_id, updated_at
# MAGIC FROM incoming_batch;
# MAGIC
# MAGIC /*
# MAGIC PySpark API dropDuplicates:
# MAGIC
# MAGIC spark.table("incoming_batch") \
# MAGIC     .select("driver_id", "home_zone_id", "updated_at") \
# MAGIC     .dropDuplicates() \
# MAGIC     .createOrReplaceTempView("deduplicated_batch")
# MAGIC */

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM deduplicated_batch ORDER BY driver_id, updated_at

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2
# MAGIC
# MAGIC ### Select new drivers and records newer than the current version
# MAGIC
# MAGIC Unlike Lesson 01, we do not compare the incoming home zone with the
# MAGIC current target home zone at this stage because the same driver may
# MAGIC have multiple home zone changes within a single batch.
# MAGIC
# MAGIC Here we retain all records for new drivers and only records with an
# MAGIC `updated_at` newer than the current target version for existing drivers.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW eligible_batch AS
# MAGIC SELECT
# MAGIC   s.driver_id,
# MAGIC   t.driver_id IS NOT NULL AS existing_driver,
# MAGIC   s.updated_at AS incoming_updated_at,
# MAGIC   s.home_zone_id AS incoming_home_zone_id,
# MAGIC   t.home_zone_id AS current_home_zone_id
# MAGIC FROM deduplicated_batch AS s
# MAGIC LEFT JOIN rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC   ON s.driver_id = t.driver_id AND t.is_current
# MAGIC -- new driver, or newer than the current version
# MAGIC WHERE t.driver_id IS NULL OR s.updated_at > t.updated_at 

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM eligible_batch ORDER BY driver_id, incoming_updated_at

# COMMAND ----------

# MAGIC %md
# MAGIC ### Identify new versions for new and existing drivers
# MAGIC
# MAGIC - **New drivers:** Retain the first incoming record to create the initial
# MAGIC   version. Retain subsequent records only when the home zone changes.
# MAGIC - **Existing drivers:** Retain only records where the home zone changes.
# MAGIC
# MAGIC Use `ROW_NUMBER` to identify the first incoming record of each driver
# MAGIC and `LAG` to identify the previous home zone for change detection.
# MAGIC
# MAGIC Expected: 4 records. D006's unchanged zone 17 record at 11:00 is excluded.

# COMMAND ----------

# MAGIC %sql 
# MAGIC SELECT *,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC       PARTITION BY driver_id ORDER BY incoming_updated_at
# MAGIC     ) AS row_num,
# MAGIC     -- previous incoming zone; for the first record, the current target zone
# MAGIC     LAG(incoming_home_zone_id, 1, current_home_zone_id) OVER (
# MAGIC       PARTITION BY driver_id ORDER BY incoming_updated_at
# MAGIC     ) AS previous_home_zone_id
# MAGIC FROM eligible_batch
# MAGIC ORDER BY driver_id, incoming_updated_at

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW changed_batch AS
# MAGIC WITH ordered_batch AS (
# MAGIC   SELECT *,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC       PARTITION BY driver_id ORDER BY incoming_updated_at
# MAGIC     ) AS row_num,
# MAGIC     -- previous incoming zone; for the first record, the current target zone
# MAGIC     LAG(incoming_home_zone_id, 1, current_home_zone_id) OVER (
# MAGIC       PARTITION BY driver_id ORDER BY incoming_updated_at
# MAGIC     ) AS previous_home_zone_id
# MAGIC   FROM eligible_batch
# MAGIC )
# MAGIC SELECT driver_id, existing_driver, incoming_home_zone_id,previous_home_zone_id, incoming_updated_at
# MAGIC FROM ordered_batch
# MAGIC -- Retain the first incoming record of each new driver to create its initial version.
# MAGIC WHERE (row_num = 1 AND NOT existing_driver)
# MAGIC -- Retain records where the incoming home zone differs from the previous home zone for both existing and new drivers.
# MAGIC    OR incoming_home_zone_id IS DISTINCT FROM previous_home_zone_id

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM changed_batch ORDER BY driver_id, incoming_updated_at

# COMMAND ----------

# MAGIC %md
# MAGIC ### Calculate version boundaries
# MAGIC
# MAGIC The `changed_batch` contains only records that require new versions.
# MAGIC Before inserting these versions into the target table:
# MAGIC
# MAGIC - Use `ROW_NUMBER` to identify the first new version of each driver.
# MAGIC   For existing drivers, its `incoming_updated_at` is used to close
# MAGIC   the current target version.
# MAGIC - Use `LEAD` to retrieve the next version's `incoming_updated_at`
# MAGIC   as the effective end timestamp of each new version.
# MAGIC
# MAGIC The last version of each driver has no subsequent version, so its
# MAGIC `effective_end_ts` is NULL.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW ordered_versions AS
# MAGIC SELECT *,
# MAGIC   ROW_NUMBER() OVER (
# MAGIC     PARTITION BY driver_id ORDER BY incoming_updated_at
# MAGIC   ) AS version_num,
# MAGIC   LEAD(incoming_updated_at) OVER (
# MAGIC     PARTITION BY driver_id ORDER BY incoming_updated_at
# MAGIC   ) AS effective_end_ts
# MAGIC FROM changed_batch

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT driver_id, existing_driver, incoming_home_zone_id,previous_home_zone_id, incoming_updated_at,
# MAGIC        version_num, effective_end_ts
# MAGIC FROM ordered_versions
# MAGIC ORDER BY driver_id, incoming_updated_at

# COMMAND ----------

# MAGIC %md
# MAGIC ### Prepare the MERGE source
# MAGIC
# MAGIC - Close rows: select the first changed record for each existing driver and use `driver_id` as `merge_key`.
# MAGIC - Insert rows: select all records from `ordered_versions` and set `merge_key` to NULL.
# MAGIC
# MAGIC Expected: one close row for D006 and four insert rows for D006 and D011.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW staged_scd2 AS
# MAGIC -- close rows: the first change of each existing driver closes its current version
# MAGIC -- (the MERGE uses incoming_updated_at as the end; effective_end_ts is not needed)
# MAGIC SELECT driver_id AS merge_key, driver_id,version_num, incoming_home_zone_id,previous_home_zone_id, incoming_updated_at,effective_end_ts
# MAGIC FROM ordered_versions
# MAGIC WHERE existing_driver AND version_num = 1
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- insert rows: every change, with its calculated end; NULL key never matches
# MAGIC SELECT CAST(NULL AS STRING) AS merge_key, driver_id,version_num, incoming_home_zone_id,previous_home_zone_id,
# MAGIC        incoming_updated_at, effective_end_ts
# MAGIC FROM ordered_versions

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM staged_scd2
# MAGIC ORDER BY merge_key NULLS LAST, driver_id, incoming_updated_at

# COMMAND ----------

# MAGIC %md
# MAGIC ### Close and insert versions with one MERGE
# MAGIC
# MAGIC Close D006's existing version and insert both historical and current versions using the calculated effective end timestamps.
# MAGIC
# MAGIC Expected: 1 row updated and 4 rows inserted.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC USING staged_scd2 AS s
# MAGIC ON t.driver_id = s.merge_key AND t.is_current
# MAGIC -- close row: end the current version where the first new version starts
# MAGIC WHEN MATCHED THEN UPDATE SET
# MAGIC   t.effective_end_ts = s.incoming_updated_at,
# MAGIC   t.is_current = false
# MAGIC -- insert row: add each new version; only the last one has no end and is current
# MAGIC WHEN NOT MATCHED AND s.merge_key IS NULL THEN INSERT (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.incoming_home_zone_id, s.incoming_updated_at,
# MAGIC   s.incoming_updated_at, s.effective_end_ts, s.effective_end_ts IS NULL
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify the target table
# MAGIC
# MAGIC Expected: 6 versions (3 current and 3 historical). D006 has three versions, D011 has two, and D010 remains unchanged.
# MAGIC
# MAGIC Verify that each driver has exactly one current version.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC ORDER BY driver_id, effective_start_ts

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Expected: no rows (each driver has exactly one current version).
# MAGIC SELECT driver_id, count_if(is_current) AS current_versions
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC GROUP BY driver_id
# MAGIC HAVING count_if(is_current) <> 1

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rerun check
# MAGIC
# MAGIC The temporary views store query definitions, not query results. On the rerun, `eligible_batch` compares the incoming records with the updated Type 2 target.
# MAGIC
# MAGIC No incoming record is newer than its driver's current version, so `staged_scd2` is empty.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Expected: 0
# MAGIC SELECT COUNT(*) AS staged_rows FROM staged_scd2

# COMMAND ----------

# MAGIC %md
# MAGIC Run the `MERGE` cell again without recreating the target table and repeat the target checks.
# MAGIC
# MAGIC Expected: 0 rows updated and 0 rows inserted.
# MAGIC The target table still contains 6 versions.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - Remove exact duplicates before processing incoming records.
# MAGIC - Detect consecutive home zone changes using `LAG`.
# MAGIC - Calculate version boundaries only after removing unchanged records.
# MAGIC - Prepare one close row per changed existing driver and one insert
# MAGIC   row per new version.
# MAGIC - Close existing versions and insert new versions using a single `MERGE`.
# MAGIC
# MAGIC **Next:** `03 - Handling Data Quality Issues with Quarantine`