# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 - Handling Data Quality Issues with Quarantine
# MAGIC
# MAGIC In this notebook, we validate incoming records before applying the SCD Type 2 implementation from Lesson 02.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Validate required source values.
# MAGIC - Detect late-arriving records and conflicting timestamps.
# MAGIC - Quarantine affected records and process valid records.
# MAGIC
# MAGIC In this lab, changes to `home_zone_id` must have a newer `updated_at`. NULL home zones are allowed. Running this notebook recreates the Module 13 target and replaces the lab quarantine snapshot.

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
# MAGIC - **D006:** Two conflicting records at 12:00 and a later record at 15:00.
# MAGIC - **D010:** One late record and a newer change with an exact duplicate.
# MAGIC - **D012:** One missing timestamp and one valid timestamp.
# MAGIC - Two records with a missing or blank `driver_id`.

# COMMAND ----------

from pyspark.sql import functions as F

incoming_df = (
    spark.createDataFrame(  # noqa: F821
        [
            ('D006', 17, '2026-03-05 12:00:00'),
            ('D006', 10, '2026-03-05 12:00:00'),
            ('D006', 8, '2026-03-05 15:00:00'),
            ('D010', 5, '2026-02-19 09:00:00'),
            ('D010', 9, '2026-03-05 09:00:00'),
            ('D010', 9, '2026-03-05 09:00:00'),
            (None, 12, '2026-03-05 10:00:00'),
            ('   ', 14, '2026-03-05 11:00:00'),
            ('D012', 11, None),
            ('D012', 15, '2026-03-05 15:00:00'),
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
# MAGIC Expected: 9 records.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW deduplicated_batch AS
# MAGIC SELECT DISTINCT driver_id, home_zone_id, updated_at
# MAGIC FROM incoming_batch

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate required fields
# MAGIC
# MAGIC - Missing or blank `driver_id`: quarantine the individual record.
# MAGIC - Missing `updated_at`: quarantine every record for that driver.
# MAGIC
# MAGIC Expected: 4 invalid records.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW missing_driver_records AS
# MAGIC SELECT driver_id, home_zone_id, updated_at,
# MAGIC        'Missing or blank driver_id' AS quarantine_reason
# MAGIC FROM deduplicated_batch
# MAGIC WHERE driver_id IS NULL OR TRIM(driver_id) = '';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW missing_timestamp_drivers AS
# MAGIC SELECT DISTINCT driver_id
# MAGIC FROM deduplicated_batch
# MAGIC WHERE driver_id IS NOT NULL AND TRIM(driver_id) <> ''
# MAGIC   AND updated_at IS NULL;
# MAGIC
# MAGIC CREATE OR REPLACE TEMPORARY VIEW missing_timestamp_records AS
# MAGIC SELECT s.driver_id, s.home_zone_id, s.updated_at,
# MAGIC        'Driver has a missing updated_at' AS quarantine_reason
# MAGIC FROM deduplicated_batch AS s
# MAGIC LEFT SEMI JOIN missing_timestamp_drivers AS d ON s.driver_id = d.driver_id;
# MAGIC
# MAGIC CREATE OR REPLACE TEMPORARY VIEW validated_batch AS
# MAGIC SELECT s.*
# MAGIC FROM deduplicated_batch AS s
# MAGIC LEFT ANTI JOIN missing_timestamp_drivers AS d ON s.driver_id = d.driver_id
# MAGIC WHERE s.driver_id IS NOT NULL AND TRIM(s.driver_id) <> '';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM missing_driver_records
# MAGIC UNION ALL
# MAGIC SELECT * FROM missing_timestamp_records
# MAGIC ORDER BY quarantine_reason, driver_id, updated_at

# COMMAND ----------

# MAGIC %md
# MAGIC ## Detect late-arriving records
# MAGIC
# MAGIC Quarantine records older than the driver's current target version. Newer records can continue.
# MAGIC
# MAGIC Expected: D010 zone 5 (February 19).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW late_records AS
# MAGIC SELECT s.driver_id, s.home_zone_id, s.updated_at,
# MAGIC        'Late-arriving record' AS quarantine_reason
# MAGIC FROM validated_batch AS s
# MAGIC INNER JOIN rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC   ON s.driver_id = t.driver_id AND t.is_current
# MAGIC WHERE s.updated_at < t.updated_at;
# MAGIC
# MAGIC CREATE OR REPLACE TEMPORARY VIEW on_time_batch AS
# MAGIC SELECT s.*
# MAGIC FROM validated_batch AS s
# MAGIC LEFT ANTI JOIN late_records AS l
# MAGIC   ON s.driver_id = l.driver_id AND s.updated_at = l.updated_at;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM late_records ORDER BY driver_id, updated_at

# COMMAND ----------

# MAGIC %md
# MAGIC ## Detect conflicting timestamps
# MAGIC
# MAGIC After exact deduplication, multiple records for the same driver and timestamp indicate different home zones. Quarantine all remaining incoming records for that driver.
# MAGIC
# MAGIC Expected: D006 has a conflict at 12:00; all 3 D006 records are held.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW conflicting_timestamps AS
# MAGIC SELECT driver_id, updated_at, COUNT(*) AS record_count
# MAGIC FROM on_time_batch
# MAGIC GROUP BY driver_id, updated_at
# MAGIC HAVING COUNT(*) > 1

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM conflicting_timestamps ORDER BY driver_id, updated_at

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW conflicting_records AS
# MAGIC SELECT s.driver_id, s.home_zone_id, s.updated_at,
# MAGIC        'Driver has unresolved conflicting changes in the batch' AS quarantine_reason
# MAGIC FROM on_time_batch AS s
# MAGIC LEFT SEMI JOIN conflicting_timestamps AS c ON s.driver_id = c.driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write quarantined records and select valid records
# MAGIC
# MAGIC Expected: 8 quarantined records with 4 reasons, and 1 valid record (D010 zone 9).
# MAGIC
# MAGIC The quarantine table is a snapshot of this lab batch.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE rideshare_dev.processed.driver_quarantine_m13
# MAGIC USING DELTA AS
# MAGIC SELECT * FROM missing_driver_records
# MAGIC UNION ALL
# MAGIC SELECT * FROM missing_timestamp_records
# MAGIC UNION ALL
# MAGIC SELECT * FROM late_records
# MAGIC UNION ALL
# MAGIC SELECT * FROM conflicting_records

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.driver_quarantine_m13
# MAGIC ORDER BY quarantine_reason, driver_id, updated_at, home_zone_id

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW valid_batch AS
# MAGIC SELECT s.*
# MAGIC FROM on_time_batch AS s
# MAGIC LEFT ANTI JOIN conflicting_timestamps AS c ON s.driver_id = c.driver_id

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM valid_batch ORDER BY driver_id, updated_at

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare the MERGE source
# MAGIC
# MAGIC Reuse Lesson 02's implementation with `valid_batch` as the input.
# MAGIC
# MAGIC Expected: 1 close row and 1 insert row.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW eligible_batch AS
# MAGIC SELECT
# MAGIC   s.driver_id,
# MAGIC   t.driver_id IS NOT NULL AS existing_driver,
# MAGIC   s.updated_at AS incoming_updated_at,
# MAGIC   s.home_zone_id AS incoming_home_zone_id,
# MAGIC   t.home_zone_id AS current_home_zone_id
# MAGIC FROM valid_batch AS s
# MAGIC LEFT JOIN rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC   ON s.driver_id = t.driver_id AND t.is_current
# MAGIC -- new driver, or newer than the current version
# MAGIC WHERE t.driver_id IS NULL OR s.updated_at > t.updated_at;
# MAGIC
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
# MAGIC    OR incoming_home_zone_id IS DISTINCT FROM previous_home_zone_id;
# MAGIC
# MAGIC CREATE OR REPLACE TEMPORARY VIEW ordered_versions AS
# MAGIC SELECT *,
# MAGIC   ROW_NUMBER() OVER (
# MAGIC     PARTITION BY driver_id ORDER BY incoming_updated_at
# MAGIC   ) AS version_num,
# MAGIC   LEAD(incoming_updated_at) OVER (
# MAGIC     PARTITION BY driver_id ORDER BY incoming_updated_at
# MAGIC   ) AS effective_end_ts
# MAGIC FROM changed_batch;
# MAGIC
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
# MAGIC FROM ordered_versions;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Close and insert versions with one MERGE
# MAGIC
# MAGIC Expected: 1 row updated and 1 row inserted.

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
# MAGIC ## Verify the target table
# MAGIC
# MAGIC Expected: D006 remains in zone 19. D010 zone 6 is historical and zone 9 is current.
# MAGIC
# MAGIC The target contains 3 versions: 2 current and 1 historical.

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
# MAGIC Expected: 0 staged rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Expected: 0
# MAGIC SELECT COUNT(*) AS staged_rows FROM staged_scd2

# COMMAND ----------

# MAGIC %md
# MAGIC Run only the MERGE cell again without resetting the target or rewriting quarantine.
# MAGIC
# MAGIC Expected: 0 rows updated and 0 rows inserted. The target still contains 3 versions and the quarantine snapshot still contains 8 records.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - Missing timestamps and unresolved in-batch timestamp conflicts block the affected driver's remaining records.
# MAGIC - Late-arriving records are quarantined individually; newer records can continue.
# MAGIC - Process valid records using the existing SCD Type 2 implementation.
# MAGIC
# MAGIC **Next:** `04 - Resolving Timestamp Conflicts with Event Sequence`
