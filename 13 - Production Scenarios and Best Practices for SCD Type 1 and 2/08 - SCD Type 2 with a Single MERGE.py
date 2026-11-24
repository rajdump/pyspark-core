# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 08 - SCD Type 2 with a Single MERGE
# MAGIC
# MAGIC Notebooks 01–07 load SCD Type 2 with two statements: a close `MERGE`, then an `INSERT`. Each statement is its own transaction, so if the `INSERT` fails, a driver can be left with no current version until the batch is rerun.
# MAGIC
# MAGIC This notebook keeps the Notebook 07 pipeline and replaces those two Type 2 statements with one `MERGE`. The close and the insert then commit together.
# MAGIC
# MAGIC It also tracks a second column, `vehicle_model`, quarantines a missing `home_zone_id`, and skips incoming rows that change nothing, so they cannot block a later change.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Quarantine a record with a missing `home_zone_id`.
# MAGIC - Skip incoming records with no real change by comparing a hash of the tracked columns.
# MAGIC - Build a `MERGE` source with a `merge_key` for close and insert rows.
# MAGIC - Close current versions and insert new versions with one atomic `MERGE`.
# MAGIC - Check that every driver has exactly one current version, and that a rerun changes nothing.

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
# MAGIC Drop and recreate the two `_m13` lab tables, then seed one current Type 2 row
# MAGIC for D006 and D010.

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd2_m13;
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.driver_quarantine_m13;
# MAGIC
# MAGIC CREATE TABLE rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   -- surrogate key: one value per version (driver_id repeats)
# MAGIC   driver_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC   driver_id STRING,
# MAGIC   home_zone_id INT,
# MAGIC   vehicle_model STRING,
# MAGIC   updated_at TIMESTAMP,
# MAGIC   -- valid from the start up to, not including, the end (same-day versions keep the time)
# MAGIC   effective_start_ts TIMESTAMP,
# MAGIC   effective_end_ts TIMESTAMP,
# MAGIC   is_current BOOLEAN
# MAGIC );
# MAGIC
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   driver_id, home_zone_id, vehicle_model, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC ) VALUES
# MAGIC   (
# MAGIC     'D006', 19, 'Maruti Swift', TIMESTAMP '2026-02-12 09:00:00',
# MAGIC     TIMESTAMP '2026-02-12 09:00:00', NULL, true
# MAGIC   ),
# MAGIC   (
# MAGIC     'D010', 6, 'Maruti Ertiga', TIMESTAMP '2026-02-20 09:00:00',
# MAGIC     TIMESTAMP '2026-02-20 09:00:00', NULL, true
# MAGIC   );
# MAGIC
# MAGIC CREATE TABLE rideshare_dev.processed.driver_quarantine_m13 (
# MAGIC   driver_id STRING,
# MAGIC   home_zone_id INT,
# MAGIC   vehicle_model STRING,
# MAGIC   updated_at TIMESTAMP,
# MAGIC   quarantine_reason STRING
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC ORDER BY driver_id, effective_start_ts

# COMMAND ----------

# MAGIC %md
# MAGIC ## Incoming batch — 14 records
# MAGIC
# MAGIC The 9 records from Notebook 07, plus:
# MAGIC
# MAGIC - **D011 (2 rows, new driver):** Zone 4 at 09:00, then zone 7 at 18:00 on March 5.
# MAGIC - **D010 (1 row):** Zone 6, Maruti Ertiga, dated March 4. Same values as D010's current version.
# MAGIC - **D013 (2 rows, new driver):** No `home_zone_id` at 10:00, then zone 3 at 14:00 on March 5.
# MAGIC
# MAGIC Each driver keeps the same `vehicle_model` in every record.

# COMMAND ----------

from pyspark.sql import functions as F

incoming_schema = (
    "driver_id STRING, home_zone_id INT, vehicle_model STRING, updated_at STRING"
)

incoming_df = (
    spark.createDataFrame(  # noqa: F821
        [
            ("D006", 17, "Maruti Swift", "2026-03-05 12:00:00"),
            ("D006", 10, "Maruti Swift", "2026-03-05 12:00:00"),
            ("D006", 8, "Maruti Swift", "2026-03-05 15:00:00"),
            ("D010", 9, "Maruti Ertiga", "2026-03-05 09:00:00"),
            (None, 12, "Toyota Etios", "2026-03-05 10:00:00"),
            ("   ", 14, "Toyota Etios", "2026-03-05 11:00:00"),
            ("D012", 11, "Tata Nexon", None),
            ("D012", 15, "Tata Nexon", "2026-03-05 15:00:00"),
            ("D010", 5, "Maruti Ertiga", "2026-02-19 09:00:00"),
            ("D011", 4, "Hyundai Aura", "2026-03-05 09:00:00"),
            ("D011", 7, "Hyundai Aura", "2026-03-05 18:00:00"),
            ("D010", 6, "Maruti Ertiga", "2026-03-04 09:00:00"),
            ("D013", None, "Kia Carens", "2026-03-05 10:00:00"),
            ("D013", 3, "Kia Carens", "2026-03-05 14:00:00"),
        ],
        schema=incoming_schema,
    )
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

incoming_df.createOrReplaceTempView("incoming_batch")

display(incoming_df.orderBy("driver_id", "updated_at", "home_zone_id"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remove exact duplicates
# MAGIC
# MAGIC Same step as Notebook 02. `dropDuplicates()` removes identical rows only; conflicting values at the same timestamp are still handled by conflict detection. This batch has no exact duplicates, so 14 records remain.

# COMMAND ----------

incoming_df = incoming_df.dropDuplicates()
incoming_df.createOrReplaceTempView("incoming_batch")

print(incoming_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Detect late-arriving records
# MAGIC
# MAGIC Compare each incoming record's `updated_at` with the matching driver's current SCD Type 2 `updated_at`.
# MAGIC
# MAGIC If the incoming timestamp is older, classify that record as late-arriving.
# MAGIC
# MAGIC For D010:
# MAGIC
# MAGIC - **Zone 5 — February 19:** Older than the target's February 20 timestamp. Quarantine.
# MAGIC - **Zone 6 — March 4 and zone 9 — March 5:** Newer than the target. Keep for processing.
# MAGIC
# MAGIC Store the older record in `late_records_df` with its quarantine reason.

# COMMAND ----------

# Current versions from the SCD Type 2 target
current_df = (
    spark.table("rideshare_dev.processed.dim_driver_scd2_m13")  # noqa: F821
    .filter(F.col("is_current") == True)
    .select(
        "driver_id",
        F.col("updated_at").alias("target_updated_at")
    )
)

# Identify incoming records older than the current target version
late_records_df = (
    incoming_df.alias("s")
    .join(
        current_df.alias("t"),
        F.col("s.driver_id") == F.col("t.driver_id"),
        "inner"
    )
    .filter(F.col("s.updated_at") < F.col("t.target_updated_at"))
    .select(
        "s.driver_id",
        "s.home_zone_id",
        "s.vehicle_model",
        "s.updated_at"
    )
    .withColumn(
        "quarantine_reason",
        F.lit("Late-arriving record")
    )
)

display(late_records_df)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remove late records from the incoming batch
# MAGIC
# MAGIC Use a `left_anti` join to exclude records identified in `late_records_df`.
# MAGIC
# MAGIC The 14 records become 13 records.
# MAGIC
# MAGIC D010's February 19 record is excluded, while its March 4 and March 5 records remain.
# MAGIC
# MAGIC The existing required-field validation, conflict detection, and SCD processing will continue using the filtered `incoming_df`.

# COMMAND ----------

incoming_df = incoming_df.join(
    late_records_df,
    on=["driver_id", "updated_at"],
    how="left_anti"
)

incoming_df.createOrReplaceTempView("incoming_batch")

display(incoming_df.orderBy("driver_id", "updated_at", "home_zone_id"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate required fields
# MAGIC
# MAGIC - **Missing or blank `driver_id`:** Quarantine only that record.
# MAGIC - **Missing `updated_at`:** Quarantine all incoming records for that driver, even if another record has a timestamp.
# MAGIC - **Missing `home_zone_id`:** Quarantine only that record. Checked after the two rules above, so each held record has one reason.
# MAGIC
# MAGIC Apply these rules before checking timestamp conflicts.

# COMMAND ----------

# Step 1: Condition — missing or blank driver_id
missing_driver_ids = (
    F.col("driver_id").isNull()
    | (F.trim(F.col("driver_id")) == "")
)

# Step 2: Condition — missing updated_at
missing_updated_at = F.col("updated_at").isNull()

# Step 3: Get records with missing or blank driver_id
missing_driver_df = incoming_df.filter(missing_driver_ids)


# Step 4: Get records with a valid driver_id but missing updated_at
missing_timestamp_df = incoming_df.filter(~missing_driver_ids & missing_updated_at)

display(missing_driver_df)  # noqa: F821
display(missing_timestamp_df)  # noqa: F821

# COMMAND ----------

# Step 5: Get all records for drivers with missing updated_at
missing_timestamp_records_df = incoming_df.join(
    missing_timestamp_df.select("driver_id").distinct(),
    on="driver_id",
    how="inner"
)

display(missing_timestamp_records_df)  # noqa: F821

# COMMAND ----------

# Step 6: Get records with a missing home_zone_id
# (only records not already held by steps 3 and 5)
missing_zone_df = incoming_df.filter(
    ~missing_driver_ids & F.col("home_zone_id").isNull()
).join(
    missing_timestamp_df.select("driver_id").distinct(),
    on="driver_id",
    how="left_anti"
)

display(missing_zone_df)  # noqa: F821

# COMMAND ----------

# Step 7: Add quarantine reasons
missing_driver_df = missing_driver_df.withColumn(
    "quarantine_reason", F.lit("Missing or blank driver_id")
)

missing_timestamp_records_df = missing_timestamp_records_df.withColumn(
    "quarantine_reason", F.lit("Driver has a missing updated_at")
)

missing_zone_df = missing_zone_df.withColumn(
    "quarantine_reason", F.lit("Missing home_zone_id")
)

# Step 8: Combine invalid records
invalid_records_df = (
    missing_driver_df.unionByName(missing_timestamp_records_df)
    .unionByName(missing_zone_df)
)

display(invalid_records_df)  # noqa: F821

# COMMAND ----------

# Step 9: Keep records that passed required-field validation
validated_df = incoming_df.filter(
    ~missing_driver_ids & F.col("home_zone_id").isNotNull()
).join(
    missing_timestamp_df.select("driver_id").distinct(),
    on="driver_id",
    how="left_anti"
)

display(validated_df)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Detect conflicting drivers
# MAGIC
# MAGIC Group by `driver_id` and `updated_at`. More than one distinct combination
# MAGIC of `home_zone_id` and `vehicle_model` at the same timestamp is a conflict.

# COMMAND ----------

conflicts_df = (
    validated_df.groupBy("driver_id", "updated_at")
    .agg(
        F.sort_array(
            F.collect_set(F.struct("home_zone_id", "vehicle_model"))
        ).alias("tracked_values")
    )
    .filter(F.size("tracked_values") > 1)
    .orderBy("driver_id", "updated_at")
)

display(conflicts_df)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quarantine invalid, conflicting, and late-arriving records
# MAGIC
# MAGIC The validation and conflict checks identify 8 records:
# MAGIC
# MAGIC - 2 records with missing or blank `driver_id`.
# MAGIC - 2 D012 records held because one has no `updated_at`.
# MAGIC - 1 D013 record with no `home_zone_id`.
# MAGIC - 3 D006 records held because of unresolved timestamp conflicts.
# MAGIC
# MAGIC The late-arrival check adds D010 zone 5, dated February 19.
# MAGIC
# MAGIC Use `unionByName()` to combine all quarantine categories and write **9 records** to `driver_quarantine_m13`.
# MAGIC
# MAGIC After filtering, `valid_batch` contains 5 records: D010 zones 6 and 9, D011 zones 4 and 7, and D013 zone 3.

# COMMAND ----------

conflicting_drivers_df = conflicts_df.select("driver_id").distinct()

quarantined_df = (
    validated_df.join(
        conflicting_drivers_df,
        on="driver_id",
        how="inner",
    ).withColumn(
        "quarantine_reason",
        F.lit("Driver has unresolved conflicting changes in the batch"),
    )
)

(
    invalid_records_df.unionByName(quarantined_df).unionByName(late_records_df)
    .select("driver_id", "home_zone_id", "vehicle_model", "updated_at", "quarantine_reason")
    .write.mode("overwrite")
    .saveAsTable("rideshare_dev.processed.driver_quarantine_m13")
)

# Keep validated rows whose driver_id is not in conflicting_drivers_df.
valid_df = validated_df.join(
    conflicting_drivers_df,
    on="driver_id",
    how="left_anti",
)

valid_df.createOrReplaceTempView("valid_batch")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.driver_quarantine_m13
# MAGIC ORDER BY quarantine_reason, driver_id, updated_at, home_zone_id

# COMMAND ----------

display(valid_df.orderBy("driver_id", "updated_at"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — The problem: an earliest record with no real change
# MAGIC
# MAGIC Notebooks 01–07 use each driver's earliest incoming record to decide whether to close the current version.
# MAGIC
# MAGIC D010's earliest record (zone 6, Maruti Ertiga, March 4) has the same values as its current version, so it closes nothing. D010 stays current, the `INSERT` skips every D010 record, and zone 9 (March 5) is lost.
# MAGIC
# MAGIC This query only shows the check. It writes nothing.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- the earlier rule: does the earliest record close the current version?
# MAGIC SELECT
# MAGIC   v.driver_id, v.home_zone_id, v.vehicle_model, v.updated_at,
# MAGIC   t.home_zone_id AS current_zone,
# MAGIC   t.vehicle_model AS current_vehicle,
# MAGIC   v.updated_at > t.updated_at AND (
# MAGIC     v.home_zone_id IS DISTINCT FROM t.home_zone_id
# MAGIC     OR v.vehicle_model IS DISTINCT FROM t.vehicle_model
# MAGIC   ) AS closes_current_version
# MAGIC FROM valid_batch AS v
# MAGIC JOIN rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC   ON t.driver_id = v.driver_id AND t.is_current
# MAGIC QUALIFY ROW_NUMBER() OVER (
# MAGIC   PARTITION BY v.driver_id ORDER BY v.updated_at
# MAGIC ) = 1

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — Skip records with no real change
# MAGIC
# MAGIC - Keep incoming records for new drivers, and records newer than the driver's current version.
# MAGIC - Put the current version in front of them as the starting point.
# MAGIC - Hash the tracked columns: `sha2(to_json(struct(home_zone_id, vehicle_model)), 256)`.
# MAGIC - `LAG()` compares each record's hash with the previous record's hash. Keep only incoming records whose hash differs, or that have no previous record (a new driver).
# MAGIC
# MAGIC D010 March 4 is dropped. `changed_batch` contains 4 records.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW changed_batch AS
# MAGIC WITH rows_to_compare AS (
# MAGIC   -- current version: the starting point for each incoming driver
# MAGIC   SELECT driver_id, home_zone_id, vehicle_model, updated_at, true AS is_target_row
# MAGIC   FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC   WHERE is_current
# MAGIC     AND driver_id IN (SELECT driver_id FROM valid_batch)
# MAGIC
# MAGIC   UNION ALL
# MAGIC
# MAGIC   -- incoming records: new driver, or newer than the current version
# MAGIC   SELECT v.driver_id, v.home_zone_id, v.vehicle_model, v.updated_at, false AS is_target_row
# MAGIC   FROM valid_batch AS v
# MAGIC   LEFT JOIN rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC     ON t.driver_id = v.driver_id AND t.is_current
# MAGIC   WHERE t.driver_id IS NULL OR v.updated_at > t.updated_at
# MAGIC ),
# MAGIC hashed AS (
# MAGIC   SELECT *,
# MAGIC     sha2(to_json(struct(home_zone_id, vehicle_model)), 256) AS row_hash
# MAGIC   FROM rows_to_compare
# MAGIC ),
# MAGIC compared AS (
# MAGIC   SELECT *,
# MAGIC     lag(row_hash) OVER (
# MAGIC       PARTITION BY driver_id ORDER BY updated_at
# MAGIC     ) AS previous_hash
# MAGIC   FROM hashed
# MAGIC )
# MAGIC -- incoming records that differ from the previous record
# MAGIC SELECT driver_id, home_zone_id, vehicle_model, updated_at
# MAGIC FROM compared
# MAGIC WHERE NOT is_target_row
# MAGIC   AND (previous_hash IS NULL OR row_hash <> previous_hash)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM changed_batch ORDER BY driver_id, updated_at

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — Process real changes in order
# MAGIC
# MAGIC - **`first_change_batch`:** Selects the earliest real change per driver. For an existing driver, its `updated_at` ends the current version.
# MAGIC - **`ordered_versions`:** Prepares every real change in order. `LEAD()` determines when each version ends; the last version for each driver has no end and is marked as current.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- one row per driver: the earliest real change
# MAGIC CREATE OR REPLACE TEMPORARY VIEW first_change_batch AS
# MAGIC SELECT *
# MAGIC FROM changed_batch
# MAGIC QUALIFY ROW_NUMBER() OVER (
# MAGIC   PARTITION BY driver_id ORDER BY updated_at
# MAGIC ) = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM first_change_batch ORDER BY driver_id

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW ordered_versions AS
# MAGIC SELECT
# MAGIC   driver_id,
# MAGIC   home_zone_id,
# MAGIC   vehicle_model,
# MAGIC   updated_at,
# MAGIC   updated_at AS effective_start_ts,
# MAGIC   lead(updated_at) OVER (
# MAGIC     PARTITION BY driver_id ORDER BY updated_at
# MAGIC   ) AS effective_end_ts,
# MAGIC   lead(updated_at) OVER (
# MAGIC     PARTITION BY driver_id ORDER BY updated_at
# MAGIC   ) IS NULL AS is_current
# MAGIC FROM changed_batch

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM ordered_versions ORDER BY driver_id, effective_start_ts

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — Build the `MERGE` source
# MAGIC
# MAGIC One change needs two actions: close the current version and insert the new one. A `MERGE` source row can do only one, so the source has two kinds of rows:
# MAGIC
# MAGIC - **Close rows:** `merge_key` = `driver_id`, one per driver that has a current version. They match that version and close it.
# MAGIC - **Insert rows:** `merge_key` = `NULL`, one per new version. They match nothing, so they are inserted.
# MAGIC
# MAGIC `changed_batch` already holds only real, newer changes, so no other checks are needed. New drivers get insert rows only.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW staged_scd2 AS
# MAGIC -- close rows: merge_key = driver_id; only effective_end_ts is used
# MAGIC SELECT
# MAGIC   f.driver_id AS merge_key,
# MAGIC   CAST(NULL AS STRING) AS driver_id,
# MAGIC   CAST(NULL AS INT) AS home_zone_id,
# MAGIC   CAST(NULL AS STRING) AS vehicle_model,
# MAGIC   CAST(NULL AS TIMESTAMP) AS updated_at,
# MAGIC   CAST(NULL AS TIMESTAMP) AS effective_start_ts,
# MAGIC   f.updated_at AS effective_end_ts,
# MAGIC   CAST(NULL AS BOOLEAN) AS is_current
# MAGIC FROM first_change_batch AS f
# MAGIC JOIN rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC   ON t.driver_id = f.driver_id AND t.is_current
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- insert rows: merge_key = NULL; every new version
# MAGIC SELECT
# MAGIC   CAST(NULL AS STRING) AS merge_key,
# MAGIC   v.driver_id, v.home_zone_id, v.vehicle_model, v.updated_at,
# MAGIC   v.effective_start_ts, v.effective_end_ts, v.is_current
# MAGIC FROM ordered_versions AS v

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM staged_scd2
# MAGIC ORDER BY merge_key NULLS LAST, driver_id, effective_start_ts

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — Close and insert with one `MERGE`
# MAGIC
# MAGIC Close rows match the current version on `merge_key`. Insert rows have a `NULL` `merge_key`, so they never match and go to `WHEN NOT MATCHED`.
# MAGIC
# MAGIC Expected: 1 updated (D010 zone 6 closed) and 4 inserted.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC USING staged_scd2 AS s
# MAGIC ON t.driver_id = s.merge_key AND t.is_current
# MAGIC -- close row: end the current version
# MAGIC WHEN MATCHED THEN UPDATE SET
# MAGIC   t.effective_end_ts = s.effective_end_ts,
# MAGIC   t.is_current = false
# MAGIC -- insert row: add the new version (a close row is never inserted)
# MAGIC WHEN NOT MATCHED AND s.merge_key IS NULL THEN INSERT (
# MAGIC   driver_id, home_zone_id, vehicle_model, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.home_zone_id, s.vehicle_model, s.updated_at,
# MAGIC   s.effective_start_ts, s.effective_end_ts, s.is_current
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC ORDER BY driver_id, effective_start_ts

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check: one current version per driver
# MAGIC
# MAGIC Expected: no rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- finds drivers with no current version or more than one
# MAGIC SELECT driver_id, count_if(is_current) AS current_versions
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC GROUP BY driver_id
# MAGIC HAVING count_if(is_current) <> 1

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rerun check
# MAGIC
# MAGIC Rerun only the `staged_scd2` query and the `MERGE`. Do not recreate the tables or rewrite the quarantine rows. `staged_scd2` returns **0** rows, the `MERGE` changes **0** rows, and the quarantine table still has 9 records.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - A record with the same tracked values as the previous version is not a change. Without skipping it, D010's March 4 record would hide its March 5 change.
# MAGIC - A hash of the tracked columns compares all of them at once; `LAG()` compares each record with the one before it, starting from the current version.
# MAGIC - Close rows carry `merge_key` = `driver_id` and match the current version. Insert rows carry `merge_key` = `NULL`, so they are always inserted.
# MAGIC - One `MERGE` closes and inserts in one transaction. Only the Type 2 write is atomic; the quarantine write is a separate transaction.
