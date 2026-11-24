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
# MAGIC This notebook keeps the Notebook 07 pipeline and replaces only those two Type 2 statements with one `MERGE`. The close and the insert then commit together.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Label each Type 2 source row as `close` or `insert`.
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
# MAGIC   updated_at TIMESTAMP,
# MAGIC   -- valid from the start up to, not including, the end (same-day versions keep the time)
# MAGIC   effective_start_ts TIMESTAMP,
# MAGIC   effective_end_ts TIMESTAMP,
# MAGIC   is_current BOOLEAN
# MAGIC );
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
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC ORDER BY driver_id, effective_start_ts

# COMMAND ----------

# MAGIC %md
# MAGIC ## Incoming batch — 11 records
# MAGIC
# MAGIC The 9 records from Notebook 07, plus a new driver:
# MAGIC
# MAGIC - **D006 (3 rows):** Zones 17 and 10 conflict at 12:00, followed by zone 8 at 15:00.
# MAGIC - **D010 (2 rows):** Zone 5 dated February 19 (late) and zone 9 dated March 5.
# MAGIC - **Missing or blank `driver_id` (2 rows):** Records requiring validation.
# MAGIC - **D012 (2 rows):** One record has no `updated_at`.
# MAGIC - **D011 (2 rows, new driver):** Zone 4 at 09:00, then zone 7 at 18:00 on March 5.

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
            (None, 12, "2026-03-05 10:00:00"),
            ("   ", 14, "2026-03-05 11:00:00"),
            ("D012", 11, None),
            ("D012", 15, "2026-03-05 15:00:00"),
            ("D010", 5, "2026-02-19 09:00:00"),
            ("D011", 4, "2026-03-05 09:00:00"),
            ("D011", 7, "2026-03-05 18:00:00"),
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
# MAGIC Same step as Notebook 02. `dropDuplicates()` removes identical rows only; conflicting values at the same timestamp are still handled by conflict detection. This batch has no exact duplicates, so 11 records remain.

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
# MAGIC - **Zone 9 — March 5:** Newer than the target. Keep for processing.
# MAGIC
# MAGIC Store the older record in `late_records_df` with its quarantine reason.

# COMMAND ----------

# Current versions from the SCD Type 2 target
current_df = (
    spark.table("rideshare_dev.processed.dim_driver_scd2_m13")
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
# MAGIC The 11 records become 10 records.
# MAGIC
# MAGIC D010's February 19 record is excluded, while its March 5 record remains.
# MAGIC
# MAGIC The existing required-field validation, conflict detection, and SCD processing will continue using the filtered `incoming_df`.

# COMMAND ----------

incoming_df = incoming_df.join(
    late_records_df,
    on=["driver_id", "home_zone_id", "updated_at"],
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
# MAGIC
# MAGIC Apply these rules before checking timestamp conflicts for either SCD type.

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

# Step 6: Add quarantine reasons
missing_driver_df = missing_driver_df.withColumn(
    "quarantine_reason", F.lit("Missing or blank driver_id")
)

missing_timestamp_records_df = missing_timestamp_records_df.withColumn(
    "quarantine_reason", F.lit("Driver has a missing updated_at")
)

# Step 7: Combine invalid records
invalid_records_df = missing_driver_df.unionByName(missing_timestamp_records_df)

display(invalid_records_df)  # noqa: F821

# COMMAND ----------

# Step 8: Keep records that passed required-field validation
validated_df = incoming_df.filter(
    ~missing_driver_ids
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
# MAGIC Group by `driver_id` and `updated_at`. More than one distinct
# MAGIC `home_zone_id` at the same timestamp is a conflict.

# COMMAND ----------

conflicts_df = (
    validated_df.groupBy("driver_id", "updated_at")
    .agg(F.sort_array(F.collect_set("home_zone_id")).alias("home_zone_ids"))
    .filter(F.size("home_zone_ids") > 1)
    .orderBy("driver_id", "updated_at")
)

display(conflicts_df)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quarantine invalid, conflicting, and late-arriving records
# MAGIC
# MAGIC The existing validation and conflict checks identify 7 records:
# MAGIC
# MAGIC - 2 records with missing or blank `driver_id`.
# MAGIC - 2 D012 records held because one has no `updated_at`.
# MAGIC - 3 D006 records held because of unresolved timestamp conflicts.
# MAGIC
# MAGIC The new late-arrival check identifies one additional record: D010 zone 5, dated February 19.
# MAGIC
# MAGIC Use `unionByName()` to combine all three quarantine categories and write **8 records** to `driver_quarantine_m13`.
# MAGIC
# MAGIC After filtering, `valid_batch` contains D010 zone 9 and D011 zones 4 and 7.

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
    .select("driver_id", "home_zone_id", "updated_at", "quarantine_reason")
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
# MAGIC ### SCD Type 2 — Process valid changes in order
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
# MAGIC ### SCD Type 2 — Build the `MERGE` source
# MAGIC
# MAGIC One change needs two actions: close the current version and insert the new one. The source labels each row:
# MAGIC
# MAGIC - **`close`:** the earliest change per driver. It matches the current version and closes it.
# MAGIC - **`insert`:** every new version. It never matches, so it goes to `WHEN NOT MATCHED` and is inserted.
# MAGIC
# MAGIC `eligible_drivers` reuses the Type 2 rules from Notebooks 01–07: a new driver, or a newer earliest change with a different zone. Drivers that fail these rules get no rows, so a rerun stages nothing.
# MAGIC
# MAGIC **Limitation (unchanged from Notebooks 01–07):** if a driver's earliest incoming change has the same zone as the current version, the driver is not eligible, even when a later change has a different zone.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW staged_scd2 AS
# MAGIC WITH eligible_drivers AS (
# MAGIC   SELECT f.driver_id
# MAGIC   FROM first_change_batch AS f
# MAGIC   LEFT JOIN rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC     ON t.driver_id = f.driver_id AND t.is_current
# MAGIC   WHERE
# MAGIC     -- Condition 1: new driver (no current version in the target)
# MAGIC     t.driver_id IS NULL
# MAGIC     -- Condition 2: existing driver with a newer change to a different zone
# MAGIC     OR (
# MAGIC       f.updated_at > t.updated_at
# MAGIC       AND f.home_zone_id IS DISTINCT FROM t.home_zone_id
# MAGIC     )
# MAGIC )
# MAGIC -- close rows: one per driver
# MAGIC SELECT
# MAGIC   'close' AS action,
# MAGIC   f.driver_id, f.home_zone_id, f.updated_at,
# MAGIC   CAST(NULL AS TIMESTAMP) AS effective_start_ts,
# MAGIC   f.updated_at AS effective_end_ts,
# MAGIC   false AS is_current
# MAGIC FROM first_change_batch AS f
# MAGIC JOIN eligible_drivers USING (driver_id)
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- insert rows: every new version
# MAGIC SELECT
# MAGIC   'insert' AS action,
# MAGIC   v.driver_id, v.home_zone_id, v.updated_at,
# MAGIC   v.effective_start_ts, v.effective_end_ts, v.is_current
# MAGIC FROM ordered_versions AS v
# MAGIC JOIN eligible_drivers USING (driver_id)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM staged_scd2 ORDER BY driver_id,updated_at

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — Close and insert with one `MERGE`
# MAGIC
# MAGIC Only `close` rows can match a current version. D011's `close` row matches nothing and is not inserted, because `WHEN NOT MATCHED` accepts only `insert` rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC USING staged_scd2 AS s
# MAGIC ON t.driver_id = s.driver_id
# MAGIC   AND t.is_current
# MAGIC   AND s.action = 'close'
# MAGIC -- close row: end the current version
# MAGIC WHEN MATCHED THEN UPDATE SET
# MAGIC   t.effective_end_ts = s.effective_end_ts,
# MAGIC   t.is_current = false
# MAGIC -- insert row: add the new version
# MAGIC WHEN NOT MATCHED AND s.action = 'insert' THEN INSERT (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.home_zone_id, s.updated_at,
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
# MAGIC Rerun only the `staged_scd2` query and the `MERGE`. Do not recreate the tables or rewrite the quarantine rows. `staged_scd2` returns **0** rows, and the `MERGE` changes **0** rows. The Type 2 table stays the same.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - One `MERGE` closes the current version and inserts the new versions in one transaction, so a failure leaves the Type 2 table unchanged.
# MAGIC - `close` rows match the current version; `insert` rows never match, so they are inserted.
# MAGIC - `eligible_drivers` applies the existing Type 2 rules once, before the `MERGE`, so a rerun stages no rows.
# MAGIC - The existing validation and quarantine logic is preserved. Exact-duplicate removal is added, and the two Type 2 writes are replaced by one `MERGE`.