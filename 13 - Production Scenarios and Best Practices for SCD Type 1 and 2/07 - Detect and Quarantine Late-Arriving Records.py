# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 07 - Detect and Quarantine Late-Arriving Records
# MAGIC
# MAGIC In Notebook 06, we validated required fields and quarantined conflicting records before SCD processing.
# MAGIC
# MAGIC This notebook introduces a new problem: an incoming record can be older than the driver's current record in the target table.
# MAGIC
# MAGIC D010 already has zone 6 dated February 20. The incoming batch contains an older change to zone 5 dated February 19, along with a newer change to zone 9 dated March 5.
# MAGIC
# MAGIC We will detect and quarantine the late-arriving record before continuing with the existing SCD processing logic.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Identify incoming records older than the current SCD Type 2 version.
# MAGIC - Quarantine late-arriving records without blocking newer changes.
# MAGIC - Reuse the existing validation and SCD processing logic.
# MAGIC - Verify the results and rerun behavior.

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
# MAGIC ## Incoming batch — 9 records
# MAGIC
# MAGIC The batch contains the original eight records from Notebook 06 and one additional late-arriving record.
# MAGIC
# MAGIC - **D006 (3 rows):** Zones 17 and 10 conflict at 12:00, followed by zone 8 at 15:00.
# MAGIC - **D010 (2 rows):** Zone 5 dated February 19 and zone 9 dated March 5.
# MAGIC - **Missing or blank `driver_id` (2 rows):** Records requiring validation.
# MAGIC - **D012 (2 rows):** One record has no `updated_at`.
# MAGIC
# MAGIC D010's existing target record is zone 6, dated February 20.
# MAGIC
# MAGIC The February 19 record is older than the target and must be quarantined. The March 5 record is newer and should continue through SCD processing.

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
        ],
        schema=incoming_schema,
    )
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

incoming_df.createOrReplaceTempView("incoming_batch")

display(incoming_df.orderBy("driver_id", "updated_at", "home_zone_id"))  # noqa: F821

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

display(late_records_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remove late records from the incoming batch
# MAGIC
# MAGIC Use a `left_anti` join to exclude records identified in `late_records_df`.
# MAGIC
# MAGIC The original 9 records become 8 records.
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

display(incoming_df.orderBy("driver_id", "updated_at", "home_zone_id"))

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
# MAGIC After filtering, `valid_batch` contains only D010 zone 9 for SCD Type 2. Type 1 continues using `validated_df`.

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
# MAGIC ### SCD Type 1 — Select the latest unambiguous change
# MAGIC
# MAGIC Start with `validated_df`, where missing required fields have already been handled. Select the latest row per driver using `ROW_NUMBER()`.
# MAGIC
# MAGIC If a driver has conflicting zone values **at that latest timestamp**, exclude the driver from Type 1. An earlier conflict does not block a later, unambiguous change.

# COMMAND ----------

from pyspark.sql.window import Window

latest_df = (
    validated_df.withColumn(
        "rn",
        F.row_number().over(
            Window.partitionBy("driver_id").orderBy(F.col("updated_at").desc())
        ),
    )
    .filter(F.col("rn") == 1)
    .drop("rn")
    # Hold a driver only if the latest timestamp has conflicting zone values.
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
# MAGIC Expected: D006 moves from zone 19 to zone 8, and D010 moves from zone 6 to zone 9. D012 is excluded because its `updated_at` is missing in one incoming record.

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
# MAGIC ### SCD Type 2 — Process the accepted changes
# MAGIC
# MAGIC The late D010 zone 5 record has already been removed.
# MAGIC
# MAGIC `first_change_batch` now selects D010 zone 9 dated March 5.
# MAGIC
# MAGIC The close `MERGE` ends D010's existing zone 6 version at March 5. The `INSERT` then adds zone 9 as the current version.
# MAGIC
# MAGIC The existing Type 2 processing logic is unchanged.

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
# MAGIC - Compare incoming timestamps with the driver's current SCD Type 2 record to identify late-arriving changes.
# MAGIC - Quarantine late records before regular SCD processing so they do not block valid newer changes.
# MAGIC - In this lab, D010's February 19 record is quarantined, while its March 5 change updates both SCD targets to zone 9.
# MAGIC - The quarantine table contains 8 records: 7 from the existing checks and 1 late-arriving record.
# MAGIC - Rerunning the SCD operations produces 0 updates and 0 inserts.
# MAGIC
# MAGIC Late-arriving historical records require separate investigation and, where necessary, history repair. Quarantining them does not automatically correct missing history.