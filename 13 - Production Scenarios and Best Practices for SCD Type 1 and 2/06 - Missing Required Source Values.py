# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # **06 - Missing Required Source Values**
# MAGIC
# MAGIC Source data may contain missing values in fields required for SCD processing.
# MAGIC
# MAGIC In this notebook, we validate `driver_id` and `updated_at` before processing:
# MAGIC
# MAGIC - **Missing or blank&#x20;**`driver_id`**:** Quarantine the individual record.
# MAGIC - **Missing&#x20;**`updated_at`**:** Quarantine all incoming records for that driver, including those with valid timestamps, to preserve complete SCD Type 2 history.
# MAGIC - **Remaining records:** Check for timestamp conflicts and process valid records using the existing SCD Type 1 and Type 2 logic.
# MAGIC
# MAGIC ## **Learning Objectives**
# MAGIC
# MAGIC - Identify records with missing or blank `driver_id` and missing `updated_at`.
# MAGIC - Quarantine individual records or entire driver batches based on the validation failure.
# MAGIC - Process only records that pass validation and conflict checks.
# MAGIC - Verify that rerunning the SCD operations does not change the results.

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
# MAGIC ## This batch contains **8 records**:
# MAGIC
# MAGIC - **4 records from Notebook 05:** Three D006 records with conflicting timestamps and one valid D010 record.
# MAGIC - **2 records with missing or blank&#x20;**`driver_id`**:** These cannot be matched to a driver, so each record is quarantined.
# MAGIC - **2 D012 records:** One has a missing `updated_at`, while the other has a valid timestamp. Both are quarantined because processing only one would leave D012's SCD Type 2 history incomplete.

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
        ],
        schema=incoming_schema,
    )
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

incoming_df.createOrReplaceTempView("incoming_batch")

display(incoming_df.orderBy("driver_id", "updated_at", "home_zone_id"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate required fields
# MAGIC
# MAGIC - **Missing or blank&#x20;**`driver_id`**:** Quarantine only the affected rows.
# MAGIC - **Missing&#x20;**`updated_at`**:** Quarantine all incoming rows for that driver, including rows with valid timestamps.
# MAGIC
# MAGIC Apply these checks before timestamp-conflict detection.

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
# MAGIC ## **Quarantine conflicting drivers and keep valid records**
# MAGIC
# MAGIC Quarantine all incoming records for drivers with timestamp conflicts. Combine these with the records that failed required-field validation and write them to the quarantine table in a single operation.
# MAGIC
# MAGIC Only records that pass both checks continue to SCD processing.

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
    invalid_records_df.unionByName(quarantined_df)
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
# MAGIC ### SCD Type 1 — Solution: Keep the latest record
# MAGIC
# MAGIC Select the latest change per driver from `valid_df` before running
# MAGIC `MERGE`.

# COMMAND ----------

from pyspark.sql.window import Window

latest_df = (
    valid_df.withColumn(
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
# MAGIC
# MAGIC Expected: D006 stays in zone 19; D010 moves to zone 9.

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
# MAGIC Close the current row with the earliest valid change, then insert every
# MAGIC row from `valid_batch` as a version. Use `LEAD()` for each version's end
# MAGIC time and current flag.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- one source row per driver so the close MERGE can match the current row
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
# MAGIC - **Missing driver ID:** Quarantine that row because its driver cannot be identified.
# MAGIC - **Missing timestamp:** Quarantine every incoming row for that driver to avoid gaps in SCD Type 2 history.
# MAGIC - **Continue with valid drivers:** Reuse Notebook 05's conflict detection and SCD logic; write both quarantine groups together.