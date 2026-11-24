# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 08 - SCD Type 2 with a Single MERGE
# MAGIC
# MAGIC Notebooks 01–07 load SCD Type 2 in two statements: a close `MERGE`, then an
# MAGIC `INSERT`. Each statement is its own transaction, so if the `INSERT` fails,
# MAGIC a driver can be left with no current version until the batch is rerun.
# MAGIC
# MAGIC This notebook does both steps in one `MERGE`, so they commit together.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Build one source that both closes current versions and inserts new ones.
# MAGIC - Label each source row as `close` or `insert` so it takes the right `MERGE` path.
# MAGIC - Load an existing and a new driver with one `MERGE`.
# MAGIC - Verify the rerun and the one-current-version rule.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Session time zone is UTC. Running this notebook recreates the lab table.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- updated_at and the Type 2 effective timestamps are UTC
# MAGIC SET TIME ZONE 'UTC'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the target table
# MAGIC
# MAGIC Drop and recreate the Type 2 lab table, then seed one current D006 row.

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
# MAGIC   -- valid from the start up to, not including, the end (same-day versions keep the time)
# MAGIC   effective_start_ts TIMESTAMP,
# MAGIC   effective_end_ts TIMESTAMP,
# MAGIC   is_current BOOLEAN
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

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd2_m13

# COMMAND ----------

# MAGIC %md
# MAGIC ## Incoming Batch
# MAGIC
# MAGIC - **D006 (existing):** zone 17 at 12:00, then zone 10 at 20:00.
# MAGIC - **D011 (new):** zone 4 at 09:00, then zone 7 at 18:00.

# COMMAND ----------

from pyspark.sql import functions as F

incoming_schema = "driver_id STRING, home_zone_id INT, updated_at STRING"

incoming_df = (
    spark.createDataFrame(  # noqa: F821
        [
            ("D006", 17, "2026-03-05 12:00:00"),
            ("D006", 10, "2026-03-05 20:00:00"),
            ("D011", 4, "2026-03-05 09:00:00"),
            ("D011", 7, "2026-03-05 18:00:00"),
        ],
        schema=incoming_schema,
    )
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

incoming_df.createOrReplaceTempView("incoming_batch")

display(incoming_df.orderBy("driver_id", "updated_at"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare the versions
# MAGIC
# MAGIC Same two views as Notebook 01: the earliest change per driver, and every
# MAGIC change as a version with `LEAD()`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW first_change_batch AS
# MAGIC SELECT *
# MAGIC FROM incoming_batch
# MAGIC QUALIFY ROW_NUMBER() OVER (
# MAGIC   PARTITION BY driver_id ORDER BY updated_at
# MAGIC ) = 1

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

# MAGIC %md
# MAGIC ## Build the MERGE source
# MAGIC
# MAGIC One change needs two actions: close the current version and insert the new
# MAGIC one. The source therefore labels each row:
# MAGIC
# MAGIC - **`close`:** the earliest change per driver. It matches the current
# MAGIC   version and closes it.
# MAGIC - **`insert`:** every new version. It never matches, so it goes to
# MAGIC   `WHEN NOT MATCHED` and is inserted.
# MAGIC
# MAGIC `eligible_drivers` reuses the Type 2 rules from Notebooks 01–07: a new
# MAGIC driver, or a newer earliest change with a different zone. Drivers that fail
# MAGIC the rules get no rows, so a rerun stages nothing.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW staged_scd2 AS
# MAGIC WITH eligible_drivers AS (
# MAGIC   SELECT f.driver_id
# MAGIC   FROM first_change_batch AS f
# MAGIC   LEFT JOIN rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC     ON t.driver_id = f.driver_id AND t.is_current
# MAGIC   -- new driver, or a newer change with a different zone
# MAGIC   WHERE t.driver_id IS NULL
# MAGIC      OR (
# MAGIC        f.updated_at > t.updated_at
# MAGIC        AND f.home_zone_id IS DISTINCT FROM t.home_zone_id
# MAGIC      )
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
# MAGIC SELECT * FROM staged_scd2 ORDER BY driver_id, action, updated_at

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply the batch with one `MERGE`
# MAGIC
# MAGIC Only `close` rows can match a current version. A new driver's `close` row
# MAGIC matches nothing and is not inserted, because `WHEN NOT MATCHED` accepts only
# MAGIC `insert` rows.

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
# MAGIC ## Check: one current version per driver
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
# MAGIC Rerun the `staged_scd2` check and the `MERGE`. The view reads the current
# MAGIC table each time, so it now has **0** rows, and the `MERGE` changes **0**
# MAGIC rows. The target table stays the same.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - One `MERGE` closes the current version and inserts the new versions in one
# MAGIC   transaction, so a failure leaves the table unchanged.
# MAGIC - `close` rows match the current version; `insert` rows never match, so
# MAGIC   they are inserted.
# MAGIC - `eligible_drivers` applies the existing Type 2 rules once, before the
# MAGIC   `MERGE`, so a rerun stages no rows.
