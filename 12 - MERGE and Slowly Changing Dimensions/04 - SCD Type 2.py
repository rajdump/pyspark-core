# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - SCD Type 2
# MAGIC
# MAGIC SCD Type 2 keeps previous versions of driver details. When a tracked value
# MAGIC changes, the current version is closed and a new version is inserted. The
# MAGIC old values and original load metadata remain intact.
# MAGIC
# MAGIC Process one `stg_fleet_drivers` batch per run. First run notebook `01` with
# MAGIC the same `batch_id`, or use notebook `00` to run both. This lab uses one
# MAGIC atomic Delta `MERGE` to close and insert versions together.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Close an existing version and insert its replacement in one transaction.
# MAGIC - Find the version valid on a particular date.
# MAGIC - Rerun the same batch without creating duplicate versions.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Run the next cell once. A **Batch ID** box appears at the top of the
# MAGIC notebook. Enter the same `batch_id` you just ran in notebook `01`, and run
# MAGIC the batches in order:
# MAGIC
# MAGIC | Run | `batch_id` | Change | Rows after | Current rows |
# MAGIC |---:|---|---|---:|---:|
# MAGIC | 1 | `20260301_2300` | insert 11 drivers | 11 | 11 |
# MAGIC | 2 | `20260302_2300` | none | 11 | 11 |
# MAGIC | 3 | `20260303_2300` | none | 11 | 11 |
# MAGIC | 4 | `20260304_2300` | none | 11 | 11 |
# MAGIC | 5 | `20260305_2300` | insert D011; new versions for D010 (`Suspended`), D006 (zone 17) | 14 | 12 |
# MAGIC | 6 | `20260306_2300` | none | 14 | 12 |
# MAGIC | 7 | `20260307_2300` | new version for D002 (phone) | 15 | 12 |
# MAGIC | 8 | `20260308_2300` | new version for D003 (Honda City) | 16 | 12 |
# MAGIC | 9 | `20260309_2300` | new version for D010 (`Active`) | 17 | 12 |
# MAGIC | 10 | `20260310_2300` | new version for D006 (zone 10) | 18 | 12 |
# MAGIC | 11 | `20260311_2300` | new version for D006 (phone) | 19 | 12 |
# MAGIC | 12 | `20260312_2300` | close D008's row (stays `Active`); no new version | 19 | 11 |
# MAGIC | 13 | `20260313_2300` | none | 19 | 11 |
# MAGIC | 14 | `20260314_2300` | none | 19 | 11 |

# COMMAND ----------

# Creates the Batch ID box; the SQL cells read it as :batch_id.
dbutils.widgets.text("batch_id", "20260301_2300", "Batch ID")  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create `dim_driver_scd2`
# MAGIC
# MAGIC If you already processed batches using the earlier two-statement notebook,
# MAGIC this `CREATE TABLE IF NOT EXISTS` does **not** correct previously overwritten
# MAGIC audit fields. For a clean lab comparison, reset the lab table intentionally
# MAGIC and replay all batches in order; do not drop an existing production table.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- runs once; later runs reuse the table
# MAGIC CREATE TABLE IF NOT EXISTS rideshare_dev.processed.dim_driver_scd2 (
# MAGIC   -- surrogate key: one value per version (driver_id repeats)
# MAGIC   driver_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC   driver_id STRING, driver_name STRING, license_number STRING,
# MAGIC   phone_number STRING, home_zone_id INT,
# MAGIC   vehicle_make STRING, vehicle_model STRING, vehicle_year INT,
# MAGIC   vehicle_body_type STRING, driver_status STRING,
# MAGIC   -- valid from the start date up to, not including, the end date
# MAGIC   effective_start_date DATE, effective_end_date DATE, is_current BOOLEAN,
# MAGIC   created_at TIMESTAMP, updated_at TIMESTAMP,
# MAGIC   -- audit fields identify when this VERSION was first inserted
# MAGIC   batch_id STRING, dw_loaded_at TIMESTAMP
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate this batch
# MAGIC
# MAGIC An empty staged batch is valid and makes no changes. Reject duplicate driver
# MAGIC IDs, missing keys or change timestamps, and multiple current versions before
# MAGIC applying changes. Because this table uses `DATE` validity columns, reject a
# MAGIC second version starting on the same day as the current one. The lab expects
# MAGIC ordered daily batches; it does not reconstruct late-arriving history. The
# MAGIC source-file existence and ingestion checks belong in notebook `01`; an empty
# MAGIC staging result alone cannot tell us whether a file was missing.

# COMMAND ----------

from pyspark.sql import functions as F

batch_id = dbutils.widgets.get("batch_id")  # noqa: F821
staging = spark.table("rideshare_dev.processed.stg_fleet_drivers").where(  # noqa: F821
    F.col("batch_id") == batch_id
)
target = spark.table("rideshare_dev.processed.dim_driver_scd2")  # noqa: F821

if not staging.take(1):
    print(f"Batch {batch_id}: no staging rows; no driver changes to apply.")
if staging.where(F.col("driver_id").isNull() | F.col("updated_at").isNull()).take(1):
    raise ValueError("The batch contains a NULL driver_id or updated_at.")
if staging.groupBy("driver_id").count().where("count > 1").take(1):
    raise ValueError("The batch has multiple rows for one driver_id. Resolve at ingestion.")
if target.where(F.col("is_current")).groupBy("driver_id").count().where("count > 1").take(1):
    raise ValueError("The target has multiple current versions for a driver.")

# A later same-day change would create an empty DATE validity interval.
current = target.where(F.col("is_current")).alias("t")
s = staging.alias("s")
changed = " OR ".join(
    f"NOT (s.{name} <=> t.{name})"
    for name in [
        "driver_name",
        "license_number",
        "phone_number",
        "home_zone_id",
        "vehicle_make",
        "vehicle_model",
        "vehicle_year",
        "vehicle_body_type",
        "driver_status",
    ]
)
same_day = (
    s.join(current, F.col("s.driver_id") == F.col("t.driver_id"))
    .where(F.expr(f"s.updated_at > t.updated_at AND ({changed})"))
    .where(F.to_date(F.col("s.updated_at")) <= F.col("t.effective_start_date"))
)
if same_day.take(1):
    raise ValueError(
        "A driver changed again on the same effective date. Use TIMESTAMP validity for such data."
    )
print(f"Batch {batch_id}: validation passed; MERGE can run (empty batches are no-ops).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply the SCD Type 2 changes
# MAGIC
# MAGIC The source is staged with two types of rows: one to close an existing
# MAGIC current version, and one to insert its replacement. New drivers need only
# MAGIC an insert row. A `NULL` merge key deliberately sends a row to
# MAGIC `WHEN NOT MATCHED`.
# MAGIC
# MAGIC - A change must be newer than the driver's latest stored version and differ
# MAGIC   in at least one tracked field.
# MAGIC - A `Departed` event closes the previous version without inserting a new
# MAGIC   current version (the rule for this lab).
# MAGIC - An unchanged or already processed record makes no change.
# MAGIC - `batch_id` and `dw_loaded_at` are assigned only when a version is inserted.
# MAGIC
# MAGIC The single `MERGE` commits both the close and insert atomically. Keep
# MAGIC batches sequential, with at most one event per driver per day.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd2 AS t
# MAGIC USING (
# MAGIC   WITH batch AS (
# MAGIC     SELECT * FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC     WHERE batch_id = :batch_id
# MAGIC   ),
# MAGIC   latest AS (
# MAGIC     SELECT driver_id, max(updated_at) AS latest_updated_at
# MAGIC     FROM rideshare_dev.processed.dim_driver_scd2
# MAGIC     GROUP BY driver_id
# MAGIC   ),
# MAGIC   eligible AS (
# MAGIC     SELECT s.*,
# MAGIC       c.driver_id AS current_driver_id
# MAGIC     FROM batch AS s
# MAGIC     LEFT JOIN latest AS l ON s.driver_id = l.driver_id
# MAGIC     LEFT JOIN rideshare_dev.processed.dim_driver_scd2 AS c
# MAGIC       ON s.driver_id = c.driver_id AND c.is_current
# MAGIC     WHERE (l.latest_updated_at IS NULL OR s.updated_at > l.latest_updated_at)
# MAGIC       AND (c.driver_id IS NULL OR (
# MAGIC         s.driver_name IS DISTINCT FROM c.driver_name
# MAGIC         OR s.license_number IS DISTINCT FROM c.license_number
# MAGIC         OR s.phone_number IS DISTINCT FROM c.phone_number
# MAGIC         OR s.home_zone_id IS DISTINCT FROM c.home_zone_id
# MAGIC         OR s.vehicle_make IS DISTINCT FROM c.vehicle_make
# MAGIC         OR s.vehicle_model IS DISTINCT FROM c.vehicle_model
# MAGIC         OR s.vehicle_year IS DISTINCT FROM c.vehicle_year
# MAGIC         OR s.vehicle_body_type IS DISTINCT FROM c.vehicle_body_type
# MAGIC         OR s.driver_status IS DISTINCT FROM c.driver_status
# MAGIC       ))
# MAGIC   )
# MAGIC   -- Match the current target version to close it.
# MAGIC   SELECT e.*, e.driver_id AS merge_key
# MAGIC   FROM eligible AS e
# MAGIC   WHERE e.current_driver_id IS NOT NULL
# MAGIC
# MAGIC   UNION ALL
# MAGIC
# MAGIC   -- Unmatched source row inserts the new version (or a new driver).
# MAGIC   SELECT e.*, CAST(NULL AS STRING) AS merge_key
# MAGIC   FROM eligible AS e
# MAGIC   WHERE e.driver_status IS DISTINCT FROM 'Departed'
# MAGIC ) AS s
# MAGIC ON t.driver_id = s.merge_key AND t.is_current
# MAGIC WHEN MATCHED THEN UPDATE SET
# MAGIC   t.effective_end_date = to_date(s.updated_at),
# MAGIC   t.is_current = false
# MAGIC WHEN NOT MATCHED AND s.merge_key IS NULL THEN INSERT (
# MAGIC   driver_id, driver_name, license_number, phone_number, home_zone_id,
# MAGIC   vehicle_make, vehicle_model, vehicle_year, vehicle_body_type, driver_status,
# MAGIC   effective_start_date, effective_end_date, is_current,
# MAGIC   created_at, updated_at, batch_id, dw_loaded_at
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.driver_name, s.license_number, s.phone_number, s.home_zone_id,
# MAGIC   s.vehicle_make, s.vehicle_model, s.vehicle_year, s.vehicle_body_type,
# MAGIC   s.driver_status,
# MAGIC   to_date(s.updated_at), NULL, true,
# MAGIC   s.created_at, s.updated_at, s.batch_id, current_timestamp()
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the table
# MAGIC
# MAGIC Compare the counts with the Setup table. D006 accumulates four versions:
# MAGIC zones 19, 17, and 10, then the new phone number. Each version retains the
# MAGIC batch that inserted it.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd2
# MAGIC ORDER BY driver_id, effective_start_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read one day's version
# MAGIC
# MAGIC D006 as she was on 6 March. Before `20260305_2300` this is zone 19; from
# MAGIC then on, zone 17 with her old phone.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- the version valid on 6 March: started on or before it, ended after it
# MAGIC SELECT driver_id, home_zone_id, phone_number,
# MAGIC   effective_start_date, effective_end_date
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2
# MAGIC WHERE driver_id = 'D006'
# MAGIC   AND effective_start_date <= DATE'2026-03-06'
# MAGIC   AND (effective_end_date > DATE'2026-03-06' OR effective_end_date IS NULL)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rerun check
# MAGIC
# MAGIC Run the notebook again with the same `batch_id`. The `MERGE` should make no
# MAGIC changes, and the counts should remain unchanged. The last query checks that
# MAGIC no driver has more than one current version; use the counts and table
# MAGIC history to inspect the rerun as well.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS total_rows, count_if(is_current) AS current_rows
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2

# COMMAND ----------

# MAGIC %sql
# MAGIC -- drivers with more than one current row: must return no rows
# MAGIC SELECT driver_id, count(*) AS current_rows
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2
# MAGIC WHERE is_current
# MAGIC GROUP BY driver_id
# MAGIC HAVING count(*) > 1

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC One atomic `MERGE` closes changed versions and inserts replacements. The
# MAGIC previous version's values, `batch_id`, and `dw_loaded_at` remain unchanged.
# MAGIC After `20260314_2300`, the expected result is **19 rows**, **11 current**;
# MAGIC D008 has no current version after departing on 2026-03-12.
# MAGIC
# MAGIC **Scope:** Sequential, daily, one-change-per-driver batches. For out-of-order
# MAGIC CDC and several changes per day, use an event sequencing strategy and
# MAGIC TIMESTAMP validity (Databricks `AUTO CDC` is an option), rather than treating
# MAGIC this simplified lab as a complete CDC framework.
# MAGIC
# MAGIC **Next:** run the remaining batches with `00 - Run Daily Driver Batch`.
