# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - SCD Type 2
# MAGIC
# MAGIC SCD Type 2 keeps full history. When a driver's name, licence, phone, home
# MAGIC zone, vehicle, or status changes, the current row is closed and a new
# MAGIC current row is added. Older versions are never changed, so each one shows
# MAGIC the driver as they were.
# MAGIC
# MAGIC In this notebook, apply one batch from `stg_fleet_drivers` to
# MAGIC `dim_driver_scd2` per run. Run notebook `01` with the same `batch_id` first,
# MAGIC or let notebook `00` run both.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Close the current row and insert a new version when a driver changes.
# MAGIC - Read a driver's versions by their validity dates.
# MAGIC - Rerun a batch without creating a second current row.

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
# MAGIC   batch_id STRING, dw_loaded_at TIMESTAMP
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: close changed versions
# MAGIC
# MAGIC We use two statements to make the steps clear: first close the old
# MAGIC version, then insert the new one.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd2 AS t
# MAGIC USING (
# MAGIC   -- only this batch's changes
# MAGIC   SELECT * FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC   WHERE batch_id = :batch_id
# MAGIC ) AS s
# MAGIC ON t.driver_id = s.driver_id AND t.is_current  -- current row only
# MAGIC -- newer change with a different value: close the current row
# MAGIC -- (IS DISTINCT FROM: like <>, but a change to or from NULL also counts)
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at AND (
# MAGIC   s.driver_name IS DISTINCT FROM t.driver_name
# MAGIC   OR s.license_number IS DISTINCT FROM t.license_number
# MAGIC   OR s.phone_number IS DISTINCT FROM t.phone_number
# MAGIC   OR s.home_zone_id IS DISTINCT FROM t.home_zone_id
# MAGIC   OR s.vehicle_make IS DISTINCT FROM t.vehicle_make
# MAGIC   OR s.vehicle_model IS DISTINCT FROM t.vehicle_model
# MAGIC   OR s.vehicle_year IS DISTINCT FROM t.vehicle_year
# MAGIC   OR s.vehicle_body_type IS DISTINCT FROM t.vehicle_body_type
# MAGIC   OR s.driver_status IS DISTINCT FROM t.driver_status
# MAGIC ) THEN UPDATE SET
# MAGIC   t.effective_end_date = to_date(s.updated_at),
# MAGIC   t.is_current = false,  -- values stay; D008's closed row stays Active
# MAGIC   t.batch_id = s.batch_id,
# MAGIC   t.dw_loaded_at = current_timestamp()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: insert new versions and new drivers
# MAGIC
# MAGIC Drivers whose row was closed in step 1, and new drivers.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2 (
# MAGIC   driver_id, driver_name, license_number, phone_number, home_zone_id,
# MAGIC   vehicle_make, vehicle_model, vehicle_year, vehicle_body_type, driver_status,
# MAGIC   effective_start_date, effective_end_date, is_current,
# MAGIC   created_at, updated_at, batch_id, dw_loaded_at
# MAGIC )
# MAGIC SELECT
# MAGIC   s.driver_id, s.driver_name, s.license_number, s.phone_number, s.home_zone_id,
# MAGIC   s.vehicle_make, s.vehicle_model, s.vehicle_year, s.vehicle_body_type,
# MAGIC   s.driver_status,
# MAGIC   to_date(s.updated_at), NULL, true,
# MAGIC   s.created_at, s.updated_at, s.batch_id, current_timestamp()
# MAGIC FROM rideshare_dev.processed.stg_fleet_drivers AS s
# MAGIC WHERE s.batch_id = :batch_id
# MAGIC   AND s.driver_status IS DISTINCT FROM 'Departed'  -- departed: no new row
# MAGIC   -- skip if the driver still has a current row,
# MAGIC   -- or this change (or a later one) is already loaded, so a rerun
# MAGIC   -- inserts nothing
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1 FROM rideshare_dev.processed.dim_driver_scd2 AS d
# MAGIC     WHERE d.driver_id = s.driver_id
# MAGIC       AND (d.is_current OR d.updated_at >= s.updated_at)
# MAGIC   )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the table
# MAGIC
# MAGIC Compare the counts with the Setup table. D006 builds up four versions: zones
# MAGIC 19, 17, and 10, then the new phone.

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
# MAGIC Run this notebook again with the same `batch_id`. Both steps show **0**
# MAGIC affected rows, so the table does not change. The counts still match the
# MAGIC Setup table, and the second query returns no rows: no driver has two
# MAGIC current rows.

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
# MAGIC Each run applied one batch in two steps: close changed versions, then insert
# MAGIC new versions. After `20260314_2300`, `dim_driver_scd2` has **19** rows and
# MAGIC **11** current rows; D008's last version ends on 2026-03-12.
# MAGIC
# MAGIC **Next:** run the remaining batches with `00 - Run Daily Driver Batch`.
