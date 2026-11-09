# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - MERGE and SCD Type 1
# MAGIC
# MAGIC `MERGE` compares source rows with a target table using a matching key.
# MAGIC It can update existing rows, insert missing rows, and delete matched rows.
# MAGIC
# MAGIC SCD Type 1 replaces old attribute values with new ones. The table keeps
# MAGIC one row per driver with their latest details.
# MAGIC
# MAGIC In this notebook, merge one batch from `stg_fleet_drivers` into
# MAGIC `dim_driver_scd1` per run. Run notebook `01` with the same `batch_id` first,
# MAGIC or let notebook `00` run both.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Update and insert rows with one `MERGE`.
# MAGIC - Apply SCD Type 1 by replacing changed driver details.
# MAGIC - Skip a change that is older than the row already in the table.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Run the next cell once. A **Batch ID** box appears at the top of the
# MAGIC notebook. Enter the same `batch_id` you just ran in notebook `01`, and run
# MAGIC the batches in order:
# MAGIC
# MAGIC | Run | `batch_id` | `MERGE` action | Rows after |
# MAGIC |---:|---|---|---:|
# MAGIC | 1 | `20260301_2300` | insert 11 drivers | 11 |
# MAGIC | 2 | `20260302_2300` | none | 11 |
# MAGIC | 3 | `20260303_2300` | none | 11 |
# MAGIC | 4 | `20260304_2300` | none | 11 |
# MAGIC | 5 | `20260305_2300` | insert D011; update D010 (`Suspended`), D006 (zone 17) | 12 |
# MAGIC | 6 | `20260306_2300` | none | 12 |
# MAGIC | 7 | `20260307_2300` | update D002 (phone) | 12 |
# MAGIC | 8 | `20260308_2300` | update D003 (Honda City) | 12 |
# MAGIC | 9 | `20260309_2300` | update D010 (`Active`) | 12 |
# MAGIC | 10 | `20260310_2300` | update D006 (zone 10) | 12 |
# MAGIC | 11 | `20260311_2300` | update D006 (phone) | 12 |
# MAGIC | 12 | `20260312_2300` | update D008 (`Departed`) | 12 |
# MAGIC | 13 | `20260313_2300` | none | 12 |
# MAGIC | 14 | `20260314_2300` | none | 12 |

# COMMAND ----------

# Creates the Batch ID box; the SQL cells read it as :batch_id.
dbutils.widgets.text("batch_id", "20260301_2300", "Batch ID")  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create `dim_driver_scd1`
# MAGIC
# MAGIC The 12 driver columns, plus `batch_id` and `dw_loaded_at` to record which
# MAGIC load last changed each row. Runs once; later runs reuse the table.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS rideshare_dev.processed.dim_driver_scd1 (
# MAGIC   driver_id STRING, driver_name STRING, license_number STRING,
# MAGIC   phone_number STRING, home_zone_id INT,
# MAGIC   vehicle_make STRING, vehicle_model STRING, vehicle_year INT,
# MAGIC   vehicle_body_type STRING, driver_status STRING,
# MAGIC   created_at TIMESTAMP, updated_at TIMESTAMP,
# MAGIC   batch_id STRING, dw_loaded_at TIMESTAMP
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## The batch's changes
# MAGIC
# MAGIC The staging rows for this `batch_id`. A batch with no changes shows no rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC WHERE batch_id = :batch_id
# MAGIC ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply the batch with `MERGE`
# MAGIC
# MAGIC - A driver already in the table is updated, but only if the change is newer
# MAGIC   (`s.updated_at > t.updated_at`). An older or repeated change is skipped.
# MAGIC - A new driver is inserted.
# MAGIC
# MAGIC `created_at` is not updated: when the driver was created does not change.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd1 AS t
# MAGIC USING (
# MAGIC   -- only this batch's changes
# MAGIC   SELECT * FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC   WHERE batch_id = :batch_id
# MAGIC ) AS s
# MAGIC ON t.driver_id = s.driver_id
# MAGIC -- existing driver with a newer change: overwrite the values
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET
# MAGIC   t.driver_name = s.driver_name,
# MAGIC   t.license_number = s.license_number,
# MAGIC   t.phone_number = s.phone_number,
# MAGIC   t.home_zone_id = s.home_zone_id,
# MAGIC   t.vehicle_make = s.vehicle_make,
# MAGIC   t.vehicle_model = s.vehicle_model,
# MAGIC   t.vehicle_year = s.vehicle_year,
# MAGIC   t.vehicle_body_type = s.vehicle_body_type,
# MAGIC   t.driver_status = s.driver_status,
# MAGIC   t.updated_at = s.updated_at,
# MAGIC   t.batch_id = s.batch_id,
# MAGIC   t.dw_loaded_at = current_timestamp()
# MAGIC -- new driver: insert
# MAGIC WHEN NOT MATCHED THEN INSERT (
# MAGIC   driver_id, driver_name, license_number, phone_number, home_zone_id,
# MAGIC   vehicle_make, vehicle_model, vehicle_year, vehicle_body_type,
# MAGIC   driver_status, created_at, updated_at, batch_id, dw_loaded_at
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.driver_name, s.license_number, s.phone_number, s.home_zone_id,
# MAGIC   s.vehicle_make, s.vehicle_model, s.vehicle_year, s.vehicle_body_type,
# MAGIC   s.driver_status, s.created_at, s.updated_at, s.batch_id, current_timestamp()
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the table
# MAGIC
# MAGIC Compare the row count and the changed drivers with the table in Setup.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd1 ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC Each run merged one batch: changed drivers were overwritten and new drivers
# MAGIC were inserted. After `20260314_2300`, `dim_driver_scd1` has **12** drivers
# MAGIC with their latest details, including D008 as `Departed`.
# MAGIC
# MAGIC **Next:** `03 - SCD Type 3`
