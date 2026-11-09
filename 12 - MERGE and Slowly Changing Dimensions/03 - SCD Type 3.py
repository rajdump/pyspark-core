# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - SCD Type 3
# MAGIC
# MAGIC SCD Type 3 keeps the current value and one previous value of a chosen
# MAGIC column, side by side in the same row. Here the column is the driver's home
# MAGIC zone. Other columns are overwritten, as in Type 1.
# MAGIC
# MAGIC In this notebook, merge one batch from `stg_fleet_drivers` into
# MAGIC `dim_driver_scd3` per run. Run notebook `01` with the same `batch_id` first,
# MAGIC or let notebook `00` run both.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Keep the current and previous home zone with one `MERGE`.
# MAGIC - See that a second change loses the oldest value.
# MAGIC - Rerun a batch without changing the result.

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
# MAGIC | 5 | `20260305_2300` | insert D011; D010 `Suspended`; D006 zone 19 → 17 | 12 |
# MAGIC | 6 | `20260306_2300` | none | 12 |
# MAGIC | 7 | `20260307_2300` | D002 phone | 12 |
# MAGIC | 8 | `20260308_2300` | D003 Honda City | 12 |
# MAGIC | 9 | `20260309_2300` | D010 `Active` | 12 |
# MAGIC | 10 | `20260310_2300` | D006 zone 17 → 10 | 12 |
# MAGIC | 11 | `20260311_2300` | D006 phone | 12 |
# MAGIC | 12 | `20260312_2300` | D008 `Departed` | 12 |
# MAGIC | 13 | `20260313_2300` | none | 12 |
# MAGIC | 14 | `20260314_2300` | none | 12 |

# COMMAND ----------

# Creates the Batch ID box; the SQL cells read it as :batch_id.
dbutils.widgets.text("batch_id", "20260301_2300", "Batch ID")  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create `dim_driver_scd3`
# MAGIC
# MAGIC The driver columns, with `previous_home_zone_id` next to `home_zone_id`.
# MAGIC Runs once; later runs reuse the table.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS rideshare_dev.processed.dim_driver_scd3 (
# MAGIC   driver_id STRING, driver_name STRING, license_number STRING,
# MAGIC   phone_number STRING,
# MAGIC   home_zone_id INT, previous_home_zone_id INT,
# MAGIC   vehicle_make STRING, vehicle_model STRING, vehicle_year INT,
# MAGIC   vehicle_body_type STRING, driver_status STRING,
# MAGIC   created_at TIMESTAMP, updated_at TIMESTAMP,
# MAGIC   batch_id STRING, dw_loaded_at TIMESTAMP
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply the batch with `MERGE`
# MAGIC
# MAGIC When the home zone changes, the current zone moves to
# MAGIC `previous_home_zone_id` and the new zone becomes current. In `UPDATE SET`,
# MAGIC `t.home_zone_id` still means the value before the update.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd3 AS t
# MAGIC USING (
# MAGIC   -- only this batch's changes
# MAGIC   SELECT * FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC   WHERE batch_id = :batch_id
# MAGIC ) AS s
# MAGIC ON t.driver_id = s.driver_id
# MAGIC -- existing driver with a newer change
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET
# MAGIC   -- zone changed: the current zone becomes the previous zone
# MAGIC   t.previous_home_zone_id = CASE
# MAGIC     WHEN s.home_zone_id <> t.home_zone_id THEN t.home_zone_id
# MAGIC     ELSE t.previous_home_zone_id
# MAGIC   END,
# MAGIC   t.home_zone_id = s.home_zone_id,
# MAGIC   -- all other columns: overwrite
# MAGIC   t.driver_name = s.driver_name,
# MAGIC   t.license_number = s.license_number,
# MAGIC   t.phone_number = s.phone_number,
# MAGIC   t.vehicle_make = s.vehicle_make,
# MAGIC   t.vehicle_model = s.vehicle_model,
# MAGIC   t.vehicle_year = s.vehicle_year,
# MAGIC   t.vehicle_body_type = s.vehicle_body_type,
# MAGIC   t.driver_status = s.driver_status,
# MAGIC   t.updated_at = s.updated_at,
# MAGIC   t.batch_id = s.batch_id,
# MAGIC   t.dw_loaded_at = current_timestamp()
# MAGIC -- new driver: insert, with no previous zone yet
# MAGIC WHEN NOT MATCHED THEN INSERT (
# MAGIC   driver_id, driver_name, license_number, phone_number,
# MAGIC   home_zone_id, previous_home_zone_id,
# MAGIC   vehicle_make, vehicle_model, vehicle_year, vehicle_body_type,
# MAGIC   driver_status, created_at, updated_at, batch_id, dw_loaded_at
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.driver_name, s.license_number, s.phone_number,
# MAGIC   s.home_zone_id, NULL,
# MAGIC   s.vehicle_make, s.vehicle_model, s.vehicle_year, s.vehicle_body_type,
# MAGIC   s.driver_status, s.created_at, s.updated_at, s.batch_id, current_timestamp()
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the table
# MAGIC
# MAGIC Watch D006: after `20260305_2300` the zones are 17 (current) and 19
# MAGIC (previous). After `20260310_2300` they are 10 and 17: zone 19 is gone.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd3 ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rerun check
# MAGIC
# MAGIC Run this notebook again with the same `batch_id`. The `MERGE` result shows
# MAGIC **0** updated and **0** inserted rows, and D006's previous zone does not
# MAGIC change: the batch is no newer than the rows already in the table.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC Each run merged one batch: the home zone kept one previous value, and the
# MAGIC other columns were overwritten. After `20260314_2300`, `dim_driver_scd3` has
# MAGIC **12** drivers; D006 shows zone 10 with previous zone 17.
# MAGIC
# MAGIC **Next:** `04 - SCD Type 2`
