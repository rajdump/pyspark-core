# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 - SCD Type 3
# MAGIC
# MAGIC This notebook uses `MERGE` to process a daily driver batch from
# MAGIC `stg_fleet_drivers` into `dim_driver_scd3`, maintaining the current
# MAGIC and previous home zone in the same row.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Update existing drivers and insert new drivers using `MERGE`.
# MAGIC - Retain the previous home zone when the home zone changes.
# MAGIC - Update other driver attributes using SCD Type 1 behaviour.

# COMMAND ----------

# Creates the Batch ID box; the SQL cells read it as :batch_id.
dbutils.widgets.text("batch_id", "20260301_2300", "Batch ID")  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create `dim_driver_scd3`

# COMMAND ----------

# MAGIC %sql
# MAGIC -- runs once; later runs reuse the table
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
# MAGIC -- (an older or repeated change is skipped)
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET
# MAGIC   -- zone changed: the current zone becomes the previous zone
# MAGIC   -- (t.home_zone_id is still the value before this update)
# MAGIC   -- IS DISTINCT FROM: like <>, but a change to or from NULL also counts
# MAGIC   t.previous_home_zone_id = CASE
# MAGIC     WHEN s.home_zone_id IS DISTINCT FROM t.home_zone_id THEN t.home_zone_id
# MAGIC     ELSE t.previous_home_zone_id  -- zone unchanged: keep the previous zone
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
# MAGIC ## Summary
# MAGIC
# MAGIC Each run maintains the current and previous home zone while
# MAGIC overwriting other changed attributes in `dim_driver_scd3`.
# MAGIC
# MAGIC **Next:** `04 - SCD Type 2`