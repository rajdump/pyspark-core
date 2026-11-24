# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 - SCD Type 2
# MAGIC
# MAGIC This notebook processes a daily driver batch from `stg_fleet_drivers`
# MAGIC into `dim_driver_scd2`, preserving historical and current versions
# MAGIC of each driver.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Close the current version when a tracked attribute changes.
# MAGIC - Insert new drivers and new versions of existing drivers.
# MAGIC - Preserve historical attribute values and ingestion metadata.

# COMMAND ----------

# Creates the Batch ID box; the SQL cells read it as :batch_id.
dbutils.widgets.text("batch_id", "20260301_2300", "Batch ID")  # noqa: F821

# COMMAND ----------

# MAGIC %sql
# MAGIC -- updated_at is UTC; to_date uses this session's time zone
# MAGIC SET TIME ZONE 'UTC'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create `dim_driver_scd2`

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create the SCD Type 2 Delta table if it does not exist.
# MAGIC CREATE TABLE IF NOT EXISTS rideshare_dev.processed.dim_driver_scd2 (
# MAGIC     -- Surrogate key: unique for each driver version
# MAGIC     driver_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     driver_id STRING,
# MAGIC     driver_name STRING,
# MAGIC     license_number STRING,
# MAGIC     phone_number STRING,
# MAGIC     home_zone_id INT,
# MAGIC     vehicle_make STRING,
# MAGIC     vehicle_model STRING,
# MAGIC     vehicle_year INT,
# MAGIC     vehicle_body_type STRING,
# MAGIC     driver_status STRING,
# MAGIC     -- SCD Type 2 history columns
# MAGIC     effective_start_date DATE,
# MAGIC     effective_end_date DATE,
# MAGIC     is_current BOOLEAN,
# MAGIC     -- Source timestamps
# MAGIC     created_at TIMESTAMP,
# MAGIC     updated_at TIMESTAMP,
# MAGIC     -- Load metadata for each version
# MAGIC     batch_id STRING,
# MAGIC     dw_loaded_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: close changed versions
# MAGIC
# MAGIC A newer row with a different value closes the current row. Its driver
# MAGIC values, `batch_id`, and `dw_loaded_at` stay as they were. A day with no
# MAGIC changes closes nothing.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Close the current version when a newer record contains changed attributes.
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd2 AS t
# MAGIC USING (
# MAGIC     SELECT *
# MAGIC     FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC     WHERE batch_id = :batch_id
# MAGIC ) AS s
# MAGIC ON t.driver_id = s.driver_id AND t.is_current
# MAGIC
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at AND (
# MAGIC     s.driver_name IS DISTINCT FROM t.driver_name
# MAGIC     OR s.license_number IS DISTINCT FROM t.license_number
# MAGIC     OR s.phone_number IS DISTINCT FROM t.phone_number
# MAGIC     OR s.home_zone_id IS DISTINCT FROM t.home_zone_id
# MAGIC     OR s.vehicle_make IS DISTINCT FROM t.vehicle_make
# MAGIC     OR s.vehicle_model IS DISTINCT FROM t.vehicle_model
# MAGIC     OR s.vehicle_year IS DISTINCT FROM t.vehicle_year
# MAGIC     OR s.vehicle_body_type IS DISTINCT FROM t.vehicle_body_type
# MAGIC     OR s.driver_status IS DISTINCT FROM t.driver_status
# MAGIC )
# MAGIC THEN UPDATE SET
# MAGIC     t.effective_end_date = to_date(s.updated_at),
# MAGIC     t.is_current = false

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: insert new versions and new drivers
# MAGIC
# MAGIC Insert a current row for drivers closed in step 1, and for new drivers. A
# MAGIC rerun inserts nothing.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Insert new drivers and new versions of existing drivers.
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2 (
# MAGIC     driver_id, driver_name, license_number, phone_number, home_zone_id,
# MAGIC     vehicle_make, vehicle_model, vehicle_year, vehicle_body_type, driver_status,
# MAGIC     effective_start_date, effective_end_date, is_current,
# MAGIC     created_at, updated_at, batch_id, dw_loaded_at
# MAGIC )
# MAGIC SELECT
# MAGIC     s.driver_id, s.driver_name, s.license_number, s.phone_number, s.home_zone_id,
# MAGIC     s.vehicle_make, s.vehicle_model, s.vehicle_year, s.vehicle_body_type,
# MAGIC     s.driver_status,
# MAGIC     to_date(s.updated_at), NULL, true,
# MAGIC     s.created_at, s.updated_at, s.batch_id, current_timestamp()
# MAGIC FROM rideshare_dev.processed.stg_fleet_drivers AS s
# MAGIC WHERE s.batch_id = :batch_id
# MAGIC     AND NOT EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM rideshare_dev.processed.dim_driver_scd2 AS d
# MAGIC         WHERE d.driver_id = s.driver_id
# MAGIC             AND (d.is_current OR d.updated_at >= s.updated_at)
# MAGIC     )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC Each run closes changed driver versions and inserts new versions,
# MAGIC preserving historical and current driver information in `dim_driver_scd2`.
# MAGIC
# MAGIC **Next:** Process the remaining batches using `00 - Run Daily Driver Batch`.