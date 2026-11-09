# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - MERGE and SCD Type 1
# MAGIC
# MAGIC `MERGE` compares source rows with a target table using a matching key.
# MAGIC It can update existing rows, insert missing rows, and delete matched rows.
# MAGIC
# MAGIC SCD Type 1 replaces old attribute values with new ones. The table keeps
# MAGIC one row per driver with their latest details.
# MAGIC
# MAGIC In this notebook, apply one day of driver changes from `stg_fleet_drivers`
# MAGIC to `dim_driver_scd1` per run. You choose the day with the `extract_date`
# MAGIC widget, as a daily job would pass its run date.
# MAGIC
# MAGIC Run notebook `00` first.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Pass the extract date to a notebook with a widget.
# MAGIC - Update and insert rows with one `MERGE`.
# MAGIC - Apply SCD Type 1 by replacing changed driver details.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Create the `extract_date` widget. It appears at the top of the notebook.
# MAGIC
# MAGIC - Run the dates in order: **2026-03-01**, then 03-05, 03-07, 03-08, 03-09,
# MAGIC   03-10, 03-11, 03-12. The other days have no changes.
# MAGIC - Set the widget panel to **Do Nothing** (gear icon), so cells run only
# MAGIC   when you run them.
# MAGIC - Running **2026-03-01** starts the table over.

# COMMAND ----------

dbutils.widgets.text("extract_date", "2026-03-01", "Extract date")  # noqa: F821

if dbutils.widgets.get("extract_date") == "2026-03-01":  # noqa: F821
    spark.sql("DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd1")  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create `dim_driver_scd1`
# MAGIC
# MAGIC Create the table empty, with the same columns as the driver extract. The
# MAGIC 1 March `MERGE` loads the first drivers.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS rideshare_dev.processed.dim_driver_scd1 (
# MAGIC   driver_id STRING,
# MAGIC   driver_name STRING,
# MAGIC   license_number STRING,
# MAGIC   phone_number STRING,
# MAGIC   home_zone_id INT,
# MAGIC   vehicle_make STRING,
# MAGIC   vehicle_model STRING,
# MAGIC   vehicle_year INT,
# MAGIC   vehicle_body_type STRING,
# MAGIC   driver_status STRING,
# MAGIC   created_at TIMESTAMP,
# MAGIC   updated_at TIMESTAMP
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## The day's changes
# MAGIC
# MAGIC The staging rows for the selected `extract_date`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC WHERE extract_date = to_date(:extract_date)
# MAGIC ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply the changes with `MERGE`
# MAGIC
# MAGIC - A driver already in the table is updated with the new values.
# MAGIC - A new driver is inserted.
# MAGIC
# MAGIC The table mirrors the source. D008 departs on 12 March: the source keeps
# MAGIC her row with `driver_status = 'Departed'`, so the table does too.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd1 AS t
# MAGIC USING (
# MAGIC   SELECT * FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC   WHERE extract_date = to_date(:extract_date)
# MAGIC ) AS s
# MAGIC ON t.driver_id = s.driver_id
# MAGIC WHEN MATCHED THEN UPDATE SET
# MAGIC   t.driver_name = s.driver_name,
# MAGIC   t.license_number = s.license_number,
# MAGIC   t.phone_number = s.phone_number,
# MAGIC   t.home_zone_id = s.home_zone_id,
# MAGIC   t.vehicle_make = s.vehicle_make,
# MAGIC   t.vehicle_model = s.vehicle_model,
# MAGIC   t.vehicle_year = s.vehicle_year,
# MAGIC   t.vehicle_body_type = s.vehicle_body_type,
# MAGIC   t.driver_status = s.driver_status,
# MAGIC   t.created_at = s.created_at,
# MAGIC   t.updated_at = s.updated_at
# MAGIC WHEN NOT MATCHED THEN INSERT (
# MAGIC   driver_id, driver_name, license_number, phone_number, home_zone_id,
# MAGIC   vehicle_make, vehicle_model, vehicle_year, vehicle_body_type,
# MAGIC   driver_status, created_at, updated_at
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.driver_name, s.license_number, s.phone_number, s.home_zone_id,
# MAGIC   s.vehicle_make, s.vehicle_model, s.vehicle_year, s.vehicle_body_type,
# MAGIC   s.driver_status, s.created_at, s.updated_at
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the table
# MAGIC
# MAGIC Expected result after each date:
# MAGIC
# MAGIC | `extract_date` | `MERGE` action | Rows after |
# MAGIC |---|---|---:|
# MAGIC | 2026-03-01 | insert 11 drivers | 11 |
# MAGIC | 2026-03-05 | insert D011; update D010 (`Suspended`) and D006 (zone 17) | 12 |
# MAGIC | 2026-03-07 | update D002 (phone) | 12 |
# MAGIC | 2026-03-08 | update D003 (Honda City) | 12 |
# MAGIC | 2026-03-09 | update D010 (`Active`) | 12 |
# MAGIC | 2026-03-10 | update D006 (zone 10) | 12 |
# MAGIC | 2026-03-11 | update D006 (phone) | 12 |
# MAGIC | 2026-03-12 | update D008 (`Departed`) | 12 |

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd1 ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC Each run applied one day of changes with one `MERGE`. Changed drivers were
# MAGIC overwritten and new drivers were inserted. After 2026-03-12,
# MAGIC `dim_driver_scd1` has **12** drivers with their latest details, including
# MAGIC D008 as `Departed`.
# MAGIC
# MAGIC **Next:** `02 - SCD Type 3`
