# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 - Run Daily Driver Batch
# MAGIC
# MAGIC This notebook processes RideEase's daily driver data through 
# MAGIC SCD Type 1, Type 2 and Type 3 using a single batch ID.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Process daily driver batches in chronological order.
# MAGIC - Compare how each SCD type handles the same driver changes.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Run the next cell once. A **Batch ID** box appears at the top of the
# MAGIC notebook. Enter one batch per run, in this order:
# MAGIC
# MAGIC | Run | `batch_id` | Change in the extract | Type 1 and Type 3 | Type 2 |
# MAGIC |---:|---|---|---|---|
# MAGIC | 1 | `20260301_2300` | first extract: 11 drivers | insert 11 | insert 11 |
# MAGIC | 2 | `20260302_2300` | none | — | — |
# MAGIC | 3 | `20260303_2300` | none | — | — |
# MAGIC | 4 | `20260304_2300` | none | — | — |
# MAGIC | 5 | `20260305_2300` | D011 joins; D010 `Suspended`; D006 zone 19 → 17 | insert D011; update D010, D006 | insert D011; new versions for D010, D006 |
# MAGIC | 6 | `20260306_2300` | none | — | — |
# MAGIC | 7 | `20260307_2300` | D002 phone | update D002 | new version for D002 |
# MAGIC | 8 | `20260308_2300` | D003 vehicle → Honda City | update D003 | new version for D003 |
# MAGIC | 9 | `20260309_2300` | D010 `Active` again | update D010 | new version for D010 |
# MAGIC | 10 | `20260310_2300` | D006 zone 17 → 10 | update D006 | new version for D006 |
# MAGIC | 11 | `20260311_2300` | D006 phone | update D006 | new version for D006 |
# MAGIC | 12 | `20260312_2300` | D008 `Departed` | update D008 | new version for D008 |
# MAGIC | 13 | `20260313_2300` | none | — | — |
# MAGIC | 14 | `20260314_2300` | none | — | — |
# MAGIC
# MAGIC After run 14: Type 1 and Type 3 have 12 rows; Type 2 has 20 rows, 12 current.

# COMMAND ----------

# Creates a text widget to select the daily batch to process without changing the code.
dbutils.widgets.text("batch_id", "20260301_2300", "Batch ID")  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the notebooks

# COMMAND ----------

batch_id = dbutils.widgets.get("batch_id")

# Run the notebooks in sequence using the same batch ID.
for notebook in [
    "./01 - Ingest Driver Incremental Extracts",
    "./02 - MERGE and SCD Type 1",
    "./03 - SCD Type 3",
    "./04 - SCD Type 2",
]:
    dbutils.notebook.run(notebook, 600, {"batch_id": batch_id})
    print("Completed:", notebook)

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## Check the staging table

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check the number of records loaded for each batch.
# MAGIC SELECT batch_id, COUNT(*) AS row_count
# MAGIC FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC GROUP BY batch_id
# MAGIC ORDER BY batch_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- View staging records in batch order.
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC ORDER BY batch_id, driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compare the SCD tables
# MAGIC
# MAGIC Compare how SCD Types 1, 2 and 3 store the driver changes from the selected batch. Type 1 and Type 3 show the latest driver information, while Type 2 shows all historical versions, including the current version.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SCD Type 1: Show the current values of drivers in the selected batch.
# MAGIC SELECT driver_id, home_zone_id, vehicle_model, driver_status, phone_number
# MAGIC FROM rideshare_dev.processed.dim_driver_scd1
# MAGIC WHERE driver_id IN (
# MAGIC     SELECT driver_id
# MAGIC     FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC     WHERE batch_id = :batch_id
# MAGIC )
# MAGIC ORDER BY driver_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SCD Type 3: Show the current values and previous home zone of drivers in the selected batch.
# MAGIC SELECT driver_id, home_zone_id, previous_home_zone_id, vehicle_model,
# MAGIC     driver_status, phone_number
# MAGIC FROM rideshare_dev.processed.dim_driver_scd3
# MAGIC WHERE driver_id IN (
# MAGIC     SELECT driver_id
# MAGIC     FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC     WHERE batch_id = :batch_id
# MAGIC )
# MAGIC ORDER BY driver_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SCD Type 2: Show all historical and current versions of drivers in the selected batch.
# MAGIC SELECT driver_id, home_zone_id, vehicle_model, driver_status, phone_number,
# MAGIC     effective_start_date, effective_end_date, is_current
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2
# MAGIC WHERE driver_id IN (
# MAGIC     SELECT driver_id
# MAGIC     FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC     WHERE batch_id = :batch_id
# MAGIC )
# MAGIC ORDER BY driver_id, effective_start_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rerun check
# MAGIC
# MAGIC Rerun this notebook with the same `batch_id`.
# MAGIC
# MAGIC Expected results:
# MAGIC
# MAGIC - Staging: The batch is replaced without creating duplicate records.
# MAGIC - SCD Type 1: No records updated or inserted.
# MAGIC - SCD Type 3: No records updated or inserted.
# MAGIC - SCD Type 2: No versions closed or inserted.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC Each run ingests and processes one daily batch through all three SCD types.
# MAGIC Repeat for each batch in chronological order up to `20260314_2300`.