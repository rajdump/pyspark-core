# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Run Daily Driver Batch
# MAGIC
# MAGIC Runs one batch through the whole module, as a nightly job would: ingest the
# MAGIC extract (notebook `01`), then apply it to each SCD table. Enter the batch
# MAGIC once and run the batches in order.
# MAGIC
# MAGIC For the first batch, run notebooks `01` to `04` one by one to see each
# MAGIC step. Use this notebook for the rest. To start over, run notebook `99`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Run several notebooks in order with one parameter.
# MAGIC - Compare how each SCD table stores the same change.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Run the next cell once. A **Batch ID** box appears at the top of the
# MAGIC notebook. Enter one batch per run, in this order:
# MAGIC
# MAGIC | Run | `batch_id` | Driver changes |
# MAGIC |---:|---|---|
# MAGIC | 1 | `20260301_2300` | first extract: 11 drivers |
# MAGIC | 2 | `20260302_2300` | none |
# MAGIC | 3 | `20260303_2300` | none |
# MAGIC | 4 | `20260304_2300` | none |
# MAGIC | 5 | `20260305_2300` | D011 joins; D010 `Suspended`; D006 zone 17 |
# MAGIC | 6 | `20260306_2300` | none |
# MAGIC | 7 | `20260307_2300` | D002 phone |
# MAGIC | 8 | `20260308_2300` | D003 Honda City |
# MAGIC | 9 | `20260309_2300` | D010 `Active` |
# MAGIC | 10 | `20260310_2300` | D006 zone 10 |
# MAGIC | 11 | `20260311_2300` | D006 phone |
# MAGIC | 12 | `20260312_2300` | D008 `Departed` |
# MAGIC | 13 | `20260313_2300` | none |
# MAGIC | 14 | `20260314_2300` | none |

# COMMAND ----------

# Creates the Batch ID box; the default is the first batch.
dbutils.widgets.text("batch_id", "20260301_2300", "Batch ID")  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the notebooks
# MAGIC
# MAGIC Each notebook runs in order and gets the same `batch_id` in its own widget.
# MAGIC If one fails, the run stops there.

# COMMAND ----------

for notebook in [
    "./01 - Ingest Driver Incremental Extracts",
    "./02 - MERGE and SCD Type 1",
    "./03 - SCD Type 3",
    "./04 - SCD Type 2",
]:
    # 600 = time limit in seconds for each notebook
    dbutils.notebook.run(  # noqa: F821
        notebook, 600, {"batch_id": dbutils.widgets.get("batch_id")}  # noqa: F821
    )
    print("Done:", notebook)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compare the SCD tables
# MAGIC
# MAGIC The drivers changed in this batch, as each SCD table now stores them. For
# MAGIC example, after `20260310_2300` D006 has one row with zone 10 in Type 1, zone
# MAGIC 10 with previous zone 17 in Type 3, and three versions in Type 2. After
# MAGIC `20260312_2300` D008 shows `Departed` in Type 1 and Type 3; in Type 2 her
# MAGIC last row stays `Active` and ends on `2026-03-12`. A batch with no changes
# MAGIC shows no rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Type 1: one row per driver, latest values
# MAGIC SELECT driver_id, home_zone_id, vehicle_model, driver_status, phone_number
# MAGIC FROM rideshare_dev.processed.dim_driver_scd1
# MAGIC WHERE driver_id IN (
# MAGIC   SELECT driver_id FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC   WHERE batch_id = :batch_id
# MAGIC )
# MAGIC ORDER BY driver_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Type 3: one row per driver, current and previous home zone
# MAGIC SELECT driver_id, home_zone_id, previous_home_zone_id, vehicle_model,
# MAGIC   driver_status, phone_number
# MAGIC FROM rideshare_dev.processed.dim_driver_scd3
# MAGIC WHERE driver_id IN (
# MAGIC   SELECT driver_id FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC   WHERE batch_id = :batch_id
# MAGIC )
# MAGIC ORDER BY driver_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Type 2: every version of those drivers, not only this batch's rows
# MAGIC SELECT driver_id, home_zone_id, vehicle_model, driver_status, phone_number,
# MAGIC   effective_start_date, effective_end_date, is_current
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2
# MAGIC WHERE driver_id IN (
# MAGIC   SELECT driver_id FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC   WHERE batch_id = :batch_id
# MAGIC )
# MAGIC ORDER BY driver_id, effective_start_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC One run ingested one batch and applied it to the SCD tables. Repeat for the
# MAGIC next `batch_id`, in order, up to `20260314_2300`.
