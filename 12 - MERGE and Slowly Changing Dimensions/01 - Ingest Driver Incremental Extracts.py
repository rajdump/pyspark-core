# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Ingest Driver Incremental Extracts
# MAGIC
# MAGIC RideEase's fleet system produces a daily CSV extract of changed drivers.
# MAGIC This notebook copies one extract from the course Git folder into landing,
# MAGIC then loads it into the staging Delta table `stg_fleet_drivers`.
# MAGIC
# MAGIC The copy simulates receiving the file from the fleet system.
# MAGIC
# MAGIC Run it from the course Git folder, once per batch, in order. Notebook `00`
# MAGIC runs it for you with the same `batch_id`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Pass a batch ID to a notebook with a widget.
# MAGIC - Land a daily extract in a dated folder.
# MAGIC - Load one batch into a staging Delta table without duplicating rows on rerun.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Run the next cell once. A **Batch ID** box appears at the top of the
# MAGIC notebook. Enter one batch per run, in this order:
# MAGIC
# MAGIC | Run | `batch_id` | Driver changes |
# MAGIC |---:|---|---:|
# MAGIC | 1 | `20260301_2300` | 11 (first extract) |
# MAGIC | 2 | `20260302_2300` | 0 |
# MAGIC | 3 | `20260303_2300` | 0 |
# MAGIC | 4 | `20260304_2300` | 0 |
# MAGIC | 5 | `20260305_2300` | 3 |
# MAGIC | 6 | `20260306_2300` | 0 |
# MAGIC | 7 | `20260307_2300` | 1 |
# MAGIC | 8 | `20260308_2300` | 1 |
# MAGIC | 9 | `20260309_2300` | 1 |
# MAGIC | 10 | `20260310_2300` | 1 |
# MAGIC | 11 | `20260311_2300` | 1 |
# MAGIC | 12 | `20260312_2300` | 1 |
# MAGIC | 13 | `20260313_2300` | 0 |
# MAGIC | 14 | `20260314_2300` | 0 |
# MAGIC
# MAGIC A batch with 0 changes still has a file (header only), as a nightly
# MAGIC extract would.

# COMMAND ----------

import os
import shutil
from pathlib import Path

from pyspark.sql import functions as F

# The extract timestamps are UTC.
spark.conf.set("spark.sql.session.timeZone", "UTC")  # noqa: F821

# COMMAND ----------

# Creates the Batch ID box; the default is the first batch.
dbutils.widgets.text("batch_id", "20260301_2300", "Batch ID")  # noqa: F821
batch_id = dbutils.widgets.get("batch_id")  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC Build the source and landing paths for this batch, then stop if the course
# MAGIC has no extract for the batch, before anything is written.

# COMMAND ----------

# 20260305_2300 -> 2026/03/05 and drivers_20260305_2300.csv
day_folder = f"{batch_id[0:4]}/{batch_id[4:6]}/{batch_id[6:8]}"
file_name = f"drivers_{batch_id}.csv"

source_file = (
    f"{Path.cwd().parent}/data/raw/rideease_fleet/drivers/incremental/"
    f"{day_folder}/{file_name}"
)
landing_folder = (
    "/Volumes/rideshare_dev/landing/source_files/rideease_fleet/drivers/incremental/"
    f"{day_folder}"
)

# COMMAND ----------

# Stop here if the course has no extract for this batch.
if not os.path.isfile(source_file):
    raise FileNotFoundError(f"No extract for batch {batch_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Land the extract
# MAGIC
# MAGIC Copy the file into its dated landing folder. A rerun overwrites the same
# MAGIC file.

# COMMAND ----------

os.makedirs(landing_folder, exist_ok=True)  # creates 2026/03/05/ if missing
shutil.copy(source_file, landing_folder)
print(os.listdir(landing_folder))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the staging table
# MAGIC
# MAGIC The 12 driver columns, plus four load columns. Runs once; later runs reuse
# MAGIC the table.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS rideshare_dev.processed.stg_fleet_drivers (
# MAGIC   driver_id STRING, driver_name STRING, license_number STRING,
# MAGIC   phone_number STRING, home_zone_id INT,
# MAGIC   vehicle_make STRING, vehicle_model STRING, vehicle_year INT,
# MAGIC   vehicle_body_type STRING, driver_status STRING,
# MAGIC   created_at TIMESTAMP, updated_at TIMESTAMP,
# MAGIC   -- load columns
# MAGIC   batch_id STRING, extract_date DATE, source_file STRING, ingested_at TIMESTAMP
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load the batch
# MAGIC
# MAGIC Read the landed file with an explicit schema, add the load columns, and
# MAGIC write it to staging.

# COMMAND ----------

# CSV has no column types, so the schema is given explicitly.
df = (
    spark.read.schema(  # noqa: F821
        "driver_id STRING, driver_name STRING, license_number STRING, "
        "phone_number STRING, home_zone_id INT, vehicle_make STRING, "
        "vehicle_model STRING, vehicle_year INT, vehicle_body_type STRING, "
        "driver_status STRING, created_at TIMESTAMP, updated_at TIMESTAMP"
    )
    .option("header", True)
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .csv(f"{landing_folder}/{file_name}")
)

# COMMAND ----------

# Load columns: which batch, which day, which file, and when it was loaded.
df = (
    df.withColumn("batch_id", F.lit(batch_id))
    .withColumn("extract_date", F.to_date(F.lit(batch_id[0:8]), "yyyyMMdd"))
    .withColumn("source_file", F.lit(file_name))
    .withColumn("ingested_at", F.current_timestamp())
)

# COMMAND ----------

# replaceWhere overwrites only this batch's rows: a rerun replaces the batch
# instead of adding duplicates.
(
    df.write.mode("overwrite")
    .option("replaceWhere", f"batch_id = '{batch_id}'")
    .saveAsTable("rideshare_dev.processed.stg_fleet_drivers")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the staging table
# MAGIC
# MAGIC Rows staged per batch so far. Batches with 0 changes add no rows, so they
# MAGIC do not appear.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT batch_id, count(*) AS row_count
# MAGIC FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC GROUP BY batch_id
# MAGIC ORDER BY batch_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC One run landed one extract in its dated folder and loaded its rows into
# MAGIC `stg_fleet_drivers`. After all 14 batches, the table has **20** rows.
# MAGIC
# MAGIC **Next:** `02 - MERGE and SCD Type 1` with the same `batch_id`.
