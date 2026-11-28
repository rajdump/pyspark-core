# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - Ingest Driver Incremental Extracts
# MAGIC
# MAGIC RideEase's fleet system produces a daily CSV extract containing new
# MAGIC and updated driver records.
# MAGIC
# MAGIC This notebook copies the daily extract from the course Git folder
# MAGIC to the ADLS landing folder, simulating file delivery from the source
# MAGIC fleet system, and loads it into the staging Delta table `stg_fleet_drivers`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Copy a daily extract to the landing folder.
# MAGIC - Load the selected batch into a staging Delta table.
# MAGIC - Prevent duplicate records when rerunning the same batch.

# COMMAND ----------

import os
import shutil
from pathlib import Path
from pyspark.sql import functions as F

# Set the Spark session time zone to UTC.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# Create a text widget and retrieve the selected batch ID.
dbutils.widgets.text("batch_id", "20260301_2300", "Batch ID")
batch_id = dbutils.widgets.get("batch_id")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Find the extract

# COMMAND ----------

# Derive the date folder and file name from the batch ID.
day_folder = f"{batch_id[:4]}/{batch_id[4:6]}/{batch_id[6:8]}"
file_name = f"drivers_{batch_id}.csv"

# Source file in the course Git folder.
source_file = (
    Path.cwd().parents[1]
    / "data/raw/rideease_fleet/drivers/incremental"
    / day_folder
    / file_name
)

# Destination folder in ADLS, accessed through a Unity Catalog volume.
landing_folder = (
    Path("/Volumes/rideshare_dev/landing/source_files/rideease_fleet/drivers/incremental")
    / day_folder
)

print("Source file:", source_file)
print("Destination folder:", landing_folder)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Land the extract

# COMMAND ----------

# Create the landing folder if it does not exist.
os.makedirs(landing_folder, exist_ok=True)

# Copy the extract to landing, overwriting the file on rerun.
shutil.copy(source_file, landing_folder)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the staging table

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create the staging Delta table if it does not exist.
# MAGIC CREATE TABLE IF NOT EXISTS rideshare_dev.processed.stg_fleet_drivers (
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
# MAGIC     created_at TIMESTAMP,
# MAGIC     updated_at TIMESTAMP,
# MAGIC     -- Ingestion metadata
# MAGIC     batch_id STRING,
# MAGIC     extract_date DATE,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load the batch

# COMMAND ----------

# Read the CSV extract using an explicit schema.
df = (
    spark.read.schema(
        """
        driver_id STRING,
        driver_name STRING,
        license_number STRING,
        phone_number STRING,
        home_zone_id INT,
        vehicle_make STRING,
        vehicle_model STRING,
        vehicle_year INT,
        vehicle_body_type STRING,
        driver_status STRING,
        created_at TIMESTAMP,
        updated_at TIMESTAMP
        """
    )
    .option("header", True)
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .csv(f"{landing_folder}/{file_name}")
)

display(df)

# COMMAND ----------

# Add ingestion metadata to the DataFrame.
df = (
    df.withColumn("batch_id", F.lit(batch_id))
    .withColumn("extract_date", F.to_date(F.lit(batch_id[:8]), "yyyyMMdd"))
    .withColumn("source_file", F.lit(file_name))
    .withColumn("ingested_at", F.current_timestamp())
)

# COMMAND ----------

# Overwrite only the selected batch to prevent duplicates on rerun.
(
    df.write.mode("overwrite")
    .option("replaceWhere", f"batch_id = '{batch_id}'")
    .saveAsTable("rideshare_dev.processed.stg_fleet_drivers")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC Each run copies one daily extract to the ADLS landing folder and loads
# MAGIC it into the staging Delta table `stg_fleet_drivers` without duplicating
# MAGIC records on rerun.
# MAGIC
# MAGIC **Next:** `02 - MERGE and SCD Type 1`