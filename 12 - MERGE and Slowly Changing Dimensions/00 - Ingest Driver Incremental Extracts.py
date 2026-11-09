# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Ingest Driver Incremental Extracts
# MAGIC
# MAGIC RideEase's fleet system produces a daily CSV extract of changed drivers.
# MAGIC This notebook copies one extract from the course Git folder into landing,
# MAGIC then loads it into the staging Delta table `stg_fleet_drivers`.
# MAGIC
# MAGIC The copy simulates receiving the file from the fleet system.
# MAGIC
# MAGIC Run it from the course Git folder, once per batch, in order, before the SCD
# MAGIC notebooks.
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
# MAGIC Enter the batch in the `batch_id` widget, for example `20260305_2300`
# MAGIC (date and extract time). The cell stops if the course has no extract for
# MAGIC that batch, before anything is written.

# COMMAND ----------

import os
import shutil
from pathlib import Path

from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")  # noqa: F821

dbutils.widgets.text("batch_id", "20260301_2300", "Batch ID")  # noqa: F821
batch_id = dbutils.widgets.get("batch_id")  # noqa: F821

year, month, day = batch_id[0:4], batch_id[4:6], batch_id[6:8]
file_name = f"drivers_{batch_id}.csv"

repo = Path.cwd().parent
source_file = (
    f"{repo}/data/raw/rideease_fleet/drivers/incremental/"
    f"{year}/{month}/{day}/{file_name}"
)
landing_folder = (
    "/Volumes/rideshare_dev/landing/source_files/rideease_fleet/drivers/incremental/"
    f"{year}/{month}/{day}"
)

if not os.path.isfile(source_file):
    raise FileNotFoundError(f"No extract for batch {batch_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Land the extract
# MAGIC
# MAGIC Create the dated folder and copy the file into it. Rerunning the same batch
# MAGIC overwrites the same file.

# COMMAND ----------

os.makedirs(landing_folder, exist_ok=True)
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
# MAGIC   batch_id STRING, extract_date DATE, source_file STRING, ingested_at TIMESTAMP
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load the batch
# MAGIC
# MAGIC Read the landed file with an explicit schema and add the load columns.
# MAGIC `replaceWhere` overwrites only this batch's rows, so rerunning a batch
# MAGIC replaces it instead of adding duplicates (`ingested_at` gets the new time).

# COMMAND ----------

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

df = (
    df.withColumn("batch_id", F.lit(batch_id))
    .withColumn("extract_date", F.to_date(F.lit(f"{year}-{month}-{day}")))
    .withColumn("source_file", F.lit(file_name))
    .withColumn("ingested_at", F.current_timestamp())
)

(
    df.write.mode("overwrite")
    .option("replaceWhere", f"batch_id = '{batch_id}'")
    .saveAsTable("rideshare_dev.processed.stg_fleet_drivers")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the staging table
# MAGIC
# MAGIC Rows staged per batch so far. Header-only batches add no rows, so they do
# MAGIC not appear.
# MAGIC
# MAGIC | `batch_id` | Rows |
# MAGIC |---|---:|
# MAGIC | `20260301_2300` | 11 |
# MAGIC | `20260305_2300` | 3 |
# MAGIC | `20260307_2300` to `20260312_2300` | 1 each |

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
# MAGIC `stg_fleet_drivers`. After all batches up to `20260312_2300`, the table has
# MAGIC **20** rows.
# MAGIC
# MAGIC **Next:** `01 - MERGE and SCD Type 1` with the same `batch_id`.
