# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Prepare Driver Data
# MAGIC
# MAGIC Setup notebook for Module 12. It builds the two driver tables that the
# MAGIC lessons in this module read.
# MAGIC
# MAGIC Run this notebook before notebook `01`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Build a table with one row per driver from `drivers_flat`.
# MAGIC - Create a small change batch for the SCD lessons.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC This notebook builds two tables:
# MAGIC
# MAGIC - `driver_base` — one row per driver, built from Module 6's curated
# MAGIC   `drivers_flat`.
# MAGIC - `driver_change_batch` — two driver changes that take effect on
# MAGIC   8 March 2026.
# MAGIC
# MAGIC It reads `curated/drivers_flat/`, written by Module 6 notebook `02`. Run
# MAGIC this notebook again whenever you want to rebuild both tables from scratch.

# COMMAND ----------

from pyspark.sql import functions as F

curated_root = "/Volumes/rideshare_dev/processed/output_files/curated"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build `driver_base`
# MAGIC
# MAGIC `drivers_flat` has one row per driver **and trip**. Keep only the driver
# MAGIC columns and remove duplicates to get one row per driver. Expect **12**
# MAGIC rows.

# COMMAND ----------

drivers_flat = spark.read.format("parquet").load(f"{curated_root}/drivers_flat")  # noqa: F821

driver_columns = [
    "driver_id",
    "driver_name",
    "license_number",
    "vehicle_make",
    "vehicle_model",
    "vehicle_year",
    "vehicle_body_type",
]

driver_base = drivers_flat.select(*driver_columns).distinct()

driver_base.write.mode("overwrite").saveAsTable("rideshare_dev.processed.driver_base")

# COMMAND ----------

display(spark.table("rideshare_dev.processed.driver_base").orderBy("driver_id"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build `driver_change_batch`
# MAGIC
# MAGIC Two changes take effect on **8 March 2026**:
# MAGIC
# MAGIC - **D003 (Amit Patel)** switches from a Maruti Ertiga to a Honda City.
# MAGIC   This is a scripted lab change. The car values (Honda, City, 2023,
# MAGIC   Sedan) are copied from **D002 (Priya Sharma)**.
# MAGIC - **D012 (Deepa Joshi)** is copied from `driver_base` unchanged. The
# MAGIC   lesson tables start without her, so this batch can insert her.
# MAGIC
# MAGIC Expect **2** rows.

# COMMAND ----------

driver_base = spark.table("rideshare_dev.processed.driver_base")  # noqa: F821

d003_new_car = (
    driver_base.filter(F.col("driver_id") == "D003")
    .withColumns({
        "vehicle_make": F.lit("Honda"),
        "vehicle_model": F.lit("City"),
        "vehicle_year": F.lit(2023).cast("long"),
        "vehicle_body_type": F.lit("Sedan"),
    })
)

d012_row = driver_base.filter(F.col("driver_id") == "D012")

driver_change_batch = (
    d003_new_car.unionByName(d012_row)
    .withColumn("effective_from", F.lit("2026-03-08").cast("date"))
)

driver_change_batch.write.mode("overwrite").saveAsTable(
    "rideshare_dev.processed.driver_change_batch"
)

# COMMAND ----------

display(  # noqa: F821
    spark.table("rideshare_dev.processed.driver_change_batch")  # noqa: F821
    .orderBy("driver_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC This notebook built the two driver tables that the Module 12 lessons read:
# MAGIC
# MAGIC | Table | Rows |
# MAGIC |---|---:|
# MAGIC | `driver_base` | 12 |
# MAGIC | `driver_change_batch` | 2 |
# MAGIC
# MAGIC **Next:** `01 - MERGE and SCD Type 1`
