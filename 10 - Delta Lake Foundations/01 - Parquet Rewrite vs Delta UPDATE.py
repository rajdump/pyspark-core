# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - Parquet Rewrite vs Delta UPDATE
# MAGIC
# MAGIC Isolated folders: why a one-row fare correction is a full Parquet rewrite,
# MAGIC then the same correction as a Delta `UPDATE`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Show why a one-row fare correction is a full Parquet rewrite
# MAGIC - Apply the same correction as a Delta `UPDATE` that records the change in
# MAGIC   `_delta_log`

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC Handmade dataset, reset two folders so the notebook can re-run.

# COMMAND ----------

from decimal import Decimal

from pyspark.sql import functions as F

parquet_path = (
    "/Volumes/rideshare_dev/processed/output_files/practice/"
    "fare_correction_parquet/"
)
delta_path = (
    "/Volumes/rideshare_dev/processed/output_files/practice/"
    "fare_correction_delta/"
)

extract_schema = """
trip_id bigint NOT NULL,
service_type string NOT NULL,
payment_method string NOT NULL,
base_fare_amount decimal(10,2) NOT NULL,
tip_amount decimal(10,2) NOT NULL
"""

trips_extract = spark.createDataFrame(
    [
        (1001, "STANDARD", "card", Decimal("20.00"), Decimal("3.00")),
        (1002, "SHARED", "cash", Decimal("15.00"), Decimal("0.00")),
        (1003, "PREMIUM", "card", Decimal("40.00"), Decimal("6.00")),
        (1004, "STANDARD", "wallet", Decimal("25.00"), Decimal("2.50")),
    ],
    schema=extract_schema,
)

dbutils.fs.rm(parquet_path, True)
dbutils.fs.rm(delta_path, True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write four rows as Parquet

# COMMAND ----------

# Write the four rows to the Parquet folder.
(
    trips_extract.write.format("parquet")
    .mode("overwrite")
    .save(parquet_path)
)

# COMMAND ----------

# Show the folder contents.
display(dbutils.fs.ls(parquet_path))

# COMMAND ----------

# Load the Parquet data and show the rows.
parquet_trips = spark.read.format("parquet").load(parquet_path)
display(parquet_trips.orderBy("trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC You should see Parquet part files and **no** `_delta_log/` folder.
# MAGIC Trip **1003** still has tip **6.00**.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Business requirement — correct trip 1003
# MAGIC
# MAGIC Operations needs trip **1003**'s tip changed from **6.00** to **10.00**.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parquet update — read, modify, overwrite
# MAGIC
# MAGIC Parquet files are `immutable` and do not support row-level UPDATE operations directly. 
# MAGIC
# MAGIC To change a value, read the Parquet data, use when() / otherwise() to modify the required rows, and overwrite the data at the original path.

# COMMAND ----------

# Set trip 1003's tip to 10.00 and overwrite the folder.
parquet_corrected = parquet_trips.withColumn(
    "tip_amount",
    F.when(
        F.col("trip_id") == 1003,
        F.lit("10.00").cast("decimal(10,2)"),
    ).otherwise(F.col("tip_amount")),
)

(
    parquet_corrected.write.format("parquet")
    .mode("overwrite")
    .save(parquet_path)
)

# COMMAND ----------

# Load the overwritten folder and show the rows.
parquet_after = spark.read.format("parquet").load(parquet_path)
display(parquet_after.orderBy("trip_id"))

# COMMAND ----------

# Show the folder contents after the overwrite.
display(dbutils.fs.ls(parquet_path))

# COMMAND ----------

# MAGIC %md
# MAGIC Spark rewrote the Parquet files, but there is still no `_delta_log`. 
# MAGIC
# MAGIC In production, a failed or concurrent overwrite can leave the folder in an inconsistent state, with missing files or a mix of old and new data. 
# MAGIC
# MAGIC Without a `transaction log`, there is no built-in way to roll back the operation.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parquet limitations
# MAGIC
# MAGIC An `UPDATE` fails on a Parquet file. Parquet has no direct support for it.
# MAGIC The next cell fails.

# COMMAND ----------

spark.sql(
    f"""
    UPDATE parquet.`{parquet_path}`
    SET tip_amount = 10.00
    WHERE trip_id = 1003
    """
) 

# COMMAND ----------

# MAGIC %md
# MAGIC ## Same data as Delta
# MAGIC
# MAGIC > **Note:** This lab turns off deletion vectors with
# MAGIC > `delta.enableDeletionVectors = false`. We'll cover why in a later lesson.

# COMMAND ----------

# Write the original four rows to the Delta folder.
(
    trips_extract.write.format("delta")
    .mode("overwrite")
    .option("delta.enableDeletionVectors", "false")
    .save(delta_path)
)

# COMMAND ----------

# Show the Delta folder and _delta_log.
display(dbutils.fs.ls(delta_path))

# COMMAND ----------

# Show the _delta_log.
display(dbutils.fs.ls(f"{delta_path}_delta_log"))

# COMMAND ----------

# Load the Delta data and show the rows.
delta_trips = spark.read.format("delta").load(delta_path)
display(delta_trips.orderBy("trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC You should see Parquet data files **and** `_delta_log/`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta `UPDATE`
# MAGIC
# MAGIC Correct trip **1003** with `UPDATE` on `` delta.`<path>` ``.
# MAGIC
# MAGIC When you update a row in a Delta table, Delta doesn't change the existing Parquet
# MAGIC file. It creates a new file instead.
# MAGIC
# MAGIC For example, if a file holds 5 rows and you update 1 of them:
# MAGIC
# MAGIC 1. Delta creates a **new** Parquet file with all 5 rows, including the updated one.
# MAGIC 2. Delta adds a commit to `_delta_log` that says: use the new file, stop using the
# MAGIC    old one.
# MAGIC
# MAGIC The old file is still in the folder, but it's no longer part of the current table.
# MAGIC Delta keeps it for time travel until `VACUUM` deletes it.

# COMMAND ----------

# Correct trip 1003 with UPDATE.
spark.sql(
    f"""
    UPDATE delta.`{delta_path}`
    SET tip_amount = 10.00
    WHERE trip_id = 1003
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify
# MAGIC
# MAGIC **4** rows; **1003** is **10.00**.

# COMMAND ----------

# Load the Delta data and show the rows.
delta_after = spark.read.format("delta").load(delta_path)
display(delta_after.orderBy("trip_id"))

# COMMAND ----------

# Show the Delta folder and _delta_log.
display(dbutils.fs.ls(delta_path))

# COMMAND ----------

# Show the _delta_log.
display(dbutils.fs.ls(f"{delta_path}_delta_log"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - Plain Parquet doesn't support `UPDATE`. To correct a row, read the data, change it with `when()` / `otherwise()`, and overwrite the folder. This overwrite is not transactional, so a failure can leave the data incomplete or inconsistent.
# MAGIC - In this lab, the Delta `UPDATE` does not modify the existing Parquet file. It writes a new Parquet file and records the change as a single commit in the transaction log (`_delta_log`).
# MAGIC - This lab uses Volume folders so you can inspect the files with `ls`. Managed tables, such as `trip_enriched`, also use Delta Lake in this course, but Unity Catalog manages their storage locations.
# MAGIC - A later lesson explains how an `UPDATE` can change rows without rewriting the entire affected data file.
# MAGIC
# MAGIC **Next:** `02 - Understanding the Delta Transaction Log`