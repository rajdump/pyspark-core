# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Delta Retention and VACUUM
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Restore an earlier version while its data file still exists.
# MAGIC - See why `VACUUM` with a short retention is blocked by default.
# MAGIC - Explain why a version can't be restored after `VACUUM` deletes its data file.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Create a managed Delta table with four trips. Each run drops the old lab table, so the history starts at version 0.
# MAGIC
# MAGIC Run the cells one at a time.

# COMMAND ----------

from decimal import Decimal

trips_extract = spark.createDataFrame(
    [
        (1001, "STANDARD", "card", Decimal("20.00"), Decimal("3.00")),
        (1002, "SHARED", "cash", Decimal("15.00"), Decimal("0.00")),
        (1003, "PREMIUM", "card", Decimal("40.00"), Decimal("6.00")),
        (1004, "STANDARD", "wallet", Decimal("25.00"), Decimal("2.50")),
    ],
    "trip_id LONG, service_type STRING, payment_method STRING, "
    "base_fare_amount DECIMAL(10, 2), tip_amount DECIMAL(10, 2)",
)
trips_extract.createOrReplaceTempView("trips_extract")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Drop the lab table so each run starts at version 0
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.fare_retention_lab

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Version 0. Deletion vectors off, so DELETE rewrites the data file
# MAGIC -- Optimized writes keep the four trips in one file
# MAGIC CREATE TABLE rideshare_dev.processed.fare_retention_lab (
# MAGIC   trip_id BIGINT,
# MAGIC   service_type STRING,
# MAGIC   payment_method STRING,
# MAGIC   base_fare_amount DECIMAL(10, 2),
# MAGIC   tip_amount DECIMAL(10, 2)
# MAGIC )
# MAGIC USING DELTA
# MAGIC TBLPROPERTIES (
# MAGIC   'delta.enableDeletionVectors' = 'false',
# MAGIC   'delta.autoOptimize.optimizeWrite' = 'true'
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Version 1: trips 1001–1004
# MAGIC INSERT INTO rideshare_dev.processed.fare_retention_lab
# MAGIC SELECT * FROM trips_extract

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.fare_retention_lab
# MAGIC ORDER BY trip_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delete a trip and restore it
# MAGIC
# MAGIC Deleting trip 1002 creates version 2. Version 1's data file is still in storage, so `RESTORE` can bring trip 1002 back.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Version 2: remove trip 1002
# MAGIC DELETE FROM rideshare_dev.processed.fare_retention_lab
# MAGIC WHERE trip_id = 1002

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.fare_retention_lab
# MAGIC ORDER BY trip_id

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, timestamp, operation
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_retention_lab)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Make version 1 current again. This creates version 3
# MAGIC RESTORE TABLE rideshare_dev.processed.fare_retention_lab TO VERSION AS OF 1

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, timestamp, operation
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_retention_lab)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Trip 1002 is back
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.fare_retention_lab
# MAGIC ORDER BY trip_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## A zero-hour `VACUUM` is blocked
# MAGIC
# MAGIC `RETAIN 0 HOURS` asks `VACUUM` to delete old data files right away. A safety check blocks anything under 7 days, so the next cell fails and nothing is deleted.
# MAGIC
# MAGIC > **Warning:** Use `RETAIN 0 HOURS` only on this lab table.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Expected error: "Are you sure you would like to vacuum files with such a low retention period?"
# MAGIC VACUUM rideshare_dev.processed.fare_retention_lab RETAIN 0 HOURS

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delete the old file
# MAGIC
# MAGIC After the restore, version 1's file is in use again, so `VACUUM` won't delete it. Turn off the check, delete trip 1002 again, then run `VACUUM`.
# MAGIC
# MAGIC The setting applies to every Delta table in this session.

# COMMAND ----------

# MAGIC %sql
# MAGIC SET spark.databricks.delta.retentionDurationCheck.enabled = false

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Version 4. Version 1's file is no longer in use
# MAGIC DELETE FROM rideshare_dev.processed.fare_retention_lab
# MAGIC WHERE trip_id = 1002

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.fare_retention_lab
# MAGIC ORDER BY trip_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Delete old data files the current version doesn't use
# MAGIC VACUUM rideshare_dev.processed.fare_retention_lab RETAIN 0 HOURS

# COMMAND ----------

# MAGIC %md
# MAGIC `VACUUM` adds two history entries: `VACUUM START` and `VACUUM END`. Version 1 is still listed, because `VACUUM` deleted its data file, not its log entry.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, timestamp, operation
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_retention_lab)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Restore fails
# MAGIC
# MAGIC The same `RESTORE` now fails. In the error, find the line that starts with "Tried to Restore the table".

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Expected error: "Tried to Restore the table to a previous state where files have been deleted manually or by VACUUM"
# MAGIC RESTORE TABLE rideshare_dev.processed.fare_retention_lab TO VERSION AS OF 1

# COMMAND ----------

# MAGIC %md
# MAGIC ## Turn the retention check back on
# MAGIC
# MAGIC Run this cell after the error. It puts the 7-day check back on for the rest of this session.

# COMMAND ----------

# MAGIC %sql
# MAGIC SET spark.databricks.delta.retentionDurationCheck.enabled = true

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - `RESTORE` works while the old data file is still in storage.
# MAGIC - A safety check blocks `VACUUM` with less than 7 days of retention.
# MAGIC - After `VACUUM` deletes the old file, `RESTORE` to that version fails.
# MAGIC - Turn the check back on before you leave the session.
# MAGIC
# MAGIC **Next:** Module 11 `11-delta-transactions-schema-maintenance/00-copy-fare-dv-lab-file`, then `11-delta-transactions-schema-maintenance/01-deletion-vectors-reorg-table-and-vacuum`.