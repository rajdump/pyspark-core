# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Delta Retention and VACUUM
# MAGIC
# MAGIC A deleted trip can be restored only while the data file for that version is still in storage.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Leave data-file retention and log retention at their defaults on a managed Delta table.
# MAGIC - Restore an earlier version while its data file is still present.
# MAGIC - Show that `VACUUM ... RETAIN 0 HOURS` is rejected while the retention check is enabled.
# MAGIC - Turn that check off, remove the unreferenced historical file with `VACUUM`, and show that restoring that version fails.
# MAGIC - Turn the retention check back on.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Create a managed Delta table from four sample trips. The setup drops any existing lab table before creating a new one, so the history starts at version 0.
# MAGIC
# MAGIC Deletion vectors are off. A `DELETE` then rewrites the Parquet file, which lets a later `VACUUM` remove the original file.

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
# MAGIC -- Recreate the lab table so every run starts with a clean history
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.fare_retention_lab

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Version 0. Deletion vectors off so DELETE rewrites the data file.
# MAGIC CREATE TABLE rideshare_dev.processed.fare_retention_lab (
# MAGIC   trip_id BIGINT,
# MAGIC   service_type STRING,
# MAGIC   payment_method STRING,
# MAGIC   base_fare_amount DECIMAL(10, 2),
# MAGIC   tip_amount DECIMAL(10, 2)
# MAGIC )
# MAGIC USING DELTA
# MAGIC TBLPROPERTIES (
# MAGIC   'delta.enableDeletionVectors' = 'false'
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
# MAGIC ## Retention defaults
# MAGIC
# MAGIC Two table properties control how long Delta keeps history. This table does not set either one.
# MAGIC
# MAGIC - **`delta.deletedFileRetentionDuration`** — how long `VACUUM` keeps data files that the current table no longer uses. The default is 7 days.
# MAGIC - **`delta.logRetentionDuration`** — how long Delta keeps the transaction log. The default is 30 days. `VACUUM` does not remove `_delta_log`.
# MAGIC
# MAGIC `SHOW TBLPROPERTIES` lists properties that were set. Those two names are absent, so the defaults apply. `delta.enableDeletionVectors` is `false`.
# MAGIC
# MAGIC On a Unity Catalog managed table, `delta.deletedFileRetentionDuration` is the retention window `VACUUM` uses.

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TBLPROPERTIES rideshare_dev.processed.fare_retention_lab

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delete a trip and restore it
# MAGIC
# MAGIC Deleting trip 1002 commits version 2. Version 1's data file stays in storage. `RESTORE` can make version 1 current again because that file is still there.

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
# MAGIC -- Version 1 is current again. This commit is a new version.
# MAGIC RESTORE TABLE rideshare_dev.processed.fare_retention_lab TO VERSION AS OF 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Trip 1002 is back
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.fare_retention_lab
# MAGIC ORDER BY trip_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## A zero-hour `VACUUM` is rejected
# MAGIC
# MAGIC `VACUUM ... RETAIN 0 HOURS` asks to remove unreferenced data files immediately. That is shorter than the 7-day default. The retention check is still on, so the next cell fails and no file is removed.
# MAGIC
# MAGIC > **Warning:** `RETAIN 0 HOURS` is only for this lab table. A short `VACUUM` can delete files a running job still needs.

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM rideshare_dev.processed.fare_retention_lab RETAIN 0 HOURS -- # Expected: DELTA_VACUUM_RETENTION_CHECK_FAILED

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remove the unreferenced file
# MAGIC
# MAGIC The restore made version 1's file the current file again, so `VACUUM` will not remove it. Turn the retention check off, delete trip 1002 again, then run the same `VACUUM`.
# MAGIC
# MAGIC Turning the check off does not delete files. The setting applies to every Delta table in this session.

# COMMAND ----------

# MAGIC %sql
# MAGIC SET spark.databricks.delta.retentionDurationCheck.enabled = false

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Version 1's file is no longer the current file
# MAGIC DELETE FROM rideshare_dev.processed.fare_retention_lab
# MAGIC WHERE trip_id = 1002

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.fare_retention_lab
# MAGIC ORDER BY trip_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Remove data files the current table no longer uses
# MAGIC VACUUM rideshare_dev.processed.fare_retention_lab RETAIN 0 HOURS

# COMMAND ----------

# MAGIC %md
# MAGIC Version 1 is still in the transaction log. `VACUUM` removed the data file that version needs. It did not remove the log entry.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, timestamp, operation
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_retention_lab)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Restore fails
# MAGIC
# MAGIC The same `RESTORE` now fails. Read the error and confirm it names a missing data file.

# COMMAND ----------

# MAGIC %sql
# MAGIC RESTORE TABLE rideshare_dev.processed.fare_retention_lab TO VERSION AS OF 1 -- # Expected: FileNotFoundException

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
# MAGIC - Unset retention properties keep the defaults: data files for 7 days, and the transaction log for 30 days.
# MAGIC - `RESTORE` succeeds while that version's data file is still stored.
# MAGIC - The retention check rejects `VACUUM ... RETAIN 0 HOURS`.
# MAGIC - With the check off, `VACUUM` can remove an unreferenced historical file, and `RESTORE` of that version fails.
# MAGIC - Turn the check back on before you leave the session.
# MAGIC
# MAGIC **Next:** Module 11 `00 - Copy Fare DV Lab File`, then `01 - Deletion Vectors, REORG TABLE, and VACUUM`.
