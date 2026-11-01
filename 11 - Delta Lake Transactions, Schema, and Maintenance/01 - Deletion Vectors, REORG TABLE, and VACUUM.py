# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Deletion Vectors, REORG TABLE, and VACUUM
# MAGIC
# MAGIC Run `00 - Copy Fare DV Lab File` first. It creates the Delta folder used in this lab.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Compare an `UPDATE` with deletion vectors off and on.
# MAGIC - See how a `DELETE` with deletion vectors marks a row instead of rewriting a file.
# MAGIC - Use `REORG TABLE ... APPLY (PURGE)` to rewrite files that have deletion vectors.
# MAGIC - Use `VACUUM` to delete files the table no longer uses.

# COMMAND ----------

external_location_url = (
    spark.sql("DESCRIBE EXTERNAL LOCATION el_rideshare_dev")
    .select("url")
    .first()["url"]
    .rstrip("/")
)

lab_path = f"{external_location_url}/external-tables/fare_dv_lab"

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# DBTITLE 1,Step 0
# MAGIC %md
# MAGIC ## Step 0 — Register the table and turn deletion vectors off
# MAGIC
# MAGIC Register an external table on the converted folder. Then turn off deletion vectors and auto compaction.

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.fare_dv_lab

# COMMAND ----------

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS rideshare_dev.processed.fare_dv_lab
    USING DELTA
    LOCATION '{lab_path}'
    """
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, timestamp, operation FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE rideshare_dev.processed.fare_dv_lab
# MAGIC SET TBLPROPERTIES (
# MAGIC   'delta.enableDeletionVectors' = 'false',
# MAGIC   'delta.autoOptimize.autoCompact' = 'false'
# MAGIC )

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# DBTITLE 1,Track 4 rows
# MAGIC %md
# MAGIC Check four rows. We'll update `210049714452023` and delete `210049714452046`. The other two stay unchanged.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT row_id,passenger_fare
# MAGIC FROM rideshare_dev.processed.fare_dv_lab
# MAGIC WHERE row_id IN (210049714452023,210049714452029,210049714452046,210049714452050)
# MAGIC ORDER BY row_id

# COMMAND ----------

# DBTITLE 1,Step 1
# MAGIC %md
# MAGIC ## Step 1 — UPDATE with deletion vectors off
# MAGIC
# MAGIC Update one row. Delta rewrites the data file that contains it.

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE rideshare_dev.processed.fare_dv_lab
# MAGIC SET passenger_fare = 55.00
# MAGIC WHERE row_id = 210049714452023

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# DBTITLE 1,Check history — no DVs
# MAGIC %md
# MAGIC Check `numCopiedRows`, `numRemovedFiles`, and `numAddedFiles`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation, operationParameters,operationMetrics
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)

# COMMAND ----------

# DBTITLE 1,Step 2
# MAGIC %md
# MAGIC ## Step 2 — UPDATE with deletion vectors on
# MAGIC
# MAGIC Turn on deletion vectors.

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE rideshare_dev.processed.fare_dv_lab
# MAGIC SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')

# COMMAND ----------

# DBTITLE 1,Update with DVs on
# MAGIC %md
# MAGIC Update the same row again. Look for a small Parquet file and a `.bin` file in the listing.

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE rideshare_dev.processed.fare_dv_lab
# MAGIC SET passenger_fare = 60.00
# MAGIC WHERE row_id = 210049714452023

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# DBTITLE 1,Check history — with DVs
# MAGIC %md
# MAGIC Check `numCopiedRows`, `numAddedFiles`, and `numDeletionVectorsAdded`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation, operationParameters,operationMetrics
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)

# COMMAND ----------

# DBTITLE 1,Step 3
# MAGIC %md
# MAGIC ## Step 3 — DELETE with deletion vectors on
# MAGIC
# MAGIC Delete a different row.

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM rideshare_dev.processed.fare_dv_lab
# MAGIC WHERE row_id = 210049714452046

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# DBTITLE 1,Check history — delete
# MAGIC %md
# MAGIC Check `numAddedFiles` and `numDeletionVectorsUpdated`. Compare the `.bin` files with Step 2.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation, operationParameters,operationMetrics
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT row_id, passenger_fare
# MAGIC FROM rideshare_dev.processed.fare_dv_lab
# MAGIC WHERE row_id IN (210049714452023,210049714452029,210049714452046,210049714452050)
# MAGIC ORDER BY row_id

# COMMAND ----------

# DBTITLE 1,Step 4
# MAGIC %md
# MAGIC ## Step 4 — VACUUM
# MAGIC
# MAGIC Delete files the table no longer uses.
# MAGIC
# MAGIC ⚠️ `RETAIN 0 HOURS` with the safety check off is for this lab only. Don't use it on production tables.

# COMMAND ----------

spark.conf.set(
    "spark.databricks.delta.retentionDurationCheck.enabled", "false"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM rideshare_dev.processed.fare_dv_lab RETAIN 0 HOURS

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# DBTITLE 1,Check history — vacuum
# MAGIC %md
# MAGIC Check `numDeletedFiles`. The file with the deletion vector is still in use, so `VACUUM` keeps it.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation, operationParameters,operationMetrics
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)

# COMMAND ----------

# DBTITLE 1,Step 5
# MAGIC %md
# MAGIC ## Step 5 — REORG TABLE ... APPLY (PURGE)
# MAGIC
# MAGIC Rewrite the file that has a deletion vector, leaving out the marked rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC REORG TABLE rideshare_dev.processed.fare_dv_lab APPLY (PURGE)

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# DBTITLE 1,Check history — reorg
# MAGIC %md
# MAGIC Check `numRemovedFiles`, `numAddedFiles`, and `numDeletionVectorsRemoved`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation, operationParameters,operationMetrics
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT row_id, passenger_fare
# MAGIC FROM rideshare_dev.processed.fare_dv_lab
# MAGIC WHERE row_id IN (210049714452023,210049714452029,210049714452046,210049714452050)
# MAGIC ORDER BY row_id

# COMMAND ----------

# DBTITLE 1,Step 6 — Second VACUUM
# MAGIC %md
# MAGIC ## Step 6 — VACUUM again
# MAGIC
# MAGIC Delete the file and the `.bin` file that `REORG` replaced.

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM rideshare_dev.processed.fare_dv_lab RETAIN 0 HOURS

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# DBTITLE 1,Final history
# MAGIC %md
# MAGIC Check `numDeletedFiles`. The one-row file from Step 2 is still a separate file. The next lesson shows how to merge small files.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation, operationParameters,operationMetrics
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean up
# MAGIC
# MAGIC Turn the retention safety check back on. If the notebook stopped early, run this cell anyway.

# COMMAND ----------

spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")

# COMMAND ----------

# DBTITLE 1,Summary
# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC | Step | Result |
# MAGIC | ---- | ------ |
# MAGIC | 0 | Table registered, deletion vectors off |
# MAGIC | 1 | `UPDATE` rewrote the data file and copied every other row |
# MAGIC | 2 | `UPDATE` wrote a one-row file and a `.bin` file. No rows copied |
# MAGIC | 3 | `DELETE` wrote no data file. The `.bin` file was replaced |
# MAGIC | 4 | `VACUUM` deleted unused files. The file with the deletion vector stayed |
# MAGIC | 5 | `REORG ... APPLY (PURGE)` rewrote the file with the deletion vector |
# MAGIC | 6 | `VACUUM` deleted the files `REORG` replaced |
# MAGIC
# MAGIC **Deletion vectors let Delta update or delete rows without immediately rewriting the affected Parquet data file. `REORG TABLE ... APPLY (PURGE)` rewrites files containing soft-deleted data without those rows. `VACUUM` removes obsolete files after the applicable retention period.**
# MAGIC
# MAGIC **Next:** `02 - Compacting Small Files with OPTIMIZE`
