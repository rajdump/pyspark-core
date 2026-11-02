# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Compacting Small Files with OPTIMIZE
# MAGIC
# MAGIC Run notebooks `00 - Copy Fare DV Lab File` and `01 - Deletion Vectors, REORG TABLE, and VACUUM` before this notebook. This notebook continues on the same table.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Merge small files into larger files with `OPTIMIZE`.
# MAGIC - See that each new `INSERT` creates a new small file.
# MAGIC - See that `OPTIMIZE` merges only the new small files, not the files it already compacted.
# MAGIC - Remove the replaced files with `VACUUM`.

# COMMAND ----------

external_location_url = (
    spark.sql("DESCRIBE EXTERNAL LOCATION el_rideshare_dev")
    .select("url")
    .first()["url"]
    .rstrip("/")
)

lab_path = f"{external_location_url}/external-tables/fare_dv_lab"



# COMMAND ----------

# MAGIC %md
# MAGIC List the files. Note the file sizes.

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# DBTITLE 1,Step 1
# MAGIC %md
# MAGIC ## Step 1 — Run OPTIMIZE
# MAGIC
# MAGIC Merge the small files into larger files.

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE rideshare_dev.processed.fare_dv_lab

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation, 
# MAGIC operationMetrics['numRemovedFiles'] AS removed_files,
# MAGIC operationMetrics['numDeletedFiles'] AS deletedFiles,
# MAGIC operationMetrics['numAddedFiles'] AS added_files
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)
# MAGIC ORDER BY version DESC
# MAGIC LIMIT 1;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — Run VACCUM

# COMMAND ----------

# MAGIC %sql
# MAGIC SET spark.databricks.delta.retentionDurationCheck.enabled = false

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM rideshare_dev.processed.fare_dv_lab RETAIN 0 HOURS

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation, 
# MAGIC operationMetrics['numRemovedFiles'] AS removed_files,
# MAGIC operationMetrics['numDeletedFiles'] AS deletedFiles,
# MAGIC operationMetrics['numAddedFiles'] AS added_files
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)
# MAGIC ORDER BY version DESC
# MAGIC LIMIT 1;

# COMMAND ----------

# DBTITLE 1,Step 2
# MAGIC %md
# MAGIC ## Step 3 — Insert new rows
# MAGIC
# MAGIC Insert rows with two separate `INSERT` statements.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.fare_dv_lab (row_id, passenger_fare)
# MAGIC VALUES (210316004437527, 42.50), (210316004437528, 37.80)

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.fare_dv_lab (row_id, passenger_fare)
# MAGIC VALUES (210316004437529, 55.25), (210316004437530, 48.10)

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# MAGIC %md
# MAGIC Check the new rows.

# COMMAND ----------

# DBTITLE 1,Step 3
# MAGIC %md
# MAGIC ## Step 4 — Run OPTIMIZE again
# MAGIC
# MAGIC Run `OPTIMIZE` again. Check the file list and the history to see which files it merged.

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE rideshare_dev.processed.fare_dv_lab

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation, 
# MAGIC operationMetrics['numRemovedFiles'] AS removed_files,
# MAGIC operationMetrics['numDeletedFiles'] AS deletedFiles,
# MAGIC operationMetrics['numAddedFiles'] AS added_files
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)
# MAGIC ORDER BY version DESC
# MAGIC LIMIT 1;

# COMMAND ----------

# DBTITLE 1,Step 4
# MAGIC %md
# MAGIC ## Step 5 — Remove the replaced files with VACUUM
# MAGIC
# MAGIC For this lab only, turn off the retention safety check and run `VACUUM` with `RETAIN 0 HOURS`.
# MAGIC
# MAGIC For this lab only. Never use `RETAIN 0 HOURS` on production tables.

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM rideshare_dev.processed.fare_dv_lab RETAIN 0 HOURS

# COMMAND ----------

# MAGIC %md
# MAGIC List the files. Only the files the table uses remain.

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation, 
# MAGIC operationMetrics['numRemovedFiles'] AS removed_files,
# MAGIC operationMetrics['numDeletedFiles'] AS deletedFiles,
# MAGIC operationMetrics['numAddedFiles'] AS added_files
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)
# MAGIC ORDER BY version DESC
# MAGIC LIMIT 1;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean up
# MAGIC
# MAGIC Turn the retention safety check back on. If the notebook stopped early, run this cell anyway.

# COMMAND ----------

# MAGIC %sql
# MAGIC SET spark.databricks.delta.retentionDurationCheck.enabled = true

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC | Step | Result |
# MAGIC | ---- | ------ |
# MAGIC | 1 | `OPTIMIZE` merged the small files into one larger file |
# MAGIC | 2 | `VACUUM` deleted the files `OPTIMIZE` replaced |
# MAGIC | 3 | Each `INSERT` added one new small file |
# MAGIC | 4 | `OPTIMIZE` merged only the new small files |
# MAGIC | 5 | `VACUUM` deleted the replaced small files |
# MAGIC
# MAGIC **`OPTIMIZE` merges small files into larger files. New inserts add new small files, and the next `OPTIMIZE` merges them. `VACUUM` removes the replaced files after the retention period.**
# MAGIC
# MAGIC **Next:** `03 - Schema Enforcement and Evolution`