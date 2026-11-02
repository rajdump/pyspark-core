# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Compacting Small Files with OPTIMIZE
# MAGIC
# MAGIC Run notebooks `00 - Copy Fare DV Lab File` and `01 - Deletion Vectors, REORG TABLE, and VACUUM` before this notebook. This notebook continues on the same table.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Merge small files into larger files with `OPTIMIZE`.
# MAGIC - See that new writes create new small files.
# MAGIC - See that `OPTIMIZE` only compacts files that need it.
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
# MAGIC ## Starting point
# MAGIC
# MAGIC Check the table history. The last version should be the `VACUUM END` from notebook 01.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)
# MAGIC ORDER BY version

# COMMAND ----------

# MAGIC %md
# MAGIC List the files. Note the file sizes.

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS row_count
# MAGIC FROM rideshare_dev.processed.fare_dv_lab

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

# MAGIC %md
# MAGIC Check how many files were removed and added.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation,
# MAGIC        operationMetrics['numRemovedFiles'] AS removed_files,
# MAGIC        operationMetrics['numAddedFiles'] AS added_files
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)
# MAGIC ORDER BY version DESC
# MAGIC LIMIT 1

# COMMAND ----------

# MAGIC %md
# MAGIC List the files. The old files stay in storage until `VACUUM`.

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# MAGIC %md
# MAGIC The row count doesn't change. `OPTIMIZE` only rewrites files.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS row_count
# MAGIC FROM rideshare_dev.processed.fare_dv_lab

# COMMAND ----------

# DBTITLE 1,Step 2
# MAGIC %md
# MAGIC ## Step 2 — Insert new rows
# MAGIC
# MAGIC Insert rows with two separate `INSERT` statements. First check that the new `row_id` values don't exist yet.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS existing_rows
# MAGIC FROM rideshare_dev.processed.fare_dv_lab
# MAGIC WHERE row_id >= 990000000000000

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.fare_dv_lab BY NAME
# MAGIC SELECT * EXCEPT (row_id), row_id + 780000000000000 AS row_id
# MAGIC FROM rideshare_dev.processed.fare_dv_lab
# MAGIC WHERE row_id BETWEEN 210049714452023 AND 210049714452050
# MAGIC LIMIT 5

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.fare_dv_lab BY NAME
# MAGIC SELECT * EXCEPT (row_id), row_id + 790000000000000 AS row_id
# MAGIC FROM rideshare_dev.processed.fare_dv_lab
# MAGIC WHERE row_id BETWEEN 210049714452023 AND 210049714452050
# MAGIC LIMIT 5

# COMMAND ----------

# MAGIC %md
# MAGIC Check the new rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS new_rows
# MAGIC FROM rideshare_dev.processed.fare_dv_lab
# MAGIC WHERE row_id >= 990000000000000

# COMMAND ----------

# MAGIC %md
# MAGIC List the files again and check the new files from the two inserts.

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# DBTITLE 1,Step 3
# MAGIC %md
# MAGIC ## Step 3 — Run OPTIMIZE again
# MAGIC
# MAGIC Compact once more and read the latest history row and `LIST` to see which files were rewritten.

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE rideshare_dev.processed.fare_dv_lab

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation,
# MAGIC        operationMetrics['numRemovedFiles'] AS removed_files,
# MAGIC        operationMetrics['numAddedFiles'] AS added_files
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)
# MAGIC ORDER BY version DESC
# MAGIC LIMIT 1

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# DBTITLE 1,Step 4
# MAGIC %md
# MAGIC ## Step 4 — Remove the replaced files with VACUUM
# MAGIC
# MAGIC For this lab only, turn off the retention safety check and run `VACUUM` with `RETAIN 0 HOURS`.
# MAGIC
# MAGIC For this lab only. Never use `RETAIN 0 HOURS` on production tables.

# COMMAND ----------

# MAGIC %sql
# MAGIC SET spark.databricks.delta.retentionDurationCheck.enabled = false

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM rideshare_dev.processed.fare_dv_lab RETAIN 0 HOURS

# COMMAND ----------

# MAGIC %md
# MAGIC List the files. Only the files the table uses remain.

# COMMAND ----------

display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation
# MAGIC FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_dv_lab)
# MAGIC ORDER BY version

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
# MAGIC **`OPTIMIZE` merges small files into larger files without changing the data. New writes add new small files, and the next `OPTIMIZE` compacts them. `VACUUM` removes the replaced files after the retention period.**
