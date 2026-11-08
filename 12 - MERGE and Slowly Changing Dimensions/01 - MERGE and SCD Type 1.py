# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - MERGE and SCD Type 1
# MAGIC
# MAGIC `driver_scd1` keeps one row per driver. When a driver's details change,
# MAGIC SCD Type 1 overwrites the old values, so no history is kept. 
# MAGIC
# MAGIC This notebook uses `MERGE` to apply `driver_change_batch` to that table, then deletes a
# MAGIC driver with `MERGE`.
# MAGIC
# MAGIC Run notebook `00` first.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Update and insert rows with one `MERGE`.
# MAGIC - Apply an SCD Type 1 change by overwriting old values.
# MAGIC - Fix a `MERGE` that fails because the source has a duplicate key.
# MAGIC - Delete a row with `MERGE`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create `driver_scd1`
# MAGIC
# MAGIC Start with every driver in `driver_base` except **D012**. The `MERGE`
# MAGIC later inserts her. Expect **11** rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE rideshare_dev.processed.driver_scd1 AS
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.driver_base
# MAGIC WHERE driver_id <> 'D012'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.driver_scd1 ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply the change batch with `MERGE`
# MAGIC
# MAGIC `MERGE` matches each batch row to `driver_scd1` on `driver_id`:
# MAGIC
# MAGIC - **D003** is in the table, so `WHEN MATCHED` overwrites its columns with
# MAGIC   the Honda City values.
# MAGIC - **D012** is not in the table, so `WHEN NOT MATCHED` inserts her.
# MAGIC
# MAGIC The statement lists the seven driver columns, so the batch's
# MAGIC `effective_from` column is not written to `driver_scd1`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.driver_change_batch ORDER BY driver_id

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.driver_scd1 AS t
# MAGIC USING rideshare_dev.processed.driver_change_batch AS s
# MAGIC ON t.driver_id = s.driver_id
# MAGIC WHEN MATCHED THEN UPDATE SET
# MAGIC   t.driver_name = s.driver_name,
# MAGIC   t.license_number = s.license_number,
# MAGIC   t.vehicle_make = s.vehicle_make,
# MAGIC   t.vehicle_model = s.vehicle_model,
# MAGIC   t.vehicle_year = s.vehicle_year,
# MAGIC   t.vehicle_body_type = s.vehicle_body_type
# MAGIC WHEN NOT MATCHED THEN INSERT (
# MAGIC   driver_id, driver_name, license_number,
# MAGIC   vehicle_make, vehicle_model, vehicle_year, vehicle_body_type
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.driver_name, s.license_number,
# MAGIC   s.vehicle_make, s.vehicle_model, s.vehicle_year, s.vehicle_body_type
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC The `MERGE` result should show **1** updated row and **1** inserted row.
# MAGIC The table now has **12** rows. D003 shows the Honda City, and the
# MAGIC Ertiga values are gone.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.driver_scd1 ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Duplicate keys in the source
# MAGIC
# MAGIC Suppose the feed sends the D003 row twice. Two source rows then match the
# MAGIC same target row, and `MERGE` fails because it cannot tell which one to
# MAGIC use.
# MAGIC
# MAGIC Create a batch with the duplicate, then run the same `MERGE` against it.
# MAGIC The next cell catches the error and prints its first line.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW driver_batch_with_duplicate AS
# MAGIC SELECT * FROM rideshare_dev.processed.driver_change_batch
# MAGIC UNION ALL
# MAGIC SELECT * FROM rideshare_dev.processed.driver_change_batch
# MAGIC WHERE driver_id = 'D003'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM driver_batch_with_duplicate ORDER BY driver_id

# COMMAND ----------

duplicate_merge = """
MERGE INTO rideshare_dev.processed.driver_scd1 AS t
USING driver_batch_with_duplicate AS s
ON t.driver_id = s.driver_id
WHEN MATCHED THEN UPDATE SET
  t.driver_name = s.driver_name,
  t.license_number = s.license_number,
  t.vehicle_make = s.vehicle_make,
  t.vehicle_model = s.vehicle_model,
  t.vehicle_year = s.vehicle_year,
  t.vehicle_body_type = s.vehicle_body_type
WHEN NOT MATCHED THEN INSERT (
  driver_id, driver_name, license_number,
  vehicle_make, vehicle_model, vehicle_year, vehicle_body_type
) VALUES (
  s.driver_id, s.driver_name, s.license_number,
  s.vehicle_make, s.vehicle_model, s.vehicle_year, s.vehicle_body_type
)
"""

try:
    spark.sql(duplicate_merge)  # noqa: F821
    print("MERGE succeeded")
except Exception as e:
    print(type(e).__name__)
    print(str(e).splitlines()[0])

# COMMAND ----------

# MAGIC %md
# MAGIC Expect `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`. The
# MAGIC failed `MERGE` changes nothing.
# MAGIC
# MAGIC ### Fix: remove the duplicate first
# MAGIC
# MAGIC The two D003 rows are identical, so `SELECT DISTINCT` keeps one. Then run
# MAGIC the `MERGE` again.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW driver_batch_deduplicated AS
# MAGIC SELECT DISTINCT * FROM driver_batch_with_duplicate

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.driver_scd1 AS t
# MAGIC USING driver_batch_deduplicated AS s
# MAGIC ON t.driver_id = s.driver_id
# MAGIC WHEN MATCHED THEN UPDATE SET
# MAGIC   t.driver_name = s.driver_name,
# MAGIC   t.license_number = s.license_number,
# MAGIC   t.vehicle_make = s.vehicle_make,
# MAGIC   t.vehicle_model = s.vehicle_model,
# MAGIC   t.vehicle_year = s.vehicle_year,
# MAGIC   t.vehicle_body_type = s.vehicle_body_type
# MAGIC WHEN NOT MATCHED THEN INSERT (
# MAGIC   driver_id, driver_name, license_number,
# MAGIC   vehicle_make, vehicle_model, vehicle_year, vehicle_body_type
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.driver_name, s.license_number,
# MAGIC   s.vehicle_make, s.vehicle_model, s.vehicle_year, s.vehicle_body_type
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC The `MERGE` succeeds. D003 and D012 are both in the table now, so both
# MAGIC rows match and are updated with the values they already have: **2**
# MAGIC updated, **0** inserted. The table still has **12** rows and does not
# MAGIC change.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.driver_scd1 ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delete a row with `MERGE`
# MAGIC
# MAGIC `WHEN MATCHED THEN DELETE` removes each target row that matches the
# MAGIC source. Here the source is one row: **D008 (Kavitha Nair)** leaves after
# MAGIC her last trip on 11 March 2026. This is a scripted lab change.
# MAGIC
# MAGIC In a Type 1 table, deleting the row removes the driver completely.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.driver_scd1 AS t
# MAGIC USING (SELECT 'D008' AS driver_id) AS s
# MAGIC ON t.driver_id = s.driver_id
# MAGIC WHEN MATCHED THEN DELETE

# COMMAND ----------

# MAGIC %md
# MAGIC The `MERGE` result should show **1** deleted row. The table now has
# MAGIC **11** rows, and D008 is gone.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.driver_scd1 ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC One `MERGE` statement can update, insert, and delete rows. In SCD Type 1,
# MAGIC a change overwrites the old values, so the table keeps no history.
# MAGIC
# MAGIC | Step | `driver_scd1` rows |
# MAGIC |---|---:|
# MAGIC | Create without D012 | 11 |
# MAGIC | `MERGE` the change batch (update D003, insert D012) | 12 |
# MAGIC | `MERGE` with a duplicate D003 row | fails, no change |
# MAGIC | `MERGE` the deduplicated batch | 12 |
# MAGIC | `MERGE` delete of D008 | 11 |
# MAGIC
# MAGIC **Next:** `02 - SCD Type 3`