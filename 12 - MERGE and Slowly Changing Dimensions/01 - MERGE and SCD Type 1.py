# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - MERGE and SCD Type 1
# MAGIC
# MAGIC `MERGE` compares source rows with a target table using a matching key.
# MAGIC It can update existing rows, insert missing rows, and delete matched rows.
# MAGIC
# MAGIC SCD Type 1 replaces old attribute values with new ones. The table keeps
# MAGIC one row per driver with their latest details.
# MAGIC
# MAGIC In this notebook, merge `driver_change_batch` into `driver_scd1` to update
# MAGIC D003's vehicle and insert D012. Then use a second `MERGE` to delete D008.
# MAGIC
# MAGIC Run notebook `00` first.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Update and insert rows with one `MERGE`.
# MAGIC - Apply SCD Type 1 by replacing a driver's vehicle details.
# MAGIC - Delete a row with `MERGE`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create `driver_scd1`
# MAGIC
# MAGIC Copy `driver_base` without **D012**. Expect **11** rows.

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
# MAGIC Update **D003** to the Honda City and insert **D012**. The column lists
# MAGIC keep `effective_from` out of `driver_scd1`.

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
# MAGIC Expect **1** updated row, **1** inserted row, and **12** rows in the
# MAGIC table. D003 now shows the Honda City.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.driver_scd1 ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delete a row with `MERGE`
# MAGIC
# MAGIC Delete **D008 (Kavitha Nair)**. This is a scripted lab change: she
# MAGIC leaves after her last trip on 11 March 2026.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.driver_scd1 AS t
# MAGIC USING (SELECT 'D008' AS driver_id) AS s
# MAGIC ON t.driver_id = s.driver_id
# MAGIC WHEN MATCHED THEN DELETE

# COMMAND ----------

# MAGIC %md
# MAGIC Expect **1** deleted row and **11** rows in the table.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.driver_scd1 ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC The first `MERGE` updated D003 and inserted D012. The second deleted D008.
# MAGIC
# MAGIC | Step | `driver_scd1` rows |
# MAGIC |---|---:|
# MAGIC | Create without D012 | 11 |
# MAGIC | `MERGE` the change batch (update D003, insert D012) | 12 |
# MAGIC | `MERGE` delete of D008 | 11 |
# MAGIC
# MAGIC **Next:** `02 - SCD Type 3`
