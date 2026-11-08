# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Schema Evolution
# MAGIC
# MAGIC This notebook creates its own tables. It doesn't need notebook 03 to run first.
# MAGIC
# MAGIC Scenario 3 needs Databricks Runtime 15.4 LTS or above.
# MAGIC
# MAGIC Some writes in this notebook are expected to fail. Run the notebook cell by cell, not with Run all.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Add a new column during a write with `mergeSchema`.
# MAGIC - See what `mergeSchema` does with a renamed column.
# MAGIC - Widen a column type with type widening.
# MAGIC - See that `mergeSchema` doesn't fix an incompatible type.
# MAGIC - Replace the schema and the data with `overwriteSchema`.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Create the table with the rows notebook 03 ended with. Scenarios 1, 2, 4 and 5 each start by running this same cell again.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE rideshare_dev.processed.fare_evolution_lab (row_id BIGINT, business STRING, passenger_fare DOUBLE);
# MAGIC
# MAGIC INSERT INTO rideshare_dev.processed.fare_evolution_lab VALUES
# MAGIC   (1, 'Uber', 42.50), (2, 'Lyft', 37.80), (3, 'Uber', 55.25), (5, 'Uber', NULL), (6, 'Lyft', 39.90);

# COMMAND ----------

# DBTITLE 1,Scenario 1
# MAGIC %md
# MAGIC ## Scenario 1 — Extra column with mergeSchema
# MAGIC
# MAGIC The same DataFrame that notebook 03 rejected in Scenario 2. Try the write without `mergeSchema`, then with it.

# COMMAND ----------

df_extra = spark.createDataFrame(
    [(4, "Lyft", 48.10, 5.00)],
    "row_id BIGINT, business STRING, passenger_fare DOUBLE, tip_amount DOUBLE",
)

# COMMAND ----------

(
    df_extra.write.mode("append")
    .saveAsTable("rideshare_dev.processed.fare_evolution_lab")
)

# COMMAND ----------

(
    df_extra.write.mode("append")
    .option("mergeSchema", "true")
    .saveAsTable("rideshare_dev.processed.fare_evolution_lab")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.fare_evolution_lab ORDER BY row_id

# COMMAND ----------

# DBTITLE 1,Scenario 2
# MAGIC %md
# MAGIC ## Scenario 2 — Renamed column
# MAGIC
# MAGIC The source renamed `passenger_fare` to `fare`. Reset the table, then try the write without `mergeSchema` and with it.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE rideshare_dev.processed.fare_evolution_lab (row_id BIGINT, business STRING, passenger_fare DOUBLE);
# MAGIC
# MAGIC INSERT INTO rideshare_dev.processed.fare_evolution_lab VALUES
# MAGIC   (1, 'Uber', 42.50), (2, 'Lyft', 37.80), (3, 'Uber', 55.25), (5, 'Uber', NULL), (6, 'Lyft', 39.90);

# COMMAND ----------

df_rename = spark.createDataFrame(
    [(8, "Uber", 41.00)],
    "row_id BIGINT, business STRING, fare DOUBLE",
)

# COMMAND ----------

df_rename.write.mode("append").saveAsTable("rideshare_dev.processed.fare_evolution_lab")

# COMMAND ----------

(
    df_rename.write.mode("append")
    .option("mergeSchema", "true")
    .saveAsTable("rideshare_dev.processed.fare_evolution_lab")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.fare_evolution_lab ORDER BY row_id

# COMMAND ----------

# DBTITLE 1,Scenario 3
# MAGIC %md
# MAGIC ## Scenario 3 — Type widening
# MAGIC
# MAGIC A small table with an `INT` column. Append a value too large for `INT`, with `mergeSchema`: first without type widening, then with it.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE rideshare_dev.processed.fare_widening_lab (trip_count INT, business STRING);
# MAGIC
# MAGIC INSERT INTO rideshare_dev.processed.fare_widening_lab VALUES (100, 'Uber');

# COMMAND ----------

df_big = spark.createDataFrame(
    [(3000000000, "Lyft")],
    "trip_count BIGINT, business STRING",
)

# COMMAND ----------

(
    df_big.write.mode("append")
    .option("mergeSchema", "true")
    .saveAsTable("rideshare_dev.processed.fare_widening_lab")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE rideshare_dev.processed.fare_widening_lab SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')

# COMMAND ----------

(
    df_big.write.mode("append")
    .option("mergeSchema", "true")
    .saveAsTable("rideshare_dev.processed.fare_widening_lab")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE rideshare_dev.processed.fare_widening_lab

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.fare_widening_lab

# COMMAND ----------

# DBTITLE 1,Scenario 4
# MAGIC %md
# MAGIC ## Scenario 4 — Incompatible type with mergeSchema
# MAGIC
# MAGIC The same DataFrame that notebook 03 rejected in Scenario 5: `passenger_fare` is text. Reset the table, then add `mergeSchema`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE rideshare_dev.processed.fare_evolution_lab (row_id BIGINT, business STRING, passenger_fare DOUBLE);
# MAGIC
# MAGIC INSERT INTO rideshare_dev.processed.fare_evolution_lab VALUES
# MAGIC   (1, 'Uber', 42.50), (2, 'Lyft', 37.80), (3, 'Uber', 55.25), (5, 'Uber', NULL), (6, 'Lyft', 39.90);

# COMMAND ----------

df_type = spark.createDataFrame(
    [(7, "Uber", "forty")],
    "row_id BIGINT, business STRING, passenger_fare STRING",
)

# COMMAND ----------

(
    df_type.write.mode("append")
    .option("mergeSchema", "true")
    .saveAsTable("rideshare_dev.processed.fare_evolution_lab")
)

# COMMAND ----------

# DBTITLE 1,Scenario 5
# MAGIC %md
# MAGIC ## Scenario 5 — Replace the schema with overwriteSchema
# MAGIC
# MAGIC Overwrite the table with a DataFrame where `passenger_fare` is `DECIMAL(10,2)` instead of `DOUBLE`. Reset the table, then try it without `overwriteSchema` and with it.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE rideshare_dev.processed.fare_evolution_lab (row_id BIGINT, business STRING, passenger_fare DOUBLE);
# MAGIC
# MAGIC INSERT INTO rideshare_dev.processed.fare_evolution_lab VALUES
# MAGIC   (1, 'Uber', 42.50), (2, 'Lyft', 37.80), (3, 'Uber', 55.25), (5, 'Uber', NULL), (6, 'Lyft', 39.90);

# COMMAND ----------

from decimal import Decimal

df_new = spark.createDataFrame(
    [(10, "Uber", Decimal("44.00")), (11, "Lyft", Decimal("36.50"))],
    "row_id BIGINT, business STRING, passenger_fare DECIMAL(10,2)",
)

# COMMAND ----------

df_new.write.mode("overwrite").saveAsTable("rideshare_dev.processed.fare_evolution_lab")

# COMMAND ----------

(
    df_new.write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("rideshare_dev.processed.fare_evolution_lab")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE rideshare_dev.processed.fare_evolution_lab

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.fare_evolution_lab ORDER BY row_id

# COMMAND ----------

# DBTITLE 1,Summary
# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC | Scenario | Without the option | With the option |
# MAGIC | -------- | ------------------ | --------------- |
# MAGIC | 1 — Extra column | Rejected | `mergeSchema`: column added, old rows `NULL` |
# MAGIC | 2 — Renamed column | Rejected | `mergeSchema`: `fare` added as a new column, data split across two columns |
# MAGIC | 3 — `INT` to `BIGINT` | Rejected (`mergeSchema`, type widening off) | Type widening on: column becomes `BIGINT` |
# MAGIC | 4 — `STRING` to `DOUBLE` | — | Still rejected with `mergeSchema` |
# MAGIC | 5 — `DOUBLE` to `DECIMAL(10,2)` | Overwrite rejected | `overwriteSchema`: schema replaced, old rows gone |
# MAGIC
# MAGIC **Next:** Module 12 — MERGE and Slowly Changing Dimensions.
