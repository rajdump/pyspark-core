# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 - Schema Enforcement
# MAGIC
# MAGIC This notebook creates its own small table. It doesn't need notebooks 00–02.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - See which writes Delta accepts and which it rejects.
# MAGIC - Check that a rejected write leaves the table unchanged.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Create a small table with three columns.

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.fare_schema_lab

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE rideshare_dev.processed.fare_schema_lab (
# MAGIC   row_id BIGINT,
# MAGIC   business STRING,
# MAGIC   passenger_fare DOUBLE
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE rideshare_dev.processed.fare_schema_lab

# COMMAND ----------

# Helper: show the error type and its first line instead of stopping the notebook.
def try_append(df):
    try:
        df.write.mode("append").saveAsTable("rideshare_dev.processed.fare_schema_lab")
        print("Write succeeded")
    except Exception as e:
        print(type(e).__name__)
        print(str(e).splitlines()[0])

# COMMAND ----------

# DBTITLE 1,Scenario 1
# MAGIC %md
# MAGIC ## Scenario 1 — Same schema
# MAGIC
# MAGIC Append rows whose columns and types match the table.

# COMMAND ----------

df_same = spark.createDataFrame(
    [(1, "Uber", 42.50), (2, "Lyft", 37.80), (3, "Uber", 55.25)],
    "row_id BIGINT, business STRING, passenger_fare DOUBLE",
)
display(df_same)

# COMMAND ----------

try_append(df_same)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.fare_schema_lab ORDER BY row_id

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_schema_lab) ORDER BY version

# COMMAND ----------

# DBTITLE 1,Scenario 2
# MAGIC %md
# MAGIC ## Scenario 2 — Extra column
# MAGIC
# MAGIC Append rows with a column the table doesn't have: `tip_amount`.

# COMMAND ----------

df_extra = spark.createDataFrame(
    [(4, "Lyft", 48.10, 5.00)],
    "row_id BIGINT, business STRING, passenger_fare DOUBLE, tip_amount DOUBLE",
)
display(df_extra)

# COMMAND ----------

try_append(df_extra)

# COMMAND ----------

# MAGIC %md
# MAGIC Check the history. A rejected write doesn't add a version.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_schema_lab) ORDER BY version

# COMMAND ----------

# DBTITLE 1,Scenario 3
# MAGIC %md
# MAGIC ## Scenario 3 — Missing column
# MAGIC
# MAGIC Append rows without the `passenger_fare` column.

# COMMAND ----------

df_missing = spark.createDataFrame(
    [(5, "Uber")],
    "row_id BIGINT, business STRING",
)
display(df_missing)

# COMMAND ----------

try_append(df_missing)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.fare_schema_lab ORDER BY row_id

# COMMAND ----------

# DBTITLE 1,Scenario 4
# MAGIC %md
# MAGIC ## Scenario 4 — Different column order
# MAGIC
# MAGIC Append rows with the same columns in a different order.

# COMMAND ----------

df_order = spark.createDataFrame(
    [(39.90, 6, "Lyft")],
    "passenger_fare DOUBLE, row_id BIGINT, business STRING",
)
display(df_order)

# COMMAND ----------

try_append(df_order)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.fare_schema_lab ORDER BY row_id

# COMMAND ----------

# DBTITLE 1,Scenario 5
# MAGIC %md
# MAGIC ## Scenario 5 — Wrong data type
# MAGIC
# MAGIC Append a row where `passenger_fare` is text instead of a number.

# COMMAND ----------

df_type = spark.createDataFrame(
    [(7, "Uber", "forty")],
    "row_id BIGINT, business STRING, passenger_fare STRING",
)
display(df_type)

# COMMAND ----------

try_append(df_type)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.fare_schema_lab ORDER BY row_id

# COMMAND ----------

# MAGIC %md
# MAGIC Check the full history.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_schema_lab) ORDER BY version

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE rideshare_dev.processed.fare_schema_lab

# COMMAND ----------

# DBTITLE 1,Summary
# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC | Concept | Key takeaway |
# MAGIC | --- | --- |
# MAGIC | Schema enforcement | Delta checks each write against the table's columns and types before saving it. |
# MAGIC | Rejected write | Nothing is saved, and no version is added. |
# MAGIC | Accepted differences | A missing column that allows `NULL` (filled with `NULL`), and a different column order (matched by name). |
# MAGIC | Rejected differences | An extra column, and, in this lab, a `STRING` value for a `DOUBLE` column. |
# MAGIC
# MAGIC **Next:** `04 - Schema Evolution`