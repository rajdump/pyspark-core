# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - Introduction to PySpark Joins
# MAGIC
# MAGIC A join combines rows from two DataFrames based on matching join key values.
# MAGIC The join type determines which matched and unmatched rows appear in the result.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Write a join with `df1.join(df2, on, how)`.
# MAGIC - Write the join condition as a string, a list, or a Boolean expression.
# MAGIC - Compare inner, left, right, and full joins when keys are unmatched.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.

# COMMAND ----------

# MAGIC %md
# MAGIC Create two small DataFrames: one containing trips assigned to drivers and the other containing the service type for each trip.

# COMMAND ----------

driver_trips = spark.createDataFrame(  # noqa: F821
    [("D001", 8, "Ravi Kumar"), ("D002", 4, "Priya Sharma")],
    ["driver_id", "trip_id", "driver_name"],
)

driver_trip_details = spark.createDataFrame(  # noqa: F821
    [("D001", 8, "Premium"), ("D002", 5, "Premium")],
    ["driver_id", "trip_id", "service_type"],
)

driver_trips.show()
driver_trip_details.show()

# COMMAND ----------

# DBTITLE 1,Cell 5
# MAGIC %md
# MAGIC ## 2. Join syntax
# MAGIC
# MAGIC ### Single-column join

# COMMAND ----------

inner_join = driver_trips.join(
    driver_trip_details,
    on="trip_id",
    how="inner",
)
inner_join.show()

# COMMAND ----------

# DBTITLE 1,Cell 7
boolean_join = driver_trips.join(
    driver_trip_details,
    on=(driver_trips.trip_id == driver_trip_details.trip_id),
    how="inner",
)
boolean_join.show()

# COMMAND ----------

# DBTITLE 1,Multi-column join label
# MAGIC %md
# MAGIC ### Multi-column join

# COMMAND ----------

inner_join = driver_trips.join(
    driver_trip_details,
    on=["driver_id", "trip_id"],
    how="inner",
)
inner_join.show()

# COMMAND ----------

# DBTITLE 1,Cell 10
boolean_join = driver_trips.join(
    driver_trip_details,
    on=(driver_trips.driver_id == driver_trip_details.driver_id)
    & (driver_trips.trip_id == driver_trip_details.trip_id),
    how="inner",
)
boolean_join.show()

# COMMAND ----------

# DBTITLE 1,Cell 11 - Join types
# MAGIC %md
# MAGIC ## 3. Join types
# MAGIC
# MAGIC ### 3a. Inner join
# MAGIC
# MAGIC Keeps only rows that match in both DataFrames: 1 row.

# COMMAND ----------

driver_trips.join(
    driver_trip_details, on=["driver_id", "trip_id"], how="inner"
).orderBy("driver_id", "trip_id").show()

# COMMAND ----------

# DBTITLE 1,Cell 13 - Left join
# MAGIC %md
# MAGIC ### 3b. Left join
# MAGIC
# MAGIC Keeps every `driver_trips` row: 2 rows. D002 with trip 4 has no match, so
# MAGIC `service_type` is `NULL`.

# COMMAND ----------

driver_trips.join(
    driver_trip_details, on=["driver_id", "trip_id"], how="left"
).orderBy("driver_id", "trip_id").show()

# COMMAND ----------

# DBTITLE 1,Cell 15 - Right join
# MAGIC %md
# MAGIC ### 3c. Right join
# MAGIC
# MAGIC Keeps every `driver_trip_details` row: 2 rows. D002 with trip 5 has no
# MAGIC match, so `driver_name` is `NULL`.

# COMMAND ----------

driver_trips.join(
    driver_trip_details, on=["driver_id", "trip_id"], how="right"
).orderBy("driver_id", "trip_id").show()

# COMMAND ----------

# DBTITLE 1,Cell 17 - Full join
# MAGIC %md
# MAGIC ### 3d. Full join
# MAGIC
# MAGIC Keeps every row from both DataFrames: 3 rows. Each unmatched row has
# MAGIC `NULL` in the columns from the other DataFrame.

# COMMAND ----------

driver_trips.join(
    driver_trip_details, on=["driver_id", "trip_id"], how="full"
).orderBy("driver_id", "trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - `left_df.join(right_df, on, how)`: `on` decides which rows match; `how`
# MAGIC   decides which unmatched rows are kept.
# MAGIC - String and list forms join on columns with the same name and keep one
# MAGIC   copy of each key column.
# MAGIC - A Boolean condition keeps both copies and can join columns with
# MAGIC   different names.
# MAGIC - Inner keeps matched rows only; left, right, and full also keep unmatched
# MAGIC   rows and fill the other side's columns with `NULL`.
# MAGIC - A cross join pairs every row of one DataFrame with every row of the
# MAGIC   other, without a join key. It is covered in the next lesson.
# MAGIC
# MAGIC **Next:** `02 - Silent Join Failures and Validation`