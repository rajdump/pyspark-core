# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Introduction to PySpark Joins
# MAGIC
# MAGIC A join combines rows from two DataFrames when their join key values match.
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
# MAGIC
# MAGIC Create two small DataFrames with columns from the rideshare driver data.
# MAGIC In both, one row is identified by `driver_id` and `trip_id` together.
# MAGIC
# MAGIC - `driver_trips`: the driver assigned to each trip
# MAGIC - `driver_trip_details`: the service type of each driver's trip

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

# MAGIC %md
# MAGIC ## 2. Join syntax
# MAGIC
# MAGIC ```python
# MAGIC left_df.join(right_df, on=..., how=...)
# MAGIC ```
# MAGIC
# MAGIC - `left_df`: the DataFrame you call `join` on (`driver_trips`)
# MAGIC - `right_df`: the DataFrame you join to it (`driver_trip_details`)
# MAGIC - `on`: the column or condition used to match rows
# MAGIC - `how`: the join type, such as `"inner"`
# MAGIC
# MAGIC An inner join keeps only rows whose key values exist in both DataFrames.
# MAGIC Only D001 with trip 8 exists in both, so the result has 1 row.

# COMMAND ----------

inner_join = driver_trips.join(
    driver_trip_details,
    on=["driver_id", "trip_id"],
    how="inner",
)
inner_join.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Join conditions
# MAGIC
# MAGIC ### 3a. String form — one column
# MAGIC
# MAGIC A string joins on one column with the same name in both DataFrames.
# MAGIC Joining on `driver_id` alone also matches D002, even though D002's trips
# MAGIC are different (4 and 5). The result has 2 rows, and `trip_id` appears twice
# MAGIC because only `driver_id` is merged.

# COMMAND ----------

string_join = driver_trips.join(
    driver_trip_details,
    on="driver_id",
    how="inner",
)
string_join.orderBy("driver_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3b. List form — multiple columns
# MAGIC
# MAGIC Section 2 used the list form: `on=["driver_id", "trip_id"]`. A row matches
# MAGIC only when **both** columns are equal, so D002 (trip 4 vs trip 5) does not
# MAGIC match. Each listed column appears once in the result.
# MAGIC
# MAGIC ### 3c. Boolean form — explicit condition
# MAGIC
# MAGIC A Boolean expression compares columns from each DataFrame. Combine
# MAGIC conditions with `&`. The result matches the list form, but keeps both
# MAGIC copies of `driver_id` and `trip_id`. Use this form when the key columns
# MAGIC have different names in the two DataFrames.

# COMMAND ----------

boolean_join = driver_trips.join(
    driver_trip_details,
    on=(driver_trips.driver_id == driver_trip_details.driver_id)
    & (driver_trips.trip_id == driver_trip_details.trip_id),
    how="inner",
)
boolean_join.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Join types
# MAGIC
# MAGIC D001 with trip 8 exists in both DataFrames. D002 with trip 4 exists only in
# MAGIC `driver_trips`, and D002 with trip 5 exists only in `driver_trip_details`.
# MAGIC
# MAGIC ### 4a. Inner join
# MAGIC
# MAGIC Keeps only rows that match in both DataFrames: 1 row.

# COMMAND ----------

driver_trips.join(
    driver_trip_details, on=["driver_id", "trip_id"], how="inner"
).orderBy("driver_id", "trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4b. Left join
# MAGIC
# MAGIC Keeps every `driver_trips` row: 2 rows. D002 with trip 4 has no match, so
# MAGIC `service_type` is `NULL`.

# COMMAND ----------

driver_trips.join(
    driver_trip_details, on=["driver_id", "trip_id"], how="left"
).orderBy("driver_id", "trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4c. Right join
# MAGIC
# MAGIC Keeps every `driver_trip_details` row: 2 rows. D002 with trip 5 has no
# MAGIC match, so `driver_name` is `NULL`.

# COMMAND ----------

driver_trips.join(
    driver_trip_details, on=["driver_id", "trip_id"], how="right"
).orderBy("driver_id", "trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4d. Full join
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
# MAGIC - How Spark executes a join (sort-merge or broadcast) is covered in
# MAGIC   `03 - Lookup Joins, Columns, and Broadcast`.
# MAGIC
# MAGIC **Next:** `02 - Silent Join Failures and Validation`
