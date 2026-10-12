# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Grain, Cardinality, and Join Row Counts
# MAGIC
# MAGIC Notebook 01 showed how to write a join. This notebook explains how many
# MAGIC rows a join returns, and why.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Explain why a join can return more rows than either input DataFrame.
# MAGIC - Check join keys for repeated and `NULL` values before joining.
# MAGIC - Explain what happens to `NULL` join keys and in a cross join.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC Create two small DataFrames from the rideshare driver data: one with
# MAGIC drivers and one with the trips assigned to each driver.

# COMMAND ----------

from pyspark.sql import functions as F

drivers = spark.createDataFrame(  # noqa: F821
    [("D001", "Ravi Kumar"), ("D002", "Priya Sharma")],
    ["driver_id", "driver_name"],
)

driver_trips = spark.createDataFrame(  # noqa: F821
    [("D001", 8), ("D001", 25), ("D001", 43), ("D002", 4)],
    ["driver_id", "trip_id"],
)

drivers.show()
driver_trips.orderBy("driver_id", "trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Grain
# MAGIC
# MAGIC **Grain** is what one row represents.
# MAGIC
# MAGIC - `drivers`: one row per driver. Each `driver_id` appears once.
# MAGIC - `driver_trips`: one row per trip. D001 has three trips, so D001 appears
# MAGIC   three times.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Cardinality
# MAGIC
# MAGIC **Cardinality** describes how many rows on each side of a join can share
# MAGIC the same key value.
# MAGIC
# MAGIC | Relationship | Rows per key on the left | Rows per key on the right | Example |
# MAGIC |---|---|---|---|
# MAGIC | 1:1 | One | One | `trip` and `trip_time`: the course sample data has one record per `trip_id` in both |
# MAGIC | 1:M | One | Many | `drivers` joined to `driver_trips` on `driver_id` |
# MAGIC | M:1 | Many | One | `driver_trips` joined to `drivers` on `driver_id` |
# MAGIC | M:M | Many | Many | Both sides repeat the key (Section 4) |
# MAGIC
# MAGIC In the 1:M join below, the one D001 row in `drivers` matches three rows in
# MAGIC `driver_trips`. The join returns 4 rows, and `Ravi Kumar` repeats on each
# MAGIC of D001's trips.

# COMMAND ----------

drivers.join(driver_trips, on="driver_id", how="inner").orderBy(
    "driver_id", "trip_id"
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Join row multiplication
# MAGIC
# MAGIC For each key, the join returns (rows on the left) × (rows on the right).
# MAGIC
# MAGIC `drivers_loaded_twice` contains the D001 row twice, as if the same driver
# MAGIC record was loaded two times. D001 is now repeated on both sides, so the
# MAGIC join is M:M for D001:
# MAGIC
# MAGIC | `driver_id` | Rows in `drivers_loaded_twice` | Rows in `driver_trips` | Joined rows |
# MAGIC |---|---|---|---|
# MAGIC | D001 | 2 | 3 | 2 × 3 = 6 |
# MAGIC | D002 | 1 | 1 | 1 × 1 = 1 |
# MAGIC | Total | 3 | 4 | 7 |
# MAGIC
# MAGIC The join returns 7 rows: more than either input DataFrame.

# COMMAND ----------

drivers_loaded_twice = spark.createDataFrame(  # noqa: F821
    [("D001", "Ravi Kumar"), ("D001", "Ravi Kumar"), ("D002", "Priya Sharma")],
    ["driver_id", "driver_name"],
)

drivers_loaded_twice.join(driver_trips, on="driver_id", how="inner").orderBy(
    "driver_id", "trip_id"
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Key profiling
# MAGIC
# MAGIC A key is **unique** when each value appears in only one row. To check a
# MAGIC key before joining, compare three counts:
# MAGIC
# MAGIC - `count("*")`: the number of rows
# MAGIC - `countDistinct("driver_id")`: the number of different non-`NULL` keys
# MAGIC - the number of rows where the key is `NULL`
# MAGIC
# MAGIC If the row count equals the distinct count and the `NULL` count is 0, each
# MAGIC row has its own key. `drivers` passes this check. `drivers_loaded_twice` has
# MAGIC 3 rows but only 2 distinct keys, so a key is repeated.

# COMMAND ----------

print("drivers")
drivers.select(
    F.count("*").alias("row_count"),
    F.countDistinct("driver_id").alias("distinct_driver_id"),
    F.sum(F.when(F.col("driver_id").isNull(), 1).otherwise(0)).alias("null_driver_id"),
).show()

print("drivers_loaded_twice")
drivers_loaded_twice.select(
    F.count("*").alias("row_count"),
    F.countDistinct("driver_id").alias("distinct_driver_id"),
    F.sum(F.when(F.col("driver_id").isNull(), 1).otherwise(0)).alias("null_driver_id"),
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. NULL join keys
# MAGIC
# MAGIC Trip 101 has no assigned driver, so its `driver_id` is `NULL`.
# MAGIC
# MAGIC Standard equality never matches `NULL`. `NULL = 'D001'` is not true, and
# MAGIC `NULL = NULL` is not true either, so two `NULL` keys would not match.
# MAGIC
# MAGIC - An inner join drops trip 101: 4 rows.
# MAGIC - A left join from `driver_trips_with_unassigned` keeps trip 101, with
# MAGIC   `driver_name` as `NULL`: 5 rows.

# COMMAND ----------

driver_trips_with_unassigned = spark.createDataFrame(  # noqa: F821
    [("D001", 8), ("D001", 25), ("D001", 43), ("D002", 4), (None, 101)],
    ["driver_id", "trip_id"],
)

driver_trips_with_unassigned.select(
    F.count("*").alias("row_count"),
    F.sum(F.when(F.col("driver_id").isNull(), 1).otherwise(0)).alias("null_driver_id"),
).show()

# COMMAND ----------

driver_trips_with_unassigned.join(drivers, on="driver_id", how="inner").orderBy(
    "trip_id"
).show()

# COMMAND ----------

driver_trips_with_unassigned.join(drivers, on="driver_id", how="left").orderBy(
    "trip_id"
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Cross joins
# MAGIC
# MAGIC A **cross join** pairs every row of one DataFrame with every row of the
# MAGIC other. It has no join key. 2 drivers × 2 service types = 4 rows.

# COMMAND ----------

service_types = spark.createDataFrame(  # noqa: F821
    [("Standard",), ("Premium",)],
    ["service_type"],
)

drivers.crossJoin(service_types).orderBy("driver_id", "service_type").show()

# COMMAND ----------

# MAGIC %md
# MAGIC A join condition that is always true gives the same result. `F.lit(True)`
# MAGIC is true for every pair of rows, so every driver matches every service type.
# MAGIC Use `crossJoin()` when you want all combinations, so the intent is clear.

# COMMAND ----------

drivers.join(service_types, on=F.lit(True), how="inner").orderBy(
    "driver_id", "service_type"
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - Grain is what one row represents. Cardinality is how many rows on each side share a join key.
# MAGIC - For each key, a join returns (rows on the left) × (rows on the right), so repeated keys on both sides multiply rows.
# MAGIC - Compare `count("*")`, `countDistinct()`, and the `NULL` count to find repeated or missing keys before joining.
# MAGIC - `NULL` keys never match with standard equality. A cross join, or an always-true condition, pairs every row with every row.
# MAGIC
# MAGIC **Next:** `03 - Lookup Joins, Columns, and Broadcast`
