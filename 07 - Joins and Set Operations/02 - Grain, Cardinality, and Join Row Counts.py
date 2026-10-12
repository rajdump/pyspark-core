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
# MAGIC - Explain why `NULL` join keys do not match, and match them with `eqNullSafe`.
# MAGIC - Explain how a cross join pairs every row with every row.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC Create two small DataFrames from the rideshare driver data: one with
# MAGIC drivers and one with the trips assigned to each driver. Trip 101 has no
# MAGIC assigned driver, so its `driver_id` is `NULL`.

# COMMAND ----------

from pyspark.sql import functions as F

drivers = spark.createDataFrame(  # noqa: F821
    [("D001", "Ravi Kumar"), ("D002", "Priya Sharma")],
    ["driver_id", "driver_name"],
)

driver_trips = spark.createDataFrame(  # noqa: F821
    [("D001", 8), ("D001", 25), ("D001", 43), ("D002", 4), (None, 101)],
    ["driver_id", "trip_id"],
)

drivers.show()
driver_trips.orderBy("trip_id").show()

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
# MAGIC | M:M | Many | Many | `driver_trips` joined to itself on `driver_id` (Section 4) |
# MAGIC
# MAGIC In the 1:M join below, the one D001 row in `drivers` matches three rows in
# MAGIC `driver_trips`, so `Ravi Kumar` repeats on each of D001's trips. The join
# MAGIC returns 4 rows. Trip 101 is missing because its `driver_id` is `NULL`
# MAGIC (Section 6).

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
# MAGIC Joining `driver_trips` to itself on `driver_id` pairs each trip with every
# MAGIC trip by the same driver. D001 is repeated on both sides, so the join is M:M:
# MAGIC
# MAGIC | `driver_id` | Rows on the left | Rows on the right | Joined rows |
# MAGIC |---|---|---|---|
# MAGIC | D001 | 3 | 3 | 3 × 3 = 9 |
# MAGIC | D002 | 1 | 1 | 1 × 1 = 1 |
# MAGIC | `NULL` | 1 | 1 | 0 (Section 6) |
# MAGIC | Total | 5 | 5 | 10 |
# MAGIC
# MAGIC The join returns 10 rows from a 5-row DataFrame.
# MAGIC
# MAGIC To join a DataFrame to itself, give each side a name with `.alias()`. Then
# MAGIC `a.trip_id` and `b.trip_id` refer to the two sides.

# COMMAND ----------

a = driver_trips.alias("a")
b = driver_trips.alias("b")

a.join(b, on="driver_id", how="inner").select(
    "driver_id",
    F.col("a.trip_id").alias("trip_id"),
    F.col("b.trip_id").alias("paired_trip_id"),
).orderBy("driver_id", "trip_id", "paired_trip_id").show()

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
# MAGIC row has its own key.
# MAGIC
# MAGIC - `drivers`: 2 rows, 2 distinct keys, 0 `NULL`. The key is unique.
# MAGIC - `driver_trips`: 5 rows, 2 distinct keys, 1 `NULL`. Keys repeat, and one
# MAGIC   key is missing.

# COMMAND ----------

print("drivers")
drivers.select(
    F.count("*").alias("row_count"),
    F.countDistinct("driver_id").alias("distinct_driver_id"),
    F.sum(F.when(F.col("driver_id").isNull(), 1).otherwise(0)).alias("null_driver_id"),
).show()

print("driver_trips")
driver_trips.select(
    F.count("*").alias("row_count"),
    F.countDistinct("driver_id").alias("distinct_driver_id"),
    F.sum(F.when(F.col("driver_id").isNull(), 1).otherwise(0)).alias("null_driver_id"),
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. NULL join keys
# MAGIC
# MAGIC Standard equality never matches `NULL`. `NULL = 'D001'` is not true, and
# MAGIC `NULL = NULL` is not true either.
# MAGIC
# MAGIC - An inner join from `driver_trips` to `drivers` drops trip 101: 4 rows.
# MAGIC - A left join keeps trip 101, with `driver_name` as `NULL`: 5 rows.

# COMMAND ----------

driver_trips.join(drivers, on="driver_id", how="inner").orderBy("trip_id").show()

# COMMAND ----------

driver_trips.join(drivers, on="driver_id", how="left").orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Matching NULL keys with `eqNullSafe`
# MAGIC
# MAGIC Join `driver_trips` to itself on `driver_id` and `trip_id`. Every row
# MAGIC should find itself.
# MAGIC
# MAGIC - With `==`, trip 101 does not find itself, because `NULL = NULL` is not
# MAGIC   true: 4 rows.
# MAGIC - With `eqNullSafe` (Module 3), two `NULL` values count as equal, so trip
# MAGIC   101 finds itself: 5 rows.
# MAGIC
# MAGIC `eqNullSafe` is a Column method, so it needs the Boolean join form.

# COMMAND ----------

a.join(
    b,
    on=(F.col("a.driver_id") == F.col("b.driver_id"))
    & (F.col("a.trip_id") == F.col("b.trip_id")),
    how="inner",
).select("a.driver_id", "a.trip_id").orderBy("trip_id").show()

# COMMAND ----------

a.join(
    b,
    on=F.col("a.driver_id").eqNullSafe(F.col("b.driver_id"))
    & (F.col("a.trip_id") == F.col("b.trip_id")),
    how="inner",
).select("a.driver_id", "a.trip_id").orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Cross joins
# MAGIC
# MAGIC A **cross join** pairs every row of one DataFrame with every row of the
# MAGIC other. It has no join key.
# MAGIC
# MAGIC Pairing every driver with every trip lists every possible driver–trip
# MAGIC assignment: 2 drivers × 5 trips = 10 rows.

# COMMAND ----------

drivers.crossJoin(driver_trips.select("trip_id")).orderBy(
    "driver_id", "trip_id"
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC A join condition that is always true gives the same result. `F.lit(True)`
# MAGIC is true for every pair of rows, so every driver matches every trip. Use
# MAGIC `crossJoin()` when you want all combinations, so the intent is clear.

# COMMAND ----------

drivers.join(driver_trips.select("trip_id"), on=F.lit(True), how="inner").orderBy(
    "driver_id", "trip_id"
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - Grain is what one row represents. Cardinality is how many rows on each side share a join key.
# MAGIC - For each key, a join returns (rows on the left) × (rows on the right), so repeated keys on both sides multiply rows.
# MAGIC - Compare `count("*")`, `countDistinct()`, and the `NULL` count to find repeated or missing keys before joining.
# MAGIC - `NULL` keys never match with standard equality. Use `eqNullSafe` in a Boolean condition when two `NULL` keys must match.
# MAGIC - A cross join, or an always-true condition, pairs every row with every row.
# MAGIC
# MAGIC **Next:** `03 - Lookup Joins, Columns, and Broadcast`
