# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Grain, Cardinality, and Join Row Counts
# MAGIC
# MAGIC Notebook 01 showed how to write a join. This notebook explains how many
# MAGIC rows a join returns, and why.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Identify 1:1, 1:M, M:1, and M:M joins.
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
# MAGIC Create three small DataFrames from the rideshare data:
# MAGIC
# MAGIC - `drivers`: one row per driver.
# MAGIC - `driver_trips`: each trip with its assigned driver. Trip 101 has no
# MAGIC   assigned driver, so its `driver_id` is `NULL`.
# MAGIC - `trips`: each trip with its service type and pickup location.

# COMMAND ----------

from pyspark.sql import functions as F

drivers = spark.createDataFrame(  # noqa: F821
    [("D001", "Ravi Kumar"), ("D002", "Priya Sharma")],
    ["driver_id", "driver_name"],
)

driver_trips = spark.createDataFrame(  # noqa: F821
    [("D001", 8), ("D001", 25), ("D001", 43), ("D002", 4), ("D002", 5), (None, 101)],
    ["driver_id", "trip_id"],
)

trips = spark.createDataFrame(  # noqa: F821
    [
        (4, "Standard", 10),
        (5, "Premium", 8),
        (8, "Premium", 1),
        (25, "Standard", 8),
        (43, "XL", 9),
        (101, "Premium", 5),
    ],
    ["trip_id", "service_type", "pickup_location_id"],
)

drivers.show()
driver_trips.orderBy("trip_id").show()
trips.orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Grain and cardinality
# MAGIC
# MAGIC **Grain** is what one row represents.
# MAGIC
# MAGIC - `drivers`: one row per driver. Each `driver_id` appears once.
# MAGIC - `driver_trips`: one row per trip. D001 appears three times and D002
# MAGIC   twice.
# MAGIC - `trips`: one row per trip. Pickup location 8 appears twice (trips 5
# MAGIC   and 25).
# MAGIC
# MAGIC **Cardinality** describes how many rows on each side of a join share the
# MAGIC same key value. For each key, a join returns (rows on the left) × (rows on
# MAGIC the right).
# MAGIC
# MAGIC | Relationship | Rows per key on the left | Rows per key on the right | Example |
# MAGIC |---|---|---|---|
# MAGIC | 1:1 | One | One | `driver_trips` joined to `trips` on `trip_id` |
# MAGIC | 1:M | One | Many | `drivers` joined to `driver_trips` on `driver_id` |
# MAGIC | M:1 | Many | One | `driver_trips` joined to `drivers` on `driver_id` |
# MAGIC | M:M | Many | Many | `trips` joined to itself on `pickup_location_id` |

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1:1
# MAGIC
# MAGIC Each `trip_id` appears once in `driver_trips` and once in `trips`, so each
# MAGIC trip matches one row. The join returns 6 rows.

# COMMAND ----------

driver_trips.join(trips, on="trip_id", how="inner").orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1:M
# MAGIC
# MAGIC The one D001 row in `drivers` matches three rows in `driver_trips`, so
# MAGIC `Ravi Kumar` repeats on each of D001's trips. D002 matches two rows. The
# MAGIC join returns 5 rows. Trip 101 is missing because its `driver_id` is
# MAGIC `NULL` (Section 4).

# COMMAND ----------

drivers.join(driver_trips, on="driver_id", how="inner").orderBy(
    "driver_id", "trip_id"
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### M:1
# MAGIC
# MAGIC The same join with the sides swapped. Many trips on the left match one
# MAGIC driver on the right. The join returns the same 5 rows.

# COMMAND ----------

driver_trips.join(drivers, on="driver_id", how="inner").orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### M:M
# MAGIC
# MAGIC Which trips started in the same pickup zone? Join `trips` to itself on
# MAGIC `pickup_location_id`. To join a DataFrame to itself, give each side a name
# MAGIC with `.alias()`. Then `t1.trip_id` and `t2.trip_id` refer to the two
# MAGIC sides.
# MAGIC
# MAGIC | `pickup_location_id` | Rows on the left | Rows on the right | Joined rows |
# MAGIC |---|---|---|---|
# MAGIC | 8 | 2 | 2 | 2 × 2 = 4 |
# MAGIC | 1 | 1 | 1 | 1 |
# MAGIC | 5 | 1 | 1 | 1 |
# MAGIC | 9 | 1 | 1 | 1 |
# MAGIC | 10 | 1 | 1 | 1 |
# MAGIC | Total | 6 | 6 | 8 |
# MAGIC
# MAGIC The join returns 8 rows from a 6-row DataFrame. When a key repeats on both
# MAGIC sides, rows multiply.

# COMMAND ----------

t1 = trips.alias("t1")
t2 = trips.alias("t2")

t1.join(t2, on="pickup_location_id", how="inner").select(
    "pickup_location_id",
    F.col("t1.trip_id").alias("trip_id"),
    F.col("t2.trip_id").alias("paired_trip_id"),
).orderBy("pickup_location_id", "trip_id", "paired_trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Key profiling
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
# MAGIC - `driver_trips`: 6 rows, 2 distinct keys, 1 `NULL`. Keys repeat, and one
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
# MAGIC ## 4. NULL join keys
# MAGIC
# MAGIC Standard equality never matches `NULL`. `NULL = 'D001'` is not true, and
# MAGIC `NULL = NULL` is not true either.
# MAGIC
# MAGIC The M:1 inner join in Section 2 dropped trip 101: 5 rows. A left join
# MAGIC keeps trip 101, with `driver_name` as `NULL`: 6 rows.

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
# MAGIC   true: 5 rows.
# MAGIC - With `eqNullSafe` (Module 3), two `NULL` values count as equal, so trip
# MAGIC   101 finds itself: 6 rows.
# MAGIC
# MAGIC `eqNullSafe` is a Column method, so it needs the Boolean join form.

# COMMAND ----------

a = driver_trips.alias("a")
b = driver_trips.alias("b")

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
# MAGIC ## 5. Cross joins
# MAGIC
# MAGIC A **cross join** pairs every row of one DataFrame with every row of the
# MAGIC other. It has no join key.
# MAGIC
# MAGIC A report must list every driver against every service type, including
# MAGIC combinations with no trips. Cross join `drivers` with the distinct
# MAGIC service types in `trips`: 2 drivers × 3 service types = 6 rows.

# COMMAND ----------

service_types = trips.select("service_type").distinct()
grid = drivers.crossJoin(service_types)

grid.orderBy("driver_id", "service_type").show()

# COMMAND ----------

# MAGIC %md
# MAGIC Left join the grid to the trips each driver actually did. The join
# MAGIC returns 6 rows. D002 has no XL trip, so its `trip_id` is `NULL`. Without
# MAGIC the grid, the D002 and XL row would not exist.
# MAGIC
# MAGIC If a join condition is always true, every row matches every row and the
# MAGIC join behaves like a cross join. Use `crossJoin()` when you want all
# MAGIC combinations, so the intent is clear.

# COMMAND ----------

driver_services = driver_trips.join(trips, on="trip_id", how="inner").select(
    "driver_id", "service_type", "trip_id"
)

grid.join(driver_services, on=["driver_id", "service_type"], how="left").orderBy(
    "driver_id", "service_type"
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - Grain is what one row represents. Cardinality is how many rows on each side share a join key: 1:1, 1:M, M:1, or M:M.
# MAGIC - For each key, a join returns (rows on the left) × (rows on the right), so keys that repeat on both sides multiply rows.
# MAGIC - Compare `count("*")`, `countDistinct()`, and the `NULL` count to find repeated or missing keys before joining.
# MAGIC - `NULL` keys never match with standard equality. Use `eqNullSafe` in a Boolean condition when two `NULL` keys must match.
# MAGIC - A cross join pairs every row with every row. Use it to build every combination, such as every driver with every service type.
# MAGIC
# MAGIC **Next:** `03 - Lookup Joins, Columns, and Broadcast`
