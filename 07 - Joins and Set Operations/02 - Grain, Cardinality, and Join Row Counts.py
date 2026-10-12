# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 - Grain, Cardinality, and Join Row Counts
# MAGIC
# MAGIC Notebook 01 showed how to write a join. This notebook explains how many
# MAGIC rows a join returns, and why.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Understand grain and join relationships: 1:1, 1:M, M:1, and M:M.
# MAGIC - Explain how repeated join keys can increase the number of rows in a join result.
# MAGIC - Use `count()`, `countDistinct()`, and `NULL` counts to check join keys.
# MAGIC - Understand why `NULL` join keys do not match with standard equality and how `eqNullSafe()` changes this behavior.
# MAGIC - Understand how a cross join creates every possible combination of rows from two DataFrames.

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
    ["drivecr_id", "driver_name"],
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
# MAGIC Grain describes what one row represents, while cardinality describes how many rows from each DataFrame can share the same join key.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1:1

# COMMAND ----------

driver_trips.join(trips, on="trip_id", how="inner").orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1:M

# COMMAND ----------

drivers.join(driver_trips, on="driver_id", how="inner").orderBy(
    "driver_id", "trip_id"
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### M:1

# COMMAND ----------

driver_trips.join(drivers, on="driver_id", how="inner").orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### M:M

# COMMAND ----------

driver_zones = (
    drivers.join(driver_trips, on="driver_id", how="inner")
    .join(trips, on="trip_id", how="inner")
    .select("driver_name", "pickup_location_id")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Key profiling
# MAGIC
# MAGIC Before joining, we can check whether the join keys contain repeated or NULL values.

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

# COMMAND ----------

drivers.join(driver_trips, on="driver_id", how="inner").orderBy(
    "driver_id", "trip_id"
).show()

# COMMAND ----------

drivers.alias("a").join(driver_trips.alias("b"), on=F.col("a.driver_id").eqNullSafe(F.col("b.driver_id"))).orderBy(
    "b.driver_id", "trip_id"
).show()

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