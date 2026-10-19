# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 - Collections and Distinct Counts
# MAGIC
# MAGIC The previous notebooks in this module reduced each group to a single number — a count,
# MAGIC a sum, or an average. This notebook extends grouped aggregations to collecting values
# MAGIC into arrays and counting distinct value combinations.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Collect all grouped values into an array, keeping duplicates, with `collect_list()`.
# MAGIC - Collect unique grouped values into an array with `collect_set()`.
# MAGIC - Sort collected arrays for consistent comparison with `sort_array()`.
# MAGIC - Count distinct value combinations across multiple columns with `countDistinct()`.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC This notebook uses the `trip_driver_assignment` table built in Module 7 (Notebook `07`).
# MAGIC Each row represents one driver-trip assignment: 100 assignments across 12 drivers.
# MAGIC
# MAGIC Sections 1–3 work with drivers D001 and D002 only, keeping the output short enough to
# MAGIC compare row by row. Section 4 uses the full table.

# COMMAND ----------

from pyspark.sql import functions as F

trip_driver_assignment = spark.table("rideshare_dev.processed.trip_driver_assignment")  # noqa: F821

print("trip_driver_assignment rows:", trip_driver_assignment.count())


D001_D002 = trip_driver_assignment.filter(
    trip_driver_assignment["driver_id"].isin("D001", "D002")
).orderBy("driver_id", "trip_id")

D001_D002.select(
    "driver_id",
    "trip_id",
    "service_type"
).show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Section 1 - collect_list
# MAGIC %md
# MAGIC ## 1. Collect every service type with `collect_list()`
# MAGIC
# MAGIC **Question:** Which service types did D001 and D002 handle across their assignments?
# MAGIC
# MAGIC `collect_list()` gathers the `service_type` value from each row in a group into an
# MAGIC array — one element per assignment. The same service type appears more than once when
# MAGIC a driver handled multiple trips of that type.

# COMMAND ----------

D001_D002.groupBy("driver_id").agg(
    F.collect_list("service_type").alias("all_service_types"),
).orderBy("driver_id").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Each array has one entry per assignment. Service types repeat in `all_service_types`
# MAGIC wherever the driver handled more than one trip of that type.

# COMMAND ----------

# DBTITLE 1,Section 2 - collect_set
# MAGIC %md
# MAGIC ## 2. Collect distinct service types with `collect_set()`
# MAGIC
# MAGIC **Question:** Which different service types did each driver handle?
# MAGIC
# MAGIC `collect_set()` returns the same kind of array but keeps each distinct value only once,
# MAGIC regardless of how many times it appears in the group.

# COMMAND ----------

D001_D002.groupBy("driver_id").agg(
    F.collect_set("service_type").alias("unique_service_types"),
).orderBy("driver_id").show(3, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC The `unique_service_types` arrays are shorter than the `all_service_types` arrays from
# MAGIC Section 1 because duplicates are removed. Neither `collect_list()` nor `collect_set()`
# MAGIC guarantees the order of values in its array, which makes results from two runs hard to
# MAGIC compare directly.

# COMMAND ----------

# DBTITLE 1,Section 3 - sort_array
# MAGIC %md
# MAGIC ## 3. Sort collected arrays with `sort_array()`
# MAGIC
# MAGIC `sort_array()` resolves the ordering problem: it sorts the elements inside an array,
# MAGIC producing consistent output across runs. This makes the two arrays straightforward to
# MAGIC compare side by side.
# MAGIC
# MAGIC `sort_array()` controls the order of values inside the array — it does not change which
# MAGIC values are collected or how many rows appear in the result.

# COMMAND ----------

driver_service_types = D001_D002.groupBy("driver_id").agg(
    F.sort_array(F.collect_list("service_type")).alias("all_service_types"),
    F.sort_array(F.collect_set("service_type")).alias("unique_service_types"),
)

driver_service_types.orderBy("driver_id").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC For each driver, `all_service_types` lists every assignment's service type in sorted
# MAGIC order, including repeats. `unique_service_types` lists each service type once, also
# MAGIC sorted. The two arrays share the same distinct values; `all_service_types` is longer
# MAGIC wherever the driver handled multiple trips of the same type.

# COMMAND ----------

# DBTITLE 1,Section 4 - countDistinct
# MAGIC %md
# MAGIC ## 4. Count distinct combinations with `countDistinct()`
# MAGIC
# MAGIC **Question:** How many distinct pickup-to-drop-off routes appear across all
# MAGIC driver-trip assignments?
# MAGIC
# MAGIC Earlier notebooks used `countDistinct()` on a single column. Passing two columns counts
# MAGIC distinct **combinations**: each unique pair of `pickup_location_id` and
# MAGIC `dropoff_location_id` is one route. Direction matters — a trip from location A to B is
# MAGIC a different route from B to A.
# MAGIC
# MAGIC This aggregation runs across the entire `trip_driver_assignment` table without a
# MAGIC `groupBy()`, returning a single summary row.

# COMMAND ----------

trip_driver_assignment.agg(
    F.count("*").alias("total_assignments"),
    F.countDistinct(
        "pickup_location_id",
        "dropoff_location_id"
    ).alias("distinct_routes"),
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC The table contains 100 driver-trip assignments but only 91 distinct pickup-to-drop-off
# MAGIC routes. Assignments that share the same pickup and drop-off locations count as one route,
# MAGIC regardless of which driver handled them.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - `collect_list()` collects a group's values into an array, keeping duplicates.
# MAGIC - `collect_set()` collects only distinct values, one per unique value in the group.
# MAGIC - `sort_array()` sorts the elements inside a collected array for consistent,
# MAGIC   comparable output.
# MAGIC - `countDistinct()` counts distinct combinations when passed multiple columns.
# MAGIC
# MAGIC **Next:** **`05 - Pivot`** — reshape grouped results with `pivot`.
