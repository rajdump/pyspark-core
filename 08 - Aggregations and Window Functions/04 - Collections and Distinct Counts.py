# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 - Collections and Distinct Counts
# MAGIC
# MAGIC `count`, `sum`, and `avg` reduce each group to a single number. This notebook
# MAGIC builds a driver profile instead: which service types each driver handled, and how
# MAGIC many different routes they covered.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Collect grouped values into an array, keeping duplicates, with `collect_list()`.
# MAGIC - Collect distinct grouped values into an array with `collect_set()`.
# MAGIC - Count distinct combinations of values across columns with `countDistinct()`.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC This notebook uses the `trip_driver_assignment` table created in Module 7
# MAGIC (Notebook `07`). It contains **one row per driver-trip assignment**: 100 trips
# MAGIC handled by 12 drivers.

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
# MAGIC ## 1. Collect every value with `collect_list()`
# MAGIC
# MAGIC **Question:** Which service types did each driver handle?
# MAGIC
# MAGIC `collect_list()` gathers a group's values into an array, with one element per row.
# MAGIC Repeated values stay in the array.

# COMMAND ----------

D001_D002.groupBy("driver_id").agg(
    F.collect_list("service_type").alias("all_service_types"),
).orderBy("driver_id").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Each array has one value per assigned trip, so service types appear repeatedly
# MAGIC when a driver handled more than one trip of the same type.

# COMMAND ----------

# DBTITLE 1,Section 2 - collect_set
# MAGIC %md
# MAGIC ## 2. Collect distinct values with `collect_set()`
# MAGIC
# MAGIC **Question:** Which different service types did each driver handle?
# MAGIC
# MAGIC `collect_set()` also returns an array, but keeps each distinct value only once,
# MAGIC regardless of how many times it appears in the group.

# COMMAND ----------

D001_D002.groupBy("driver_id").agg(
    F.collect_set("service_type").alias("unique_service_types"),
).orderBy("driver_id").show(3, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Neither `collect_list()` nor `collect_set()` guarantees the order of values in the
# MAGIC array. The order you see may differ from run to run, which makes arrays hard to
# MAGIC compare.

# COMMAND ----------

# DBTITLE 1,Section 3 - sort_array
# MAGIC %md
# MAGIC ## 3. Make arrays comparable with `sort_array()`
# MAGIC
# MAGIC `sort_array()` sorts an array's values, producing consistent output between runs
# MAGIC and making the two arrays easy to compare side by side. The sorted order does not
# MAGIC reflect the order in which trips were taken.

# COMMAND ----------

driver_service_types = D001_D002.groupBy("driver_id").agg(
    F.sort_array(F.collect_list("service_type")).alias("all_service_types"),
    F.sort_array(F.collect_set("service_type")).alias("unique_service_types"),
)

driver_service_types.orderBy("driver_id").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Compare the two arrays for each driver. `all_service_types` retains repeated
# MAGIC values, while `unique_service_types` contains each service type once. Both arrays
# MAGIC are sorted for easier comparison.

# COMMAND ----------

# DBTITLE 1,Section 4 - countDistinct
# MAGIC %md
# MAGIC ## 4. Count distinct combinations with `countDistinct()`
# MAGIC
# MAGIC **Question:** How many different routes did each driver cover?
# MAGIC
# MAGIC Notebooks `01` and `02` used `countDistinct()` on a single column. Passing two
# MAGIC columns counts distinct **combinations**: each distinct pair of
# MAGIC `pickup_location_id` and `dropoff_location_id` is one route.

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
# MAGIC `trip_count` counts the driver's assigned trips, while `distinct_routes` counts
# MAGIC unique pickup-and-drop-off combinations. A driver can have more trips than distinct
# MAGIC routes when the same route appears multiple times.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - `collect_list()` collects a group's values into an array, keeping duplicates.
# MAGIC - `collect_set()` collects only distinct values. Both skip NULL input values.
# MAGIC - Neither function guarantees order; wrap them in `sort_array()` for consistent,
# MAGIC   comparable output.
# MAGIC - `countDistinct()` on several columns counts distinct combinations of their values.
# MAGIC
# MAGIC **Next:** **`05 - Pivot`** — reshape grouped results with `pivot`.