# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 - Collections, Percentiles, and Distinct Counts
# MAGIC
# MAGIC `count`, `sum`, and `avg` reduce each group to a single number. This notebook adds
# MAGIC aggregates that collect a group's values into an array, estimate percentiles, and
# MAGIC count distinct combinations of values.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Collect grouped values into an array, keeping duplicates, with `collect_list()`.
# MAGIC - Collect distinct grouped values into an array with `collect_set()`.
# MAGIC - Calculate approximate percentiles such as p50 and p90 with `percentile_approx()`,
# MAGIC   and compare them with `avg()`.
# MAGIC - Count distinct combinations of values across columns with `countDistinct()`.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC This notebook uses two tables created in Module 7 (Notebook `07`):
# MAGIC
# MAGIC | DataFrame | Grain | Used for |
# MAGIC |---|---|---|
# MAGIC | `trip_driver_assignment` | One row per driver-trip assignment | Section 1 (driver collections) |
# MAGIC | `trip_enriched` | One row per trip | Section 1 (STANDARD payment methods), Sections 2–3 |

# COMMAND ----------

from pyspark.sql import functions as F

trip_enriched_table = "rideshare_dev.processed.trip_enriched"
trip_driver_assignment_table = "rideshare_dev.processed.trip_driver_assignment"

trip_enriched = spark.table(trip_enriched_table)  # noqa: F821
trip_driver_assignment = spark.table(trip_driver_assignment_table)  # noqa: F821

# COMMAND ----------

# DBTITLE 1,Which services did each driver handle?
# MAGIC %md
# MAGIC ## 1. Collect grouped values
# MAGIC
# MAGIC ### Which service types did each driver handle — all, or only unique?
# MAGIC
# MAGIC `collect_list()` keeps every value, including repeats. `collect_set()` keeps each
# MAGIC distinct value once.
# MAGIC
# MAGIC Neither function guarantees the order of values in the array, so `sort_array()`
# MAGIC sorts them for readable display. The sorted order does not reflect trip order.

# COMMAND ----------

driver_service_collections = trip_driver_assignment.groupBy("driver_id").agg(
    F.sort_array(F.collect_list(F.col("service_type"))).alias("all_service_types"),
    F.sort_array(F.collect_set(F.col("service_type"))).alias("unique_service_types"),
)

driver_service_collections.orderBy("driver_id").show(12, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Each driver's list contains one value per assigned trip, while the set contains each
# MAGIC service type once. For example, `D001` has nine values in `all_service_types` but
# MAGIC only three in `unique_service_types`: `PREMIUM`, `STANDARD`, and `XL`.

# COMMAND ----------

# DBTITLE 1,Which payment methods appear on STANDARD trips?
# MAGIC %md
# MAGIC ### Which payment methods appear on STANDARD trips?
# MAGIC
# MAGIC Like other aggregate functions, `collect_list()` and `collect_set()` skip NULL
# MAGIC values. Compare the number of `STANDARD` trips with the size of the collected list.

# COMMAND ----------

standard_payment_collections = trip_enriched.filter(F.col("service_type") == "STANDARD").agg(
    F.count("*").alias("standard_trip_count"),
    F.count(F.col("payment_method")).alias("known_payment_method_count"),
    F.size(F.collect_list(F.col("payment_method"))).alias("collected_list_size"),
    F.sort_array(F.collect_set(F.col("payment_method"))).alias("unique_payment_methods"),
)

standard_payment_collections.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC There are 55 `STANDARD` trips, but the collected list contains 54 values. The
# MAGIC missing value is the trip with a NULL `payment_method` (see Notebook `02`), which
# MAGIC `collect_list()` skips, just as `count("payment_method")` does.

# COMMAND ----------

# DBTITLE 1,Typical distance and upper-range threshold
# MAGIC %md
# MAGIC ## 2. Calculate percentiles
# MAGIC
# MAGIC ### What is a typical trip distance, and where does the upper range begin?
# MAGIC
# MAGIC A percentile is the value below which a given share of values falls. The median
# MAGIC (p50) splits trips into two equal halves; p90 marks where the longest 10% of trips
# MAGIC begin.
# MAGIC
# MAGIC `percentile_approx()` estimates percentile values rather than calculating exact
# MAGIC percentiles. It is designed for efficient calculations on large datasets.

# COMMAND ----------

trip_enriched.agg(
    F.round(F.avg(F.col("trip_distance_miles")), 2).alias("avg_distance_miles"),
    F.percentile_approx(F.col("trip_distance_miles"), 0.50).alias("p50_distance_miles"),
    F.percentile_approx(F.col("trip_distance_miles"), 0.90).alias("p90_distance_miles"),
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC The average trip distance is 7.86 miles, higher than the median (p50) of 7.12 miles.
# MAGIC Comparing these values helps describe the distribution of trip distances.

# COMMAND ----------

# DBTITLE 1,Distance patterns by service type
# MAGIC %md
# MAGIC ### How do trip-distance patterns differ by service type?
# MAGIC
# MAGIC For each service type, calculate the average, median (p50), and upper-range (p90)
# MAGIC trip distance. `known_distance_count` shows how many non-NULL distances each
# MAGIC calculation uses.

# COMMAND ----------

service_distance_percentiles = trip_enriched.groupBy("service_type").agg(
    F.count(F.col("trip_distance_miles")).alias("known_distance_count"),
    F.round(F.avg(F.col("trip_distance_miles")), 2).alias("avg_distance_miles"),
    F.percentile_approx(F.col("trip_distance_miles"), 0.50).alias("p50_distance_miles"),
    F.percentile_approx(F.col("trip_distance_miles"), 0.90).alias("p90_distance_miles"),
)

service_distance_percentiles.orderBy("service_type").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC `PREMIUM` has the highest p90 distance (17.79 miles), and `SHARED` has the lowest
# MAGIC (7.68 miles).
# MAGIC
# MAGIC Check `known_distance_count` before comparing groups: `UNKNOWN` has only two known
# MAGIC distances, so its percentiles describe very little data.

# COMMAND ----------

# DBTITLE 1,How many distinct pickup-to-drop-off routes are there?
# MAGIC %md
# MAGIC ## 3. Count distinct values
# MAGIC
# MAGIC ### How many distinct pickup-to-drop-off routes are there?
# MAGIC
# MAGIC Notebooks `01` and `02` used `countDistinct()` on a single column. Passing two
# MAGIC columns counts distinct **combinations**: here, each distinct pair of
# MAGIC `pickup_location_id` and `dropoff_location_id` is one route.

# COMMAND ----------

trip_enriched.agg(
    F.countDistinct(
        F.col("pickup_location_id"),
        F.col("dropoff_location_id"),
    ).alias("unique_route_count"),
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Across 106 trips, there are 93 distinct pickup-to-drop-off combinations. Some trips
# MAGIC therefore share the same route.

# COMMAND ----------

# DBTITLE 1,Key Takeaways
# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - `collect_list()` collects a group's values into an array, keeping duplicates.
# MAGIC - `collect_set()` collects only distinct values. Neither guarantees order, and both
# MAGIC   skip NULL.
# MAGIC - `percentile_approx()` estimates percentiles such as p50 and p90; comparing them with
# MAGIC   `avg()` helps describe a distribution.
# MAGIC - `countDistinct()` on several columns counts distinct combinations of their values.
# MAGIC
# MAGIC **Next:** **`05 - Pivot`** — reshape grouped results with `pivot`.
