# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - GroupBy and Basic Aggregations
# MAGIC
# MAGIC Summarize `trip_enriched` with `groupBy()` and the common aggregate functions.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Name and verify the output grain of grouped calculations
# MAGIC - Build aliased aggregates with `count`, `sum`, `avg`, `min`, `max`, and `countDistinct`

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup — load `trip_enriched`
# MAGIC
# MAGIC Module 7 Notebook **`07`** wrote this managed table: one row per `trip_id`,
# MAGIC **106** rows, 16 columns.
# MAGIC
# MAGIC | Role | Columns |
# MAGIC |---|---|
# MAGIC | Key | `trip_id` |
# MAGIC | Join keys (retained) | `pickup_location_id`, `dropoff_location_id` |
# MAGIC | Group keys | `service_type`, `payment_method`, `trip_date`, `hour_of_day` |
# MAGIC | Group keys (zone) | `pickup_borough`, `pickup_zone`, `dropoff_borough`, `dropoff_zone` |
# MAGIC | Measures | `trip_distance_miles`, `ride_duration_mins` |
# MAGIC | Measures (money) | `base_fare_amount`, `tip_amount`, `driver_payout_amount` |

# COMMAND ----------

from pyspark.sql import functions as F

trip_enriched = spark.table("rideshare_dev.processed.trip_enriched")  # noqa: F821

print("trip_enriched rows:", trip_enriched.count())
trip_enriched.printSchema()

# COMMAND ----------

# DBTITLE 1,Section 1 - Output grain
# MAGIC %md
# MAGIC ## 1. Output grain — one row per group
# MAGIC
# MAGIC **Output grain** describes what one row of the result represents.
# MAGIC `trip_enriched` has one row per trip; `groupBy("service_type")` produces
# MAGIC one row per distinct service type.
# MAGIC
# MAGIC Predict the number of groups with `.distinct().count()`, then confirm
# MAGIC it using `groupBy().count()`. Notebook `02` covers group keys that contain NULLs.

# COMMAND ----------

trip_enriched.select("service_type").distinct().count()

# COMMAND ----------

trip_enriched.groupBy("service_type").count().orderBy(F.col("count").desc()).show()

# COMMAND ----------

# MAGIC %md
# MAGIC `UNKNOWN` is a real string value, not NULL.

# COMMAND ----------

# DBTITLE 1,Section 2 - groupBy and agg
# MAGIC %md
# MAGIC ## 2. `groupBy().agg()` and aliases
# MAGIC
# MAGIC - Add multiple aggregate expressions in one `.agg(...)` call so Spark can calculate them together.
# MAGIC - Give each aggregate a descriptive name with `.alias(...)`.
# MAGIC
# MAGIC Compare the default column names with the aliased results below.

# COMMAND ----------

trip_enriched.groupBy("service_type").agg(
    F.count("*"),
    F.sum("tip_amount"),
    F.avg("trip_distance_miles"),
).show(truncate=False)

# COMMAND ----------

service_summary = trip_enriched.groupBy("service_type").agg(
    F.count("*").alias("trip_count"),
    F.sum("tip_amount").alias("total_tip"),
    F.round(F.avg("trip_distance_miles"), 2).alias("avg_distance_miles"),
    F.min("ride_duration_mins").alias("shortest_ride_mins"),
    F.max("ride_duration_mins").alias("longest_ride_mins"),
)

service_summary.orderBy(F.col("trip_count").desc()).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Some of these columns contain NULLs, and aggregates skip them. Notebook `02`
# MAGIC shows how that changes counts and averages.
# MAGIC
# MAGIC Grouped output contains grouping keys and aggregate results, not individual
# MAGIC non-grouped columns such as `trip_id`. Notebook `06` uses window functions
# MAGIC to keep per-row details alongside group-level totals.

# COMMAND ----------

# DBTITLE 1,Section 3 - Distinct counts
# MAGIC %md
# MAGIC ## 3. Distinct counts
# MAGIC
# MAGIC `F.count("*")` counts rows in each group; `F.countDistinct(column)` counts
# MAGIC the different values of a column in each group.

# COMMAND ----------

trip_enriched.groupBy("service_type").agg(
    F.count("*").alias("trip_count"),
    F.countDistinct("pickup_zone").alias("distinct_pickup_zones"),
).orderBy(F.col("trip_count").desc()).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - `groupBy` changes the output grain to one row per group; predict and verify the number of groups.
# MAGIC - Use `.agg(...)` for multiple calculations and `.alias(...)` for clear result names.
# MAGIC - `count("*")` counts rows; `countDistinct(column)` counts different values.
# MAGIC - Grouped output contains only grouping keys and aggregates.
# MAGIC
# MAGIC **Next:** **`02 - NULL Handling in Aggregations`** — how NULL values and
# MAGIC NULL grouping keys change counts, sums, and averages.