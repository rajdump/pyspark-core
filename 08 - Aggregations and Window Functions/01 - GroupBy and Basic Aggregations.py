# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - GroupBy and Basic Aggregations
# MAGIC
# MAGIC In SQL, you summarize rows with `GROUP BY` and aggregate functions such as
# MAGIC `COUNT` and `SUM`. PySpark does the same job with `groupBy()` and `agg()`.
# MAGIC
# MAGIC In this notebook, you summarize rideshare trips by service type.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Predict and verify how many rows a `groupBy` returns
# MAGIC - Calculate several aggregates in one `agg()` call and give each a clear name
# MAGIC - Tell the difference between counting rows and counting distinct values

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup — load `trip_enriched`
# MAGIC
# MAGIC This notebook uses `trip_enriched`, the table you built in Module 7
# MAGIC (Notebook `07`). It has **one row per trip**: 106 trips, 16 columns.
# MAGIC
# MAGIC You group by the **group keys** and calculate on the **measures**:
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
# MAGIC ## 1. Output grain — what does one result row represent?
# MAGIC
# MAGIC Before you summarize data, decide what each row of the result should
# MAGIC represent. This is the **output grain**.
# MAGIC
# MAGIC | | One row represents | Rows |
# MAGIC |---|---|---|
# MAGIC | `trip_enriched` | One trip | 106 |
# MAGIC | After `groupBy("service_type")` | One service type | **?** |
# MAGIC
# MAGIC A `groupBy` returns **one row for each distinct value** of the group key.
# MAGIC Count the distinct service types first to predict the number of output rows:

# COMMAND ----------

trip_enriched.select("service_type").distinct().count()

# COMMAND ----------

# MAGIC %md
# MAGIC Now group the trips by service type and count how many trips belong to each
# MAGIC group. The result should contain the same number of groups you predicted.
# MAGIC
# MAGIC This is equivalent to the SQL query:
# MAGIC
# MAGIC ```sql
# MAGIC SELECT service_type, COUNT(*) AS count
# MAGIC FROM trip_enriched
# MAGIC GROUP BY service_type
# MAGIC ```

# COMMAND ----------

trip_enriched.groupBy("service_type").count().orderBy(F.col("count").desc()).show()

# COMMAND ----------

# MAGIC %md
# MAGIC The result has five rows, one per service type, matching the five distinct
# MAGIC values identified earlier.
# MAGIC
# MAGIC `UNKNOWN` is a real text value, not NULL. Module 6 replaces empty strings,
# MAGIC `"n/a"`, and NULL in `service_type` with `"unknown"`, then uppercases the
# MAGIC column. Trips 102 and 104 become `UNKNOWN`. Notebook `02` covers grouping
# MAGIC keys that contain NULLs.

# COMMAND ----------

# DBTITLE 1,Section 2 - groupBy and agg
# MAGIC %md
# MAGIC ## 2. Several aggregates in one `agg()` call
# MAGIC
# MAGIC `.count()` calculates the number of rows in each group. To calculate several
# MAGIC summary values for each service type, use `.agg()`.
# MAGIC
# MAGIC This is similar to listing several aggregate functions in a SQL `SELECT`:
# MAGIC
# MAGIC ```sql
# MAGIC SELECT service_type, COUNT(*), SUM(tip_amount), AVG(trip_distance_miles)
# MAGIC FROM trip_enriched
# MAGIC GROUP BY service_type
# MAGIC ```
# MAGIC
# MAGIC First, run the aggregation without naming the result columns. Notice the
# MAGIC column headers:

# COMMAND ----------

trip_enriched.groupBy("service_type").agg(
    F.count("*"),
    F.sum("tip_amount"),
    F.avg("trip_distance_miles"),
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Spark generates names such as `count(1)` and `sum(tip_amount)`, which are
# MAGIC awkward to reference in later code. Use `.alias()` to assign clear column
# MAGIC names, like SQL's `AS`.
# MAGIC
# MAGIC The next example calculates five values for each service type:
# MAGIC
# MAGIC | Function | Calculation |
# MAGIC |---|---|
# MAGIC | `F.count("*")` | Number of trips |
# MAGIC | `F.sum("tip_amount")` | Total tip amount |
# MAGIC | `F.avg("trip_distance_miles")` | Average trip distance |
# MAGIC | `F.min("ride_duration_mins")` | Shortest ride duration |
# MAGIC | `F.max("ride_duration_mins")` | Longest ride duration |
# MAGIC
# MAGIC `F.round()` rounds the average distance to two decimal places.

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
# MAGIC Notice that the result contains the grouping key (`service_type`) and the
# MAGIC calculated aggregates, not individual trip columns such as `trip_id`.
# MAGIC Each group may contain many trips, so there is no single `trip_id` to show.
# MAGIC Notebook `06` introduces window functions to keep trip-level detail
# MAGIC alongside group totals.
# MAGIC
# MAGIC Aggregate functions such as `sum`, `avg`, `min`, and `max` ignore NULL
# MAGIC values; `count("*")` counts all rows. Notebook `02` explains how NULLs
# MAGIC affect aggregation results.

# COMMAND ----------

# DBTITLE 1,Section 3 - Distinct counts
# MAGIC %md
# MAGIC ## 3. Counting rows vs. counting distinct values
# MAGIC
# MAGIC These functions answer different questions for each service type:
# MAGIC
# MAGIC | PySpark | SQL | Question |
# MAGIC |---|---|---|
# MAGIC | `F.count("*")` | `COUNT(*)` | How many trips are in this group? |
# MAGIC | `F.countDistinct("pickup_zone")` | `COUNT(DISTINCT pickup_zone)` | How many different pickup zones do these trips start from? |

# COMMAND ----------

trip_enriched.groupBy("service_type").agg(
    F.count("*").alias("trip_count"),
    F.countDistinct("pickup_zone").alias("distinct_pickup_zones"),
).orderBy(F.col("trip_count").desc()).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Read each result row as: this service type has `trip_count` trips from
# MAGIC `distinct_pickup_zones` different pickup zones. Multiple trips can start
# MAGIC from the same zone, so the distinct-zone count cannot exceed the trip count.
# MAGIC
# MAGIC ## Key takeaways
# MAGIC
# MAGIC - Decide what one result row represents before writing a `groupBy`.
# MAGIC   Predict the number of groups with `.distinct().count()`, then verify it.
# MAGIC - Calculate multiple aggregates with `.agg()` and name them with `.alias()`.
# MAGIC - Grouped results contain grouping keys and aggregate results, not individual
# MAGIC   non-grouped columns such as `trip_id`.
# MAGIC - `count("*")` counts rows; `countDistinct(column)` counts different values.
# MAGIC
# MAGIC **Next:** **`02 - NULL Handling in Aggregations`** — how NULL values and
# MAGIC NULL grouping keys affect counts, sums, and averages.
