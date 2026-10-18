# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - GroupBy and Basic Aggregations
# MAGIC
# MAGIC In SQL, you summarize rows with `GROUP BY` and aggregate functions such as `COUNT` and `SUM`. PySpark does the same job with `groupBy()` and `agg()`.
# MAGIC
# MAGIC In this notebook, you summarize rideshare trips by service type.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Understand how `groupBy()` changes the data from individual rows into grouped summaries.
# MAGIC - Calculate multiple aggregates using `agg()` and assign meaningful column names.
# MAGIC - Understand the difference between counting rows and counting distinct values.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC This notebook uses the `trip_enriched` table created in Module 7 (Notebook `07`). It contains **one row per trip**: a total of 106 trips across 16 columns.

# COMMAND ----------

from pyspark.sql import functions as F

trip_enriched = spark.table("rideshare_dev.processed.trip_enriched") 

print("trip_enriched rows:", trip_enriched.count())
trip_enriched.printSchema()

# COMMAND ----------

trip_enriched.show(106)

# COMMAND ----------

# DBTITLE 1,Section 1 - Output grain
# MAGIC %md
# MAGIC ## 1. Output grain — what does one result row represent?
# MAGIC
# MAGIC Before grouping, `trip_enriched` contains one row per trip.
# MAGIC
# MAGIC After applying `groupBy("service_type")` with an aggregation, the result contains one row per service type, summarizing all trips belonging to that service type.
# MAGIC
# MAGIC What one row of the result represents is called the **output grain**. 
# MAGIC
# MAGIC Here, the output grain is one row per service type.
# MAGIC
# MAGIC | | One row represents | Rows |
# MAGIC |---|---|---|
# MAGIC | `trip_enriched` | One trip | 106 |
# MAGIC | After `groupBy("service_type")` | One service type | **?** |

# COMMAND ----------

trip_enriched.select("service_type").distinct().count()

# COMMAND ----------

# MAGIC %md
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

# DBTITLE 1,Section 2 - groupBy and agg
# MAGIC %md
# MAGIC ## 2. Several aggregates in one `agg()` call
# MAGIC
# MAGIC The `agg()` method lets you calculate multiple aggregate values for each group, such as the number of trips, total tip amount, and average trip distance.
# MAGIC
# MAGIC This is equivalent to the following SQL query:
# MAGIC
# MAGIC ```sql
# MAGIC SELECT
# MAGIC     service_type,
# MAGIC     COUNT(*),
# MAGIC     SUM(tip_amount),
# MAGIC     AVG(trip_distance_miles)
# MAGIC FROM trip_enriched
# MAGIC GROUP BY service_type;
# MAGIC ```
# MAGIC
# MAGIC First, run the aggregation without naming the calculated columns. Observe the column names Spark generates.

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
# MAGIC Notice that the result contains the grouping key (`service_type`) and the
# MAGIC calculated aggregates, not individual trip columns such as `trip_id`.
# MAGIC Each group may contain many trips, so there is no single `trip_id` to show.
# MAGIC Notebook `06` introduces window functions to keep trip-level detail
# MAGIC alongside group totals.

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
# MAGIC | `F.countDistinct("pickup_zone")` | `COUNT(DISTINCT pickup_zone)` | How many unique pickup zones do these trips start from? |

# COMMAND ----------

trip_enriched.groupBy("service_type").agg(
    F.count("*").alias("trip_count"),
    F.countDistinct("pickup_zone").alias("distinct_pickup_zones"),
).orderBy(F.col("trip_count").desc()).show()

# COMMAND ----------

# MAGIC %md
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