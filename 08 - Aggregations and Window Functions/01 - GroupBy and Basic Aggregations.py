# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - GroupBy and Basic Aggregations
# MAGIC
# MAGIC Summarize `trip_enriched` using `groupBy().agg()` and explore how NULL values affect counts and averages.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Name and verify the output grain of grouped calculations
# MAGIC - Build aliased aggregates and reason about NULL values and count semantics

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

trip_enriched_table = "rideshare_dev.processed.trip_enriched"

trip_enriched = spark.table(trip_enriched_table)  # noqa: F821

print("trip_enriched rows:", trip_enriched.count())
trip_enriched.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Inherited NULLs
# MAGIC
# MAGIC The source table contains NULL values in these columns:
# MAGIC
# MAGIC | Column(s) | NULL rows |
# MAGIC |---|---|
# MAGIC | `trip_date`, `hour_of_day` | 6 |
# MAGIC | `payment_method`, `driver_payout_amount` | 1 |
# MAGIC | `base_fare_amount` | 2 |
# MAGIC | `tip_amount` | 2 |
# MAGIC | `trip_distance_miles` | 3 |

# COMMAND ----------

trip_enriched.select(
    F.count("*").alias("rows"),
    F.count("trip_date").alias("trip_date"),
    F.count("payment_method").alias("payment_method"),
    F.count("base_fare_amount").alias("base_fare"),
    F.count("tip_amount").alias("tip"),
    F.count("trip_distance_miles").alias("distance"),
    F.count("ride_duration_mins").alias("duration"),
).show()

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
# MAGIC it using `groupBy().count()`.
# MAGIC
# MAGIC `distinct()` includes NULL as a distinct value, just as `groupBy` creates
# MAGIC a group for NULL keys. `countDistinct()` ignores NULLs and can therefore
# MAGIC predict one row fewer. `service_type` has no NULLs; Notebook `02` covers
# MAGIC NULL grouping keys in detail.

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
# MAGIC Grouped output contains grouping keys and aggregate results, not individual
# MAGIC non-grouped columns such as `trip_id`. Notebook `05` uses window functions
# MAGIC to keep per-row details alongside group-level totals.

# COMMAND ----------

# DBTITLE 1,Section 3 - Counting correctly
# MAGIC %md
# MAGIC ## 3. Counting correctly — three counts, three answers
# MAGIC
# MAGIC | Expression | Question it answers | On `trip_date` |
# MAGIC |---|---|---|
# MAGIC | `F.count("*")` | How many **rows**? | **106** |
# MAGIC | `F.count("trip_date")` | How many rows **have a value**? | **100** |
# MAGIC | `F.countDistinct("trip_date")` | How many **different values**? | **14** |

# COMMAND ----------

trip_enriched.select(
    F.count("*").alias("all_trips"),
    F.count("trip_date").alias("trips_with_a_date"),
    F.countDistinct("trip_date").alias("distinct_dates"),
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Apply the same counts per service type.

# COMMAND ----------

trip_enriched.groupBy("service_type").agg(
    F.count("*").alias("trip_count"),
    F.count("trip_date").alias("dated_trip_count"),
    F.countDistinct("trip_date").alias("distinct_dates"),
).orderBy(F.col("trip_count").desc()).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Compare `trip_count` with `dated_trip_count`: the gap shows how many
# MAGIC trips in each service type have a NULL `trip_date`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Aggregates and NULL handling
# MAGIC
# MAGIC Row arithmetic propagates NULL (`a + NULL` produces NULL), but aggregate
# MAGIC functions such as `sum`, `avg`, `min`, and `max` skip NULL values.

# COMMAND ----------

trip_enriched.select(
    F.count("*").alias("all_trips"),
    F.count("tip_amount").alias("trips_with_tip"),
    F.sum("tip_amount").alias("total_tip"),
    F.avg("tip_amount").alias("avg_skips_nulls"),
    # Round to 6 decimal places to match the avg output scale.
    F.round(F.sum("tip_amount") / F.count("*"), 6).alias("avg_per_trip"),
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC `F.avg("tip_amount")` divides by **104** non-NULL tips, not all **106** trips.
# MAGIC Choose the interpretation that matches the metric:
# MAGIC
# MAGIC | Meaning of a NULL tip | Calculation |
# MAGIC |---|---|
# MAGIC | Missing or unknown — exclude it | `F.avg("tip_amount")` uses the non-NULL count |
# MAGIC | Known to represent zero — include it | Replace NULL with zero using `F.coalesce` before averaging |
# MAGIC
# MAGIC Use `F.coalesce` before aggregation only when treating missing values as zero is justified by the business definition.

# COMMAND ----------

tip_or_zero = F.coalesce(F.col("tip_amount"), F.lit(0).cast("decimal(10,2)"))

trip_enriched.select(
    F.sum(tip_or_zero).alias("total_tip_unchanged"),
    F.count(tip_or_zero).alias("trips_counted"),
    F.avg(tip_or_zero).alias("avg_with_zeros"),
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Edge case — all values in a group are NULL

# COMMAND ----------

edge_case_df = spark.createDataFrame(  # noqa: F821
    [("card", 25.0), ("card", 30.0), ("cash", None), ("cash", None)],
    "payment_method string, base_fare_amount double",
)

edge_case_df.groupBy("payment_method").agg(
    F.count("*").alias("trips"),
    F.count("base_fare_amount").alias("known_fares"),
    F.sum("base_fare_amount").alias("total_fare"),
    F.avg("base_fare_amount").alias("avg_fare"),
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC When every value in a group is NULL, aggregate functions such as `sum`, `avg`, `min`, and `max` return NULL, not zero.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - `groupBy` changes the output grain to one row per group; predict and verify the number of groups.
# MAGIC - Use `.agg(...)` for multiple calculations and `.alias(...)` for clear result names.
# MAGIC - `count("*")` counts rows, `count(column)` counts non-NULL values, and `countDistinct(column)` counts distinct non-NULL values.
# MAGIC - `sum`, `avg`, `min`, and `max` skip NULLs and return NULL for an all-NULL group.
# MAGIC - Replace NULL with zero before averaging only when zero matches the business meaning.
# MAGIC
# MAGIC **Next:** **`02 - Multi-column Keys, NULL Groups, and Filter Placement`** —
# MAGIC grouping on composite keys, why NULL becomes its own group, and how
# MAGIC `WHERE` vs `HAVING` produce different numbers from the same aggregation.
