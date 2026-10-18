# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - NULL Handling in Aggregations
# MAGIC
# MAGIC See how NULL values and NULL grouping keys change counts, sums, and averages in `trip_enriched`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Reason about NULL values and count semantics in aggregates
# MAGIC - Reason about NULL grouping keys vs `countDistinct`

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup — load `trip_enriched`
# MAGIC
# MAGIC Same managed table as Notebook `01`: one row per `trip_id` (106 rows).

# COMMAND ----------

from pyspark.sql import functions as F

trip_enriched_table = "rideshare_dev.processed.trip_enriched"

trip_enriched = spark.table(trip_enriched_table)  # noqa: F821

print("trip_enriched rows:", trip_enriched.count())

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

# DBTITLE 1,Section 1 - Counting with NULLs
# MAGIC %md
# MAGIC ## 1. Counting with NULLs — three counts, three answers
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

# DBTITLE 1,Section 2 - NULL grouping keys
# MAGIC %md
# MAGIC ## 2. NULL grouping keys — `groupBy` vs `countDistinct`
# MAGIC
# MAGIC `groupBy` keeps rows with a NULL key as their own group. `countDistinct`
# MAGIC ignores NULL, so it can report one value fewer than the number of groups.
# MAGIC `payment_method` has one NULL row.

# COMMAND ----------

# 1. Display every payment_method group (watch for a NULL row)
trip_enriched.groupBy("payment_method").agg(
    F.count("*").alias("trip_count"),
).orderBy(F.col("trip_count").desc()).show()

# COMMAND ----------

# 2. Count groups — includes the NULL group
print(
    "groupBy(payment_method) groups:",
    trip_enriched.groupBy("payment_method").count().count(),
)

# COMMAND ----------

# 3. Distinct values — countDistinct skips NULL
trip_enriched.select(
    F.countDistinct("payment_method").alias("distinct_payment_method"),
).show()

# COMMAND ----------

# DBTITLE 1,Section 3 - Aggregates and NULL values
# MAGIC %md
# MAGIC ## 3. Aggregates and NULL values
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
# MAGIC - `count("*")` counts rows, `count(column)` counts non-NULL values, and `countDistinct(column)` counts distinct non-NULL values.
# MAGIC - `groupBy` keeps a NULL key as its own group; `countDistinct` ignores NULL.
# MAGIC - `sum`, `avg`, `min`, and `max` skip NULLs and return NULL for an all-NULL group.
# MAGIC - Replace NULL with zero before averaging only when zero matches the business meaning.
# MAGIC
# MAGIC **Next:** **`03 - Multi-column Keys and Filter Placement`** — grouping on
# MAGIC composite keys, and how `WHERE` vs `HAVING` produce different numbers from
# MAGIC the same aggregation.
