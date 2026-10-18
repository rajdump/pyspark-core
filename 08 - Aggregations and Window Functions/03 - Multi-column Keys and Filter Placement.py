# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Multi-column Keys and Filter Placement
# MAGIC
# MAGIC Composite grouping keys, and `WHERE` vs `HAVING`.
# MAGIC
# MAGIC `trip_enriched`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Build aliased aggregates with composite keys
# MAGIC - Choose whether to filter input rows (`WHERE`) or aggregated groups (`HAVING`)
# COMMAND ----------

# MAGIC %md
# MAGIC ## The filter's position changes the question
# MAGIC
# MAGIC "Which boroughs earned more than $90 in tips?" and "What are borough totals
# MAGIC from tips over $5?" are different questions, yet both are written with
# MAGIC `.filter()`.
# MAGIC
# MAGIC A filter before `groupBy` excludes input rows; a filter after
# MAGIC `agg()` excludes aggregated groups.
# MAGIC
# MAGIC ## What this notebook teaches
# MAGIC
# MAGIC | Section | Concept | Why it matters |
# MAGIC |---|---|---|
# MAGIC | 1 | Composite key | Only pairs that exist in the data become rows |
# MAGIC | 2a–2d | Filter placement | Compare filtering input rows with filtering groups |
# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup — load `trip_enriched`
# MAGIC
# MAGIC Same managed table as Notebook 01: one row per `trip_id` (106 rows).
# MAGIC Shared setup details stay in Notebook 01 (column roles), Notebook 02
# MAGIC (inherited NULL map), and `docs/data/dataset-overview.md`.
# MAGIC
# MAGIC This notebook uses:
# MAGIC - Group keys: `service_type`, `payment_method`, `pickup_borough`
# MAGIC - Measures: `base_fare_amount`, `tip_amount`, `trip_distance_miles`

# COMMAND ----------

from pyspark.sql import functions as F

trip_enriched_table = "rideshare_dev.processed.trip_enriched"

trip_enriched = spark.table(trip_enriched_table)  # noqa: F821

print("trip_enriched rows:", trip_enriched.count())

# COMMAND ----------

# DBTITLE 1,Section 1 - Composite key
# MAGIC %md
# MAGIC ## 1. Composite key
# MAGIC
# MAGIC - `service_type`: 5 groups (no NULLs in this column)
# MAGIC - `payment_method`: 6 groups (one is the NULL group from Notebook 02)
# MAGIC - Upper bound: `5 × 6 = 30` possible pairs
# MAGIC
# MAGIC How many pairs actually exist in the data?
# MAGIC
# MAGIC ### For each service type and payment method: trip count and total base fare?

# COMMAND ----------

# 1. One row per observed (service_type, payment_method) pair
method_by_service = trip_enriched.groupBy("service_type", "payment_method").agg(
    F.count("*").alias("trip_count"),
    F.round(F.sum("base_fare_amount"), 2).alias("total_base_fare"),
)

method_by_service.orderBy("service_type", "payment_method").show(30)

# COMMAND ----------

# 2. Count pairs — at most 5 * 6 = 30; only combinations in the data appear
print("output rows:", method_by_service.count(), "(at most 5 * 6 = 30)")
# Expected: 18

# COMMAND ----------

# DBTITLE 1,Section 2 - Filter placement
# MAGIC %md
# MAGIC ## 2. Filter placement
# MAGIC
# MAGIC | Query | Groups | Manhattan total |
# MAGIC |---|---|---|
# MAGIC | No filter | 5 | 134.45 |
# MAGIC | `WHERE tip_amount > 5` (before `groupBy`) | 4 | **91.00** |
# MAGIC | `HAVING total_tip > 90` (after `agg`) | 2 | **134.45** |
# MAGIC
# MAGIC There is no `.having()` method in the DataFrame API; you filter on the
# MAGIC alias created in `.agg()`.
# MAGIC
# MAGIC **Performance habit:** filter as early as the question allows to reduce
# MAGIC shuffle input.

# COMMAND ----------

# DBTITLE 1,2a - Inspect combinations
# MAGIC %md
# MAGIC ### 2a. Which pickup borough and tip amount combinations appear in the data?

# COMMAND ----------

# Inspection only — do not use this deduplicated view to calculate totals
pickup_borough_tip_combinations = (
    trip_enriched.select("pickup_borough", "tip_amount")
    .distinct()
    .orderBy("pickup_borough", "tip_amount")
)

pickup_borough_tip_combinations.show(106, truncate=False)
pickup_borough_tip_combinations.count()

# COMMAND ----------

# DBTITLE 1,2b - Filter input rows
# MAGIC %md
# MAGIC ### 2b. Which trip rows remain when `tip_amount > 5`?

# COMMAND ----------

# Keep original rows so repeated borough-tip pairs still contribute to totals
tips_over_5 = trip_enriched.filter(F.col("tip_amount") > 5).select(
    "pickup_borough",
    "tip_amount",
)

tips_over_5.orderBy("pickup_borough", "tip_amount").show(106, truncate=False)
tips_over_5.count()

# COMMAND ----------

# DBTITLE 1,2c - Aggregate filtered rows
# MAGIC %md
# MAGIC ### 2c. What are the borough totals after filtering the input trips?

# COMMAND ----------

# Only tip rows over $5 reach the shuffle and aggregate
borough_tips_over_5 = tips_over_5.groupBy("pickup_borough").agg(
    F.round(F.sum("tip_amount"), 2).alias("total_tip"),
)

borough_tips_over_5.orderBy(F.col("total_tip").desc()).show()

# COMMAND ----------

# DBTITLE 1,2d - Aggregate all rows
# MAGIC %md
# MAGIC ### 2d. Which unfiltered borough totals exceed $90?

# COMMAND ----------

# Calculate each borough total before deciding which groups to keep
borough_tips = trip_enriched.groupBy("pickup_borough").agg(
    F.round(F.sum("tip_amount"), 2).alias("total_tip"),
)

borough_tips.orderBy(F.col("total_tip").desc()).show()

# COMMAND ----------

# DBTITLE 1,2d - Filter aggregate result

# Keep groups by filtering the alias created in agg()
borough_tips.filter(F.col("total_tip") > 90).orderBy(F.col("total_tip").desc()).show()

# COMMAND ----------

# DBTITLE 1,Summary
# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC | # | Concept | Rule |
# MAGIC |---|---|---|
# MAGIC | 1 | Composite key | Only key pairs present in the data become rows |
# MAGIC | 2 | Filter placement | Before grouping removes input rows; after aggregation removes groups |
# MAGIC
# MAGIC Next notebook: **`04 - Collections, Percentiles, and Distinct Counts`**.
