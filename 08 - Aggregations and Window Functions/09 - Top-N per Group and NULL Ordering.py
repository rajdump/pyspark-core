# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 09 - Top-N per Group and NULL Ordering
# MAGIC
# MAGIC In the previous lessons, you used window functions to rank rows, calculate running totals, and compare adjacent rows with `lag()` and `lead()`.
# MAGIC
# MAGIC In this lesson, you will select the Top-N rows per group, handle ties at the cutoff, and control where `NULL` values appear when sorting a window.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Select the Top-N rows per group by ranking with a window and filtering on the rank column.
# MAGIC - Choose between `row_number()` and `rank()` when rows tie at the Top-N cutoff, and add a tie-breaker column for a deterministic order.
# MAGIC - Control `NULL` placement in window `orderBy()` using `asc_nulls_last()`, `desc_nulls_first()`, and `desc_nulls_last()`.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC This notebook uses `rideshare_dev.processed.trip_enriched` created in Module 7 (Notebook `07`), which contains 106 rows (one row per trip).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

trip_enriched = spark.table("rideshare_dev.processed.trip_enriched")  # noqa: F821

print("trip_enriched rows:", trip_enriched.count())

# COMMAND ----------

# DBTITLE 1,Section 1 - Top-N per group
# MAGIC %md
# MAGIC ## 1. Keep the Top-N rows per group
# MAGIC
# MAGIC **Question:** What are the 3 longest trips by distance in each pickup borough?
# MAGIC
# MAGIC First rank trips within each `pickup_borough`, then filter to keep rows where the rank is `3` or less.

# COMMAND ----------

borough_distance_window = Window.partitionBy("pickup_borough").orderBy(
    F.col("trip_distance_miles").desc()
)

ranked_by_distance = trip_enriched.withColumn(
    "distance_row_number",
    F.row_number().over(borough_distance_window),
)

top3_per_borough = ranked_by_distance.filter(F.col("distance_row_number") <= 3)

top3_per_borough.select(
    "pickup_borough",
    "trip_id",
    "trip_distance_miles",
    "distance_row_number",
).orderBy("pickup_borough", "distance_row_number").show(20, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC - `withColumn()` adds `distance_row_number` to all 106 rows without changing the row count.
# MAGIC - `filter(F.col("distance_row_number") <= 3)` keeps up to 3 trips per borough (Staten Island has only 1 trip, so the result has 13 rows across the 5 boroughs).

# COMMAND ----------

# DBTITLE 1,Section 2 - Ties at the Top-N cutoff
# MAGIC %md
# MAGIC ## 2. Handle ties at the Top-N cutoff
# MAGIC
# MAGIC **Question:** What are the 4 longest trips by duration (`ride_duration_mins`) in Manhattan, and how should a tie for 4th place be handled?
# MAGIC
# MAGIC In Manhattan, trips `9` and `40` both lasted `56` minutes and tie for 4th place:
# MAGIC
# MAGIC - `row_number() <= 4` keeps **at most 4 rows** (only one of the tied trips).
# MAGIC - `rank() <= 4` keeps **all rows tied for 4th place** (5 rows).

# COMMAND ----------

duration_window = Window.partitionBy("pickup_borough").orderBy(
    F.col("ride_duration_mins").desc()
)

manhattan_ranked = (
    trip_enriched
    .filter(F.col("pickup_borough") == "Manhattan")
    .withColumn("duration_row_number", F.row_number().over(duration_window))
    .withColumn("duration_rank", F.rank().over(duration_window))
)

print("row_number() <= 4 (keeps exactly 4 rows):")
manhattan_ranked.filter(F.col("duration_row_number") <= 4).select(
    "pickup_borough",
    "trip_id",
    "ride_duration_mins",
    "duration_row_number",
    "duration_rank",
).orderBy("duration_row_number").show(truncate=False)

print("rank() <= 4 (keeps both tied rows at rank 4):")
manhattan_ranked.filter(F.col("duration_rank") <= 4).select(
    "pickup_borough",
    "trip_id",
    "ride_duration_mins",
    "duration_row_number",
    "duration_rank",
).orderBy("duration_row_number").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Break ties deterministically with a secondary sort
# MAGIC
# MAGIC When `row_number()` must return the same 4 rows on every run, add a unique tie-breaker column such as `trip_id.asc()` to `orderBy()`.

# COMMAND ----------

deterministic_duration_window = Window.partitionBy("pickup_borough").orderBy(
    F.col("ride_duration_mins").desc(),
    F.col("trip_id").asc(),
)

manhattan_deterministic = (
    trip_enriched
    .filter(F.col("pickup_borough") == "Manhattan")
    .withColumn("duration_row_number", F.row_number().over(deterministic_duration_window))
)

manhattan_deterministic.filter(F.col("duration_row_number") <= 4).select(
    "pickup_borough",
    "trip_id",
    "ride_duration_mins",
    "duration_row_number",
).orderBy("duration_row_number").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC - With `F.col("trip_id").asc()` as the tie-breaker, trip `9` always receives `duration_row_number = 4` ahead of trip `40`.

# COMMAND ----------

# DBTITLE 1,Section 3 - NULL sort placement
# MAGIC %md
# MAGIC ## 3. Control `NULL` placement in window ordering
# MAGIC
# MAGIC **Question:** When ordering Manhattan trips by earliest `trip_date` or highest `tip_amount`, how do we control whether `NULL` values appear first or last?
# MAGIC
# MAGIC Spark's default `NULL` placement depends on the sort direction:
# MAGIC
# MAGIC | Method | Sort order | `NULL` placement |
# MAGIC |---|---|---|
# MAGIC | `asc()` | Smallest to largest | **First** (default) |
# MAGIC | `asc_nulls_last()` | Smallest to largest | **Last** |
# MAGIC | `desc()` | Largest to smallest | **Last** (default) |
# MAGIC | `desc_nulls_first()` | Largest to smallest | **First** |
# MAGIC | `desc_nulls_last()` | Largest to smallest | **Last** (explicit) |
# MAGIC
# MAGIC ### Ascending order: `asc()` vs `asc_nulls_last()`
# MAGIC
# MAGIC In Manhattan, trips `101`, `104`, and `106` have a `NULL` `trip_date`.

# COMMAND ----------

asc_default_window = Window.partitionBy("pickup_borough").orderBy(
    F.col("trip_date").asc(),
    F.col("trip_id").asc(),
)

asc_nulls_last_window = Window.partitionBy("pickup_borough").orderBy(
    F.col("trip_date").asc_nulls_last(),
    F.col("trip_id").asc(),
)

manhattan_dates = (
    trip_enriched
    .filter(F.col("pickup_borough") == "Manhattan")
    .withColumn("rank_asc_default", F.row_number().over(asc_default_window))
    .withColumn("rank_asc_nulls_last", F.row_number().over(asc_nulls_last_window))
)

print("Default asc() — NULL dates appear first:")
manhattan_dates.select(
    "pickup_borough",
    "trip_id",
    "trip_date",
    "rank_asc_default",
).orderBy("rank_asc_default").show(6, truncate=False)

print("asc_nulls_last() — earliest dated trips appear first:")
manhattan_dates.select(
    "pickup_borough",
    "trip_id",
    "trip_date",
    "rank_asc_nulls_last",
).orderBy("rank_asc_nulls_last").show(6, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Descending order: `desc_nulls_last()` vs `desc_nulls_first()`
# MAGIC
# MAGIC In Manhattan, trip `106` has a `NULL` `tip_amount`.

# COMMAND ----------

desc_nulls_last_window = Window.partitionBy("pickup_borough").orderBy(
    F.col("tip_amount").desc_nulls_last(),
    F.col("trip_id").asc(),
)

desc_nulls_first_window = Window.partitionBy("pickup_borough").orderBy(
    F.col("tip_amount").desc_nulls_first(),
    F.col("trip_id").asc(),
)

manhattan_tips = (
    trip_enriched
    .filter(F.col("pickup_borough") == "Manhattan")
    .withColumn("rank_desc_nulls_last", F.row_number().over(desc_nulls_last_window))
    .withColumn("rank_desc_nulls_first", F.row_number().over(desc_nulls_first_window))
)

print("desc_nulls_last() (same as default desc()) — highest known tips appear first:")
manhattan_tips.select(
    "pickup_borough",
    "trip_id",
    "tip_amount",
    "rank_desc_nulls_last",
).orderBy("rank_desc_nulls_last").show(5, truncate=False)

print("desc_nulls_first() — NULL tips appear first:")
manhattan_tips.select(
    "pickup_borough",
    "trip_id",
    "tip_amount",
    "rank_desc_nulls_first",
).orderBy("rank_desc_nulls_first").show(5, truncate=False)

# COMMAND ----------

# DBTITLE 1,Key Takeaways
# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - To select the Top-N rows per group, compute a ranking column over a partitioned window and then `.filter()` on that rank.
# MAGIC - `row_number() <= N` returns at most `N` rows per group; `rank() <= N` keeps all rows tied at the cutoff.
# MAGIC - Add a unique secondary sort key (such as `trip_id.asc()`) to `orderBy()` so `row_number()` breaks ties deterministically.
# MAGIC - `asc()` places `NULL`s first by default, and `desc()` places `NULL`s last by default. Use `asc_nulls_last()`, `desc_nulls_first()`, or `desc_nulls_last()` to make `NULL` placement explicit.
# MAGIC
# MAGIC **Next:** `10 - Sampling`
