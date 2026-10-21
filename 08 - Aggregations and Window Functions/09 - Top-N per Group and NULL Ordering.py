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

# DBTITLE 1,Section 2 - Ties at the Top-N cutoff
# MAGIC %md
# MAGIC ## 2. Handle ties at the Top-N cutoff
# MAGIC
# MAGIC **Question:** What are the 4 longest trips by duration (`ride_duration_mins`) in Manhattan, and how should a tie for 4th place be handled?
# MAGIC
# MAGIC First, rank Manhattan trips by `ride_duration_mins` and inspect the top 6 rows. Notice that trips `9` and `40` both lasted `56` minutes and tie for 4th place.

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

manhattan_ranked.select(
    "pickup_borough",
    "trip_id",
    "ride_duration_mins",
    "duration_row_number",
    "duration_rank",
).orderBy("duration_row_number").show(6, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Filter with `row_number() <= 4` (keeps at most 4 rows)

# COMMAND ----------

manhattan_ranked.filter(F.col("duration_row_number") <= 4).select(
    "pickup_borough",
    "trip_id",
    "ride_duration_mins",
    "duration_row_number",
).orderBy("duration_row_number").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Filter with `rank() <= 4` (keeps all rows tied for 4th place)

# COMMAND ----------

manhattan_ranked.filter(F.col("duration_rank") <= 4).select(
    "pickup_borough",
    "trip_id",
    "ride_duration_mins",
    "duration_rank",
).orderBy("duration_rank").show(truncate=False)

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
# MAGIC ### Default `asc()` — `NULL` dates appear first
# MAGIC
# MAGIC In Manhattan, trips `101`, `104`, and `106` have a `NULL` `trip_date`. With `asc()`, they receive ranks `1` to `3`.

# COMMAND ----------

asc_default_window = Window.partitionBy("pickup_borough").orderBy(
    F.col("trip_date").asc(),
    F.col("trip_id").asc(),
)

(
    trip_enriched
    .filter(F.col("pickup_borough") == "Manhattan")
    .withColumn("date_row_number", F.row_number().over(asc_default_window))
    .select("pickup_borough", "trip_id", "trip_date", "date_row_number")
    .orderBy("date_row_number")
    .show(6, truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### `asc_nulls_last()` — earliest dated trips appear first

# COMMAND ----------

asc_nulls_last_window = Window.partitionBy("pickup_borough").orderBy(
    F.col("trip_date").asc_nulls_last(),
    F.col("trip_id").asc(),
)

(
    trip_enriched
    .filter(F.col("pickup_borough") == "Manhattan")
    .withColumn("date_row_number", F.row_number().over(asc_nulls_last_window))
    .select("pickup_borough", "trip_id", "trip_date", "date_row_number")
    .orderBy("date_row_number")
    .show(6, truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### `desc_nulls_last()` — highest known tips appear first
# MAGIC
# MAGIC In Manhattan, trip `106` has a `NULL` `tip_amount`. Both `desc()` and `desc_nulls_last()` place `NULL` tips at the bottom.

# COMMAND ----------

desc_nulls_last_window = Window.partitionBy("pickup_borough").orderBy(
    F.col("tip_amount").desc_nulls_last(),
    F.col("trip_id").asc(),
)

(
    trip_enriched
    .filter(F.col("pickup_borough") == "Manhattan")
    .withColumn("tip_row_number", F.row_number().over(desc_nulls_last_window))
    .select("pickup_borough", "trip_id", "tip_amount", "tip_row_number")
    .orderBy("tip_row_number")
    .show(5, truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### `desc_nulls_first()` — `NULL` tips appear first

# COMMAND ----------

desc_nulls_first_window = Window.partitionBy("pickup_borough").orderBy(
    F.col("tip_amount").desc_nulls_first(),
    F.col("trip_id").asc(),
)

(
    trip_enriched
    .filter(F.col("pickup_borough") == "Manhattan")
    .withColumn("tip_row_number", F.row_number().over(desc_nulls_first_window))
    .select("pickup_borough", "trip_id", "tip_amount", "tip_row_number")
    .orderBy("tip_row_number")
    .show(5, truncate=False)
)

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
