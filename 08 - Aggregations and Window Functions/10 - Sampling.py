# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 10 - Sampling
# MAGIC
# MAGIC Before running a calculation across an entire dataset, you may want to inspect a smaller subset of rows or split the data into separate subsets.
# MAGIC
# MAGIC In this lesson, you will use `sample()`, `sampleBy()`, and `randomSplit()` on `trip_enriched` to draw repeatable samples using a fixed `seed`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Draw an approximate random fraction of rows with `sample()` and use a `seed` for repeatable results.
# MAGIC - Sample specific fractions from each group with `sampleBy()`, and explain what happens to omitted group keys.
# MAGIC - Split a DataFrame into weighted subsets with `randomSplit()`.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC This notebook uses `rideshare_dev.processed.trip_enriched` created in Module 7 (Notebook `07`), which contains 106 rows (one row per trip).

# COMMAND ----------

trip_enriched = spark.table("rideshare_dev.processed.trip_enriched")  # noqa: F821

print("trip_enriched rows:", trip_enriched.count())

# COMMAND ----------

# DBTITLE 1,Section 1 - sample()
# MAGIC %md
# MAGIC ## 1. `sample()` — Draw a random fraction of rows
# MAGIC
# MAGIC **Question:** How do we select an approximate 10% sample of trips for a quick spot-check, and get the same rows every time we run the query?
# MAGIC
# MAGIC - `withReplacement=False` ensures each trip can be selected at most once.
# MAGIC - `fraction=0.1` aims for about 10% of the rows (it is a per-row probability, not an exact row count).
# MAGIC - `seed=42` makes the random selection repeatable on the same input data.

# COMMAND ----------

sampled_trips = trip_enriched.sample(
    withReplacement=False,
    fraction=0.1,
    seed=42,
)

print("Sampled rows:", sampled_trips.count())

sampled_trips.select(
    "trip_id",
    "service_type",
    "pickup_borough",
    "trip_distance_miles",
).orderBy("trip_id").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify that the same `seed` returns the same rows
# MAGIC
# MAGIC Running `sample()` again with `seed=42` returns the exact same set of `trip_id` values.

# COMMAND ----------

sampled_trips_rerun = trip_enriched.sample(
    withReplacement=False,
    fraction=0.1,
    seed=42,
)

sampled_trips_rerun.select(
    "trip_id",
    "service_type",
    "pickup_borough",
    "trip_distance_miles",
).orderBy("trip_id").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Section 2 - sampleBy()
# MAGIC %md
# MAGIC ## 2. `sampleBy()` — Sample specific fractions per group
# MAGIC
# MAGIC **Question:** `sample()` selects rows across the whole table without looking at `service_type`. How do we sample each `service_type` at its own rate and exclude `UNKNOWN` trips?
# MAGIC
# MAGIC First, check the total number of trips in each `service_type`.

# COMMAND ----------

trip_enriched.groupBy("service_type").count().orderBy("service_type").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Pass a `fractions` dictionary to `sampleBy()` with the sampling rate for each `service_type`. Any key omitted from `fractions` (such as `"UNKNOWN"`) receives a sampling fraction of `0` and is excluded.

# COMMAND ----------

service_fractions = {
    "STANDARD": 0.2,
    "SHARED": 0.3,
    "PREMIUM": 0.3,
    "XL": 0.5,
}

stratified_sample = trip_enriched.sampleBy(
    "service_type",
    fractions=service_fractions,
    seed=42,
)

stratified_sample.groupBy("service_type").count().orderBy("service_type").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Section 3 - randomSplit()
# MAGIC %md
# MAGIC ## 3. `randomSplit()` — Split a DataFrame into multiple subsets
# MAGIC
# MAGIC **Question:** `sample()` and `sampleBy()` return a single subset. How do we split `trip_enriched` into two separate subsets (approximately 70% and 30%)?

# COMMAND ----------

trips_70, trips_30 = trip_enriched.randomSplit([0.7, 0.3], seed=42)

print("Total rows:", trip_enriched.count())
print("70% subset rows:", trips_70.count())
print("30% subset rows:", trips_30.count())

# COMMAND ----------

# DBTITLE 1,Key Takeaways
# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - `sample(withReplacement, fraction, seed)` selects an approximate fraction of rows from a DataFrame.
# MAGIC - `sampleBy(col, fractions, seed)` samples each group key at its own rate; any key omitted from `fractions` gets a rate of `0`.
# MAGIC - `randomSplit(weights, seed)` divides a DataFrame into non-overlapping subsets using the given weights.
# MAGIC - Sampling fractions and split weights are probabilistic, so row counts are approximate; pass a `seed` to get repeatable results for the same input.
# MAGIC
# MAGIC **Next:** `11 - Build KPI Tables`
