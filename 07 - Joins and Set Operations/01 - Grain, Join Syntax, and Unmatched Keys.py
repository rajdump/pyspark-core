# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Grain, Join Syntax, and Unmatched Keys
# MAGIC
# MAGIC Learn how Spark matches rows between DataFrames using join keys.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Define grain and check whether a key is unique.
# MAGIC - Explain 1:1, 1:M, M:1, and M:M join cardinality.
# MAGIC - Write joins using string, list, and Boolean conditions.
# MAGIC - Compare inner, left, right, and full joins when keys are unmatched.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup and source data
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC Read landing `trip` (CSV) and `trip_time` (Parquet), each with 100 records.
# MAGIC CSV does not store column types. Without a schema, these columns are strings.
# MAGIC When comparing a string key with a `bigint` key, Spark may implicitly convert
# MAGIC the string to a number. Numeric strings can match, but malformed strings
# MAGIC raise errors on Databricks Runtime 17.3 LTS with ANSI mode enabled.
# MAGIC Using an explicit schema avoids relying on that conversion.

# COMMAND ----------

from pyspark.sql import functions as F

# Reading path
landing_root = "/Volumes/rideshare_dev/landing/source_files"
trip_csv_path = f"{landing_root}/trip/trip.csv"
trip_time_parquet_path = f"{landing_root}/trip_time/trip_time.parquet"

trip_schema_ddl = """
trip_id bigint,
service_type string,
pickup_location_id int,
dropoff_location_id int,
trip_distance_miles decimal(8,2),
request_to_pickup_mins int,
ride_duration_mins int,
driver_arrival_to_pickup_mins int
"""

trip_time_schema_ddl = """
trip_id bigint,
trip_date date,
hour_of_day int
"""

trip = (
    spark.read.format("csv")  # noqa: F821
    .option("header", True)
    .schema(trip_schema_ddl)
    .load(trip_csv_path)
)

trip_time = (
    spark.read.format("parquet")  # noqa: F821
    .schema(trip_time_schema_ddl)
    .load(trip_time_parquet_path)
)

print("trip rows:", trip.count())
print("trip_time rows:", trip_time.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Grain
# MAGIC
# MAGIC **Grain** describes what one row represents.
# MAGIC
# MAGIC - `trip`: one rideshare trip.
# MAGIC - `trip_time`: the date and hour of one trip.
# MAGIC
# MAGIC Compare the total rows with the number of distinct `trip_id` values in
# MAGIC each DataFrame. `countDistinct` excludes `NULL`; equality means each row
# MAGIC has a unique, non-`NULL` `trip_id`. This checks the chosen key's
# MAGIC uniqueness, not whether it represents the intended business grain.

# COMMAND ----------

print("trip")
trip.agg(
    F.count("*").alias("row_count"),
    F.countDistinct("trip_id").alias("distinct_trip_id"),
).show()

print("trip_time")
trip_time.agg(
    F.count("*").alias("row_count"),
    F.countDistinct("trip_id").alias("distinct_trip_id"),
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Cardinality
# MAGIC
# MAGIC Cardinality describes how many rows on each side can share a join key.
# MAGIC
# MAGIC | Relationship | Left rows per key | Right rows per key |
# MAGIC |---|---|---|
# MAGIC | 1:1 | At most one | At most one |
# MAGIC | 1:M | At most one | Multiple |
# MAGIC | M:1 | Multiple | At most one |
# MAGIC | M:M | Multiple | Multiple |
# MAGIC
# MAGIC Here, two trips each have three charge rows. Joining them on `trip_id`
# MAGIC produces six rows (1:M). Reversing the two sides gives M:1.
# MAGIC The M:M example appears in Section 4b.

# COMMAND ----------

trips = spark.createDataFrame(  # noqa: F821
    [(1, "Standard"), (2, "Premium")],
    ["trip_id", "service_type"],
)

trip_charges = spark.createDataFrame(  # noqa: F821
    [
        (1, "base_fare", 8.00),
        (1, "surge", 3.00),
        (1, "tip", 1.50),
        (2, "base_fare", 18.00),
        (2, "surge", 5.00),
        (2, "tip", 2.00),
    ],
    ["trip_id", "charge_type", "amount"],
)

one_to_many = trips.join(trip_charges, "trip_id", "inner")
print("1:M join rows:", one_to_many.count())
one_to_many.orderBy("trip_id", "charge_type").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Join syntax
# MAGIC
# MAGIC ### 4a. String form — one shared key
# MAGIC
# MAGIC Use a string when the join column has the same name in both DataFrames.
# MAGIC This inner join is 1:1 and keeps one `trip_id` column.

# COMMAND ----------

join_string = trip.join(trip_time, "trip_id", "inner")
print("String join rows:", join_string.count())
print("Columns:", join_string.columns)
join_string.orderBy("trip_id").show(3, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4b. List form — multiple shared keys
# MAGIC
# MAGIC Each trip has 3 charges and 2 rates, so joining on `trip_id` alone
# MAGIC returns 3 x 2 = 6 rows per trip, 12 in total (M:M on `trip_id`).
# MAGIC Only `trip_id` is merged, so the result has two `charge_type` columns, one
# MAGIC from each DataFrame. To sort by them, refer to each one through its
# MAGIC DataFrame, such as `trip_charges.charge_type`.
# MAGIC
# MAGIC `rate_card` has no `tip` rows, so the two `tip` charges have no match.
# MAGIC The inner join on `trip_id` and `charge_type` returns 4 rows.

# COMMAND ----------

rate_card = spark.createDataFrame(  # noqa: F821
    [
        (1, "base_fare", 7.50),
        (1, "surge", 2.50),
        (2, "base_fare", 16.00),
        (2, "surge", 4.50),
    ],
    ["trip_id", "charge_type", "expected_amount"],
)

single_key = trip_charges.join(rate_card, "trip_id", "inner")
print("trip_id only:", single_key.count())
single_key.orderBy(
    "trip_id", trip_charges.charge_type, rate_card.charge_type
).show(truncate=False)

# COMMAND ----------

composite_key = trip_charges.join(
    rate_card, ["trip_id", "charge_type"], "inner"
)
print("trip_id and charge_type:", composite_key.count())
composite_key.orderBy("trip_id", "charge_type").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4c. Boolean form — different key names
# MAGIC
# MAGIC A Boolean condition can join columns with different names, such as
# MAGIC `trip_id` and `trip_no`. Both columns remain in the result.
# MAGIC Aliases are useful for disambiguation when column names overlap;
# MAGIC they are not required for the differently named columns below.

# COMMAND ----------

feedback = spark.createDataFrame(  # noqa: F821
    [(1, 4.8), (3, 3.2)],
    ["trip_no", "driver_rating"],
)

join_boolean = trips.join(
    feedback,
    trips.trip_id == feedback.trip_no,
    "inner",
)
print("Boolean join rows:", join_boolean.count())
join_boolean.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC A Boolean join on two columns both named `trip_id` retains both copies.
# MAGIC An unqualified reference to `trip_id` would then be ambiguous.
# MAGIC Use aliases to identify which side you mean.

# COMMAND ----------

join_same_name = trip.alias("t").join(
    trip_time.alias("tt"),
    F.col("t.trip_id") == F.col("tt.trip_id"),
    "inner",
)
print("Columns:", join_same_name.columns)
join_same_name.select(
    F.col("t.trip_id").alias("trip_id"),
    F.col("tt.trip_date"),
).orderBy("trip_id").show(3, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Unmatched keys
# MAGIC
# MAGIC `trips` has keys 1 and 2; `ratings` has keys 1 and 3.
# MAGIC
# MAGIC | Join type | Resulting `trip_id` values | Rows |
# MAGIC |---|---|---|
# MAGIC | `inner` | 1 | 1 |
# MAGIC | `left` | 1, 2 | 2 |
# MAGIC | `right` | 1, 3 | 2 |
# MAGIC | `full` | 1, 2, 3 | 3 |
# MAGIC
# MAGIC With a shared-name join key, the output contains one `trip_id` column.
# MAGIC Unmatched rows have `NULL` in columns from the missing side.

# COMMAND ----------

ratings = spark.createDataFrame(  # noqa: F821
    [(1, 4.8), (3, 3.2)],
    ["trip_id", "driver_rating"],
)

for join_type in ("inner", "left", "right", "full"):
    result = trips.join(ratings, "trip_id", join_type)
    print(f"{join_type} join rows: {result.count()}")
    result.orderBy("trip_id").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - Grain tells us what one row represents.
# MAGIC - Cardinality describes how many rows share a key on each side.
# MAGIC - String and list join conditions keep one column per shared key.
# MAGIC - Boolean conditions can match differently named columns and retain both keys.
# MAGIC - Inner, left, right, and full joins handle unmatched keys differently.
# MAGIC
# MAGIC **Next:** `02 - Silent Join Failures and Validation`
