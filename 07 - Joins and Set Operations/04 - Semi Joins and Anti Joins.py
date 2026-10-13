# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 - Semi Joins and Anti Joins
# MAGIC
# MAGIC A semi join keeps trips that already have a payment. An anti join keeps
# MAGIC trips that do not.
# MAGIC
# MAGIC Module 6 notebooks 01–04 must have run so `curated/trip` and
# MAGIC `curated/payment` exist.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Use `left_semi` to keep trips that have a payment, with only trip columns in the result.
# MAGIC - Use `left_anti` to find trips with no payment. Semi plus anti covers every trip.
# MAGIC - Swap which DataFrame is on the left and see which missing keys the anti join returns.
# MAGIC - Compare `left_anti` with `subtract()` on `trip_id`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup and source data
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC - `trip` has 106 rows, one completed trip per `trip_id`.
# MAGIC - `payment` has 105 rows, one fare record per `trip_id`. Trip 106 has no payment row.

# COMMAND ----------

curated_root = "/Volumes/rideshare_dev/processed/output_files/curated"

trip = spark.read.format("parquet").load(f"{curated_root}/trip")  # noqa: F821
payment = spark.read.format("parquet").load(f"{curated_root}/payment")  # noqa: F821

print("trip rows:", trip.count())
print("payment rows:", payment.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Left Semi Join
# MAGIC
# MAGIC `left_semi` keeps each matching trip once, even if multiple payment rows match.
# MAGIC The result contains only columns from `trip`.

# COMMAND ----------

trips_with_payment = trip.join(payment, "trip_id", "left_semi")

print("left_semi rows:", trips_with_payment.count())
trips_with_payment.select("trip_id").orderBy("trip_id").show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Compare with an inner join
# MAGIC
# MAGIC An inner join on `trip_id` returns the same 105 rows here because `payment`
# MAGIC has one row per trip. It also includes the payment columns. If a trip had
# MAGIC two payment rows, the inner join would return that trip twice; `left_semi`
# MAGIC would still return it once.

# COMMAND ----------

inner_result = trip.join(payment, "trip_id", "inner")

print("inner join rows:", inner_result.count(), "columns:", len(inner_result.columns))
print(
    "left_semi rows:",
    trips_with_payment.count(),
    "columns:",
    len(trips_with_payment.columns),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Left Anti Join
# MAGIC
# MAGIC `left_anti` keeps trips that have no matching payment. Trip 106 is that gap.
# MAGIC
# MAGIC Every trip is in exactly one of the two results.
# MAGIC The semi count plus the anti count equals the trip count.

# COMMAND ----------

trips_without_payment = trip.join(payment, "trip_id", "left_anti")

trips_without_payment.select("trip_id").show()

semi_count = trips_with_payment.count()
anti_count = trips_without_payment.count()
print(f"semi ({semi_count}) + anti ({anti_count}) = {semi_count + anti_count}")
print("trip rows:", trip.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Reverse Left Anti Join
# MAGIC
# MAGIC The left DataFrame is the driving side. Here, the join checks each
# MAGIC payment's `trip_id` against `trip`. Zero rows means every payment has a
# MAGIC matching trip, so there are no orphan payments.

# COMMAND ----------

payments_without_trip = payment.join(trip, "trip_id", "left_anti")

print("payments without a trip:", payments_without_trip.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Anti Join vs `subtract()`
# MAGIC
# MAGIC `subtract()` is a set operation. It compares every selected column and
# MAGIC returns distinct rows. Select `trip_id` on both sides so the comparison
# MAGIC uses that column only.
# MAGIC
# MAGIC `left_anti` matches on the join key and keeps duplicate left rows.
# MAGIC On this data each `trip_id` appears once, so both results contain trip 106.
# MAGIC When the left side has duplicate keys, `left_anti` keeps those rows and
# MAGIC `subtract()` returns each distinct row once.
# MAGIC
# MAGIC Set operations continue in notebook 06.

# COMMAND ----------

subtract_result = trip.select("trip_id").subtract(payment.select("trip_id"))

print("subtract on trip_id:", subtract_result.count())
subtract_result.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Key Takeaway
# MAGIC
# MAGIC - `left_semi` keeps left rows that have a match and returns only left-side columns.
# MAGIC - `left_anti` keeps left rows that have no match. Semi count plus anti count
# MAGIC   equals the left row count.
# MAGIC - The left DataFrame determines which unmatched rows are returned. Every
# MAGIC   payment has a matching trip, so the reverse anti join returns zero rows.
# MAGIC - `subtract()` on `trip_id` returns distinct ids present only on the left.
# MAGIC   `left_anti` keeps duplicate left rows for a join key.
# MAGIC
# MAGIC **Next:** `05 - Union and unionByName`
