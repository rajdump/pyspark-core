# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Intersect, subtract, and exceptAll
# MAGIC
# MAGIC `intersect()` and `intersectAll()` keep rows that appear in both DataFrames. `subtract()` and `exceptAll()` keep rows from the left DataFrame that are not matched on the right.
# MAGIC
# MAGIC Set operations compare entire rows, matching columns by position rather than by name. Unlike joins, they do not use a join key.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup and source data
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC `left_ids` contains (1, Standard), (2, Premium), and (3, Standard). `right_ids` contains (2, Premium), (3, Standard), and (4, XL). Both DataFrames have `trip_id` and `service_type`.

# COMMAND ----------

left_ids = spark.createDataFrame(  # noqa: F821
    [(1, "Standard"), (2, "Premium"), (3, "Standard")],
    ["trip_id", "service_type"],
)
right_ids = spark.createDataFrame(  # noqa: F821
    [(2, "Premium"), (3, "Standard"), (4, "XL")],
    ["trip_id", "service_type"],
)

print("left_ids:")
left_ids.show()
print("right_ids:")
right_ids.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `intersect()` and `intersectAll()`
# MAGIC
# MAGIC `intersect()` returns rows that appear in both DataFrames and keeps one copy of each.
# MAGIC
# MAGIC `intersectAll()` pairs matching copies one to one and keeps only as many copies as both sides share.

# COMMAND ----------

shared = left_ids.intersect(right_ids)

print("intersect:")
shared.orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Duplicate copies
# MAGIC
# MAGIC Trip 1 appears twice in both DataFrames. `intersect()` keeps one copy. `intersectAll()` keeps two.

# COMMAND ----------

left_dup = spark.createDataFrame(  # noqa: F821
    [(1, "Standard"), (1, "Standard"), (2, "Premium"), (3, "XL")],
    ["trip_id", "service_type"],
)
right_dup = spark.createDataFrame(  # noqa: F821
    [(1, "Standard"), (1, "Standard"), (2, "Premium")],
    ["trip_id", "service_type"],
)

print("intersect:")
left_dup.intersect(right_dup).orderBy("trip_id").show()

print("intersectAll:")
left_dup.intersectAll(right_dup).orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `subtract()` and `exceptAll()`
# MAGIC
# MAGIC `subtract()` returns left rows that do not appear on the right, and it removes duplicate rows. `subtract()` corresponds to SQL `EXCEPT`.
# MAGIC
# MAGIC `exceptAll()` corresponds to SQL `EXCEPT ALL`. It removes one left copy for each matching right copy and keeps the rest.
# MAGIC
# MAGIC Which DataFrame is on the left decides which unmatched rows you get.

# COMMAND ----------

only_left = left_ids.subtract(right_ids)
only_right = right_ids.subtract(left_ids)

print("left_ids.subtract(right_ids):")
only_left.show()
print("right_ids.subtract(left_ids):")
only_right.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Duplicate copies
# MAGIC
# MAGIC `batch_a` has three copies of trip 1. `batch_b` has one. `subtract()` drops trip 1 because that row exists on the right. `exceptAll()` removes one copy, so two remain.

# COMMAND ----------

batch_a = spark.createDataFrame(  # noqa: F821
    [(1, "Standard"), (1, "Standard"), (1, "Standard"), (2, "Premium"), (3, "XL"), (4, "Shared")],
    ["trip_id", "service_type"],
)
batch_b = spark.createDataFrame(  # noqa: F821
    [(1, "Standard"), (3, "XL")],
    ["trip_id", "service_type"],
)

print("subtract:")
batch_a.subtract(batch_b).orderBy("trip_id").show()

print("exceptAll:")
batch_a.exceptAll(batch_b).orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaway
# MAGIC
# MAGIC - `intersect()` returns shared rows and keeps one copy of each. `intersectAll()` keeps the overlapping copies.
# MAGIC - `subtract()` returns left rows that do not appear on the right and removes duplicate rows. It corresponds to SQL `EXCEPT`.
# MAGIC - `exceptAll()` corresponds to SQL `EXCEPT ALL`. It removes one left copy for each matching right copy.
# MAGIC - Set operations compare entire rows, matching columns by position rather than by name. Unlike joins, they do not use a join key.
# MAGIC
# MAGIC **Next:** `07 - Build Unified Curated Tables`
