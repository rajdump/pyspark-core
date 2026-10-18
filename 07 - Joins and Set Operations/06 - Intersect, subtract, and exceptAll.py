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
# MAGIC `left_df` has three copies of trip 1, plus trips 2, 3, and 4. `right_df` has two copies of trip 1, plus trip 3. Both DataFrames have `trip_id` and `service_type`.

# COMMAND ----------

left_df = spark.createDataFrame(  # noqa: F821
    [
        (1, "Standard"),
        (1, "Standard"),
        (1, "Standard"),
        (2, "Premium"),
        (3, "XL"),
        (4, "Shared"),
    ],
    ["trip_id", "service_type"],
)
right_df = spark.createDataFrame(  # noqa: F821
    [(1, "Standard"), (1, "Standard"), (3, "XL")],
    ["trip_id", "service_type"],
)

print("left_df:")
left_df.show()
print("right_df:")
right_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `intersect()` and `intersectAll()`
# MAGIC
# MAGIC `intersect()` returns shared rows and keeps one copy of each.
# MAGIC
# MAGIC `intersectAll()` pairs copies one to one. Trip 1 appears three times in `left_df` and twice in `right_df`, so `intersectAll()` keeps two copies. Trip 3 appears once on each side, so both operations keep one copy.

# COMMAND ----------

print("intersect:")
left_df.intersect(right_df).orderBy("trip_id").show()

print("intersectAll:")
left_df.intersectAll(right_df).orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `subtract()` and `exceptAll()`
# MAGIC
# MAGIC `subtract()` drops a left row when that row exists on the right, and it removes duplicate rows. It corresponds to SQL `EXCEPT`. Trip 1 and trip 3 disappear. Trips 2 and 4 remain.
# MAGIC
# MAGIC `exceptAll()` corresponds to SQL `EXCEPT ALL`. It removes one left copy for each matching right copy. `left_df` has three copies of trip 1 and `right_df` has two, so `exceptAll()` leaves one copy, along with trips 2 and 4. Trip 3 has one copy on each side, so it is removed.

# COMMAND ----------

print("subtract:")
left_df.subtract(right_df).orderBy("trip_id").show()

print("exceptAll:")
left_df.exceptAll(right_df).orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaway
# MAGIC
# MAGIC - `intersect()` returns shared rows and keeps one copy of each. `intersectAll()` keeps the overlapping copies.
# MAGIC - `subtract()` returns left rows that do not appear on the right and removes duplicate rows. It corresponds to SQL `EXCEPT`.
# MAGIC - `exceptAll()` corresponds to SQL `EXCEPT ALL`. It removes one left copy for each matching right copy. Here, three copies of trip 1 minus two leaves one.
# MAGIC - Set operations compare entire rows, matching columns by position rather than by name. Unlike joins, they do not use a join key.
# MAGIC
# MAGIC **Next:** `07 - Build Unified Curated Tables`
