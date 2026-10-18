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
# MAGIC `left_df` has two copies of trip 8, two copies of trip 9, and trip 10. `right_df` has two copies of trip 8 and one copy of trip 9. Both DataFrames have `trip_id` and `service_type`.

# COMMAND ----------

left_df = spark.createDataFrame(  # noqa: F821
    [
        (8, "Premium"),
        (8, "Premium"),
        (9, "Standard"),
        (9, "Standard"),
        (10, "XL"),
    ],
    ["trip_id", "service_type"],
)
right_df = spark.createDataFrame(  # noqa: F821
    [(8, "Premium"), (8, "Premium"), (9, "Standard")],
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
# MAGIC `intersect()` returns each shared row once.
# MAGIC
# MAGIC `intersectAll()` keeps the smaller number of copies. Trip 8 appears twice on both sides, so two copies remain. Trip 9 appears twice in `left_df` and once in `right_df`, so one copy remains.

# COMMAND ----------

print("intersect:")
left_df.intersect(right_df).orderBy("trip_id").show()

print("intersectAll:")
left_df.intersectAll(right_df).orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `subtract()` and `exceptAll()`
# MAGIC
# MAGIC `subtract()` removes every copy of a row that exists in `right_df`. It corresponds to SQL `EXCEPT`. It also keeps only one copy of a remaining row.
# MAGIC
# MAGIC `exceptAll()` corresponds to SQL `EXCEPT ALL`. It removes one left copy for each matching right copy.
# MAGIC
# MAGIC Trip 9 appears twice in `left_df` and once in `right_df`. `subtract()` removes both copies. `exceptAll()` removes one, so one copy remains.

# COMMAND ----------

print("subtract:")
left_df.subtract(right_df).orderBy("trip_id").show()

print("exceptAll:")
left_df.exceptAll(right_df).orderBy("trip_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaway
# MAGIC
# MAGIC - `intersect()` returns each shared row once. `intersectAll()` keeps the smaller number of copies.
# MAGIC - `subtract()` removes every copy of a row that exists on the right. It corresponds to SQL `EXCEPT`.
# MAGIC - `exceptAll()` removes one left copy for each matching right copy. It corresponds to SQL `EXCEPT ALL`. Trip 9 is twice on the left and once on the right, so one copy remains.
# MAGIC - Set operations compare entire rows, matching columns by position rather than by name. Unlike joins, they do not use a join key.
# MAGIC
# MAGIC **Next:** `07 - Build Unified Curated Tables`
