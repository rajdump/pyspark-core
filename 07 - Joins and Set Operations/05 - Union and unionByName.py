# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Union and unionByName
# MAGIC
# MAGIC A union combines rows from two DataFrames. `union()` matches columns by position, while `unionByName()` matches columns by name.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Use `union()` to combine DataFrames by column position.
# MAGIC - Understand how different column orders can place values under the wrong column names.
# MAGIC - Use `unionByName()` to combine DataFrames by column name.
# MAGIC - Use `allowMissingColumns=True` to combine DataFrames with different columns.
# MAGIC - Use `distinct()` to remove duplicate rows when needed.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup and source data
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC This notebook uses two small DataFrames created in code, so you can see every row in each result.
# MAGIC
# MAGIC - `morning` contains trips 1 and 2.
# MAGIC - `afternoon` contains trips 3 and 4.
# MAGIC - Both DataFrames have the columns `trip_id`, `pickup_location_id`, and `dropoff_location_id`, in that order.

# COMMAND ----------

from pyspark.sql import functions as F

morning = spark.createDataFrame(  # noqa: F821
    [(1, 10, 20), (2, 11, 21)],
    ["trip_id", "pickup_location_id", "dropoff_location_id"],
)
afternoon = spark.createDataFrame(  # noqa: F821
    [(3, 12, 22), (4, 13, 23)],
    ["trip_id", "pickup_location_id", "dropoff_location_id"],
)

morning.show()
afternoon.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `union()` — Match by Position
# MAGIC
# MAGIC `union()` appends the rows of the second DataFrame below the rows of the first. It matches columns by position, not by name, and the result uses the first DataFrame's column names.
# MAGIC
# MAGIC Both DataFrames must have the same number of columns. Spark can widen compatible data types, such as `int` and `long`. Types that Spark cannot reconcile cause an error.
# MAGIC
# MAGIC `union()` keeps every row, including duplicates. Section 5 shows this.

# COMMAND ----------

combined = morning.union(afternoon)

print("union rows:", combined.count())
combined.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Column order matters
# MAGIC
# MAGIC `afternoon_reordered` contains the same rows as `afternoon`, but its pickup and dropoff columns are swapped.
# MAGIC
# MAGIC Trip 3 has pickup location 12 and dropoff location 22. After `union()`, those values appear under the wrong column names: pickup shows 22 and dropoff shows 12.
# MAGIC
# MAGIC Spark does not raise an error because both columns are integers, so their types are compatible.

# COMMAND ----------

afternoon_reordered = afternoon.select(
    "trip_id", "dropoff_location_id", "pickup_location_id"
)
afternoon_reordered.show()

bad_union = morning.union(afternoon_reordered)
bad_union.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `unionByName()` — Match by Name
# MAGIC
# MAGIC `unionByName()` matches columns by their names rather than their positions. The same reordered DataFrame now produces correct pickup and dropoff values.

# COMMAND ----------

good_union = morning.unionByName(afternoon_reordered)
good_union.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Handle Missing Columns
# MAGIC
# MAGIC By default, `unionByName()` requires both DataFrames to have the same column names.
# MAGIC
# MAGIC Here, `trips` has `dropoff_location_id`, while `trips_with_tip` has `tip_amount` instead. The next cell intentionally fails with an `AnalysisException`.

# COMMAND ----------

from pyspark.errors import AnalysisException

trips = morning
trips_with_tip = afternoon.select("trip_id", "pickup_location_id").withColumn(
    "tip_amount", F.lit(5.0)
)

try:
    trips.unionByName(trips_with_tip).show()  # Expected: AnalysisException
except AnalysisException as e:
    print("unionByName failed:", str(e).splitlines()[0])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Fill missing columns with `NULL`
# MAGIC
# MAGIC `allowMissingColumns=True` keeps every column from both DataFrames and fills the missing values with `NULL`.
# MAGIC
# MAGIC Trips 1 and 2 have `NULL` in `tip_amount`. Trips 3 and 4 have `NULL` in `dropoff_location_id`.

# COMMAND ----------

result = trips.unionByName(trips_with_tip, allowMissingColumns=True)
result.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Remove Duplicate Rows
# MAGIC
# MAGIC Here, `morning` is combined with itself. `union()` keeps both copies. `distinct()` keeps one copy of each row whose values are identical across all columns.
# MAGIC
# MAGIC Use `distinct()` only when duplicate rows are unintended, such as when the same batch is loaded twice. Identical rows can also represent separate valid events.

# COMMAND ----------

doubled = morning.union(morning)

print("morning rows:", morning.count())
print("union rows:", doubled.count())
print("distinct rows:", doubled.distinct().count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Key Takeaway
# MAGIC
# MAGIC - `union()` matches columns by position and keeps duplicate rows.
# MAGIC - A different column order can place values under the wrong column names without an error.
# MAGIC - `unionByName()` matches columns by name. By default, both DataFrames must have the same column names.
# MAGIC - `unionByName(..., allowMissingColumns=True)` fills columns missing from either DataFrame with `NULL`.
# MAGIC - `distinct()` keeps one copy of each identical row. Use it only when duplicate rows are unintended.
# MAGIC
# MAGIC **Next:** `06 - Intersect, subtract, and exceptAll`
