# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Common DataFrame Actions
# MAGIC
# MAGIC Common DataFrame actions return different Python types. Some return one
# MAGIC value. Others bring rows to the Driver.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Understand what common DataFrame actions return
# MAGIC - Retrieve one or a few rows with `first()`, `head()`, `take()`, and
# MAGIC   `tail()`
# MAGIC - Check whether a DataFrame contains rows with `isEmpty()`
# MAGIC - Understand when `collect()` and `toPandas()` bring a complete result to
# MAGIC   the Driver
# MAGIC - Reduce a result before bringing it to the Driver

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach classic **all-purpose** compute
# MAGIC
# MAGIC This notebook rebuilds the same trips as
# MAGIC `01 - Transformations vs Actions`. Run this setup. Do not depend on an
# MAGIC earlier notebook still being in the session.
# MAGIC
# MAGIC > **Warning:** `collect()`, `toPandas()`, and large values of `head(n)`,
# MAGIC > `take(n)`, or `tail(n)` can bring many rows to the Driver. Use them
# MAGIC > only when the result is small enough for Driver memory.

# COMMAND ----------

from decimal import Decimal

from pyspark.sql import functions as F

rows = [
    (1001, "Midtown East", Decimal("12.50")),
    (1002, "chelsea", Decimal("8.75")),
    (1003, "Astoria", Decimal("6.20")),
    (1004, "SoHo", None),
    (1005, "Williamsburg", Decimal("11.25")),
    (1006, "midtown west", Decimal("9.10")),
]

schema_ddl = (
    "trip_id bigint, pickup_zone string, base_fare_amount decimal(10,2)"
)

trips = spark.createDataFrame(  # pyright: ignore[reportUndefinedVariable]  # noqa: F821
    rows,
    schema_ddl,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## `show()` and `count()`
# MAGIC
# MAGIC You already used these earlier. Recap only:
# MAGIC
# MAGIC - `show()` displays rows for inspection.
# MAGIC - `count()` returns the number of rows as an integer.

# COMMAND ----------

trips.show()
print("count():", trips.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Spark DataFrames do not have a guaranteed row order unless an ordering is
# MAGIC explicitly defined.

# COMMAND ----------

# MAGIC %md
# MAGIC ## `first()` and `head()`
# MAGIC
# MAGIC `first()` returns one `Row` on the Driver. `head()` with no argument also
# MAGIC returns one `Row` on the Driver.

# COMMAND ----------

first_row = trips.first()
print("first() returned:", type(first_row).__name__)
print(first_row)

# COMMAND ----------

head_row = trips.head()
print("head() returned:", type(head_row).__name__)
print(head_row)

# COMMAND ----------

# MAGIC %md
# MAGIC ## `head(n)` and `take(n)`
# MAGIC
# MAGIC Both return a Python `list` of `Row` objects on the Driver. `n` controls
# MAGIC how many rows are returned. A large `n` can bring a large result to the
# MAGIC Driver.

# COMMAND ----------

head_rows = trips.head(3)
print("head(3) returned:", type(head_rows).__name__, "len =", len(head_rows))
head_rows  # noqa: B018

# COMMAND ----------

take_rows = trips.take(3)
print("take(3) returned:", type(take_rows).__name__, "len =", len(take_rows))
take_rows  # noqa: B018

# COMMAND ----------

# MAGIC %md
# MAGIC ## `tail(n)`
# MAGIC
# MAGIC `tail(n)` returns the last `n` rows as a Python `list` of `Row` objects
# MAGIC on the Driver. A large `n` can bring a large result to the Driver.

# COMMAND ----------

tail_rows = trips.tail(3)
print("tail(3) returned:", type(tail_rows).__name__, "len =", len(tail_rows))
tail_rows  # noqa: B018

# COMMAND ----------

# MAGIC %md
# MAGIC ## `isEmpty()`
# MAGIC
# MAGIC `isEmpty()` returns `True` or `False`. Use it when you only need to know
# MAGIC whether the DataFrame contains any rows. Use `count()` when you actually
# MAGIC need the number of rows.

# COMMAND ----------

print("trips.isEmpty():", trips.isEmpty())

empty_df = trips.filter(F.col("base_fare_amount") < F.lit(0))
print("negative-fare isEmpty():", empty_df.isEmpty())

# COMMAND ----------

# MAGIC %md
# MAGIC ## `collect()`
# MAGIC
# MAGIC `collect()` returns all rows in the DataFrame result as a Python `list`
# MAGIC of `Row` objects on the Driver.

# COMMAND ----------

collected_rows = trips.collect()

print(
    "collect() returned:",
    type(collected_rows).__name__,
    "len =",
    len(collected_rows),
)
collected_rows  # noqa: B018

# COMMAND ----------

# MAGIC %md
# MAGIC ## `toPandas()`
# MAGIC
# MAGIC `toPandas()` returns the complete Spark DataFrame result as a pandas
# MAGIC DataFrame on the Driver.

# COMMAND ----------

pdf = trips.toPandas()
print("toPandas() returned:", type(pdf).__name__, "shape =", pdf.shape)
pdf  # noqa: B018

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reduce the result before bringing it to the Driver
# MAGIC
# MAGIC When you only need part of a large DataFrame, reduce the Spark result
# MAGIC first, then use a Driver-returning action.
# MAGIC
# MAGIC `filter`, `select`, and `limit` return DataFrames. `collect()` is the
# MAGIC action that returns the rows to Python.

# COMMAND ----------

small_result = (
    trips.filter(F.col("base_fare_amount").isNotNull())
    .select("trip_id", "pickup_zone", "base_fare_amount")
    .limit(3)
)

small_result.collect()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC | Method | Returns | What comes back to the Driver |
# MAGIC |---|---|---|
# MAGIC | `show()` | displayed rows | small displayed result |
# MAGIC | `count()` | integer | one scalar value |
# MAGIC | `first()` | `Row` | one row |
# MAGIC | `head()` | `Row` | one row |
# MAGIC | `head(n)` | `list[Row]` | up to `n` rows |
# MAGIC | `take(n)` | `list[Row]` | up to `n` rows |
# MAGIC | `tail(n)` | `list[Row]` | up to `n` rows |
# MAGIC | `isEmpty()` | Boolean | one Boolean value |
# MAGIC | `collect()` | `list[Row]` | all rows in the result |
# MAGIC | `toPandas()` | pandas DataFrame | all rows in the result |
# MAGIC
# MAGIC - Use `first()`, `head()`, `take()`, or `tail()` when only a small
# MAGIC   number of rows are needed.
# MAGIC - Use `isEmpty()` when the question is only whether any rows exist.
# MAGIC - `collect()` and `toPandas()` bring the complete result to the Driver,
# MAGIC   so keep that result small.
# MAGIC - Reduce data with DataFrame transformations before using a
# MAGIC   Driver-returning action when possible.
# MAGIC
# MAGIC **Next:** Module 5 — Reading, Writing, and Schemas.
