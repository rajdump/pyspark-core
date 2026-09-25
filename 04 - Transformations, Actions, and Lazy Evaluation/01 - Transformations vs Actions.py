# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Transformations vs Actions
# MAGIC
# MAGIC Write a zone fare list. Spark does not run it until you ask for a result.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - See that transformations build a plan and print no rows
# MAGIC - Use `show` and `count` to run that plan
# MAGIC - See that `orderBy` and `limit` also wait for an action

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach classic **all-purpose** compute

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

trips.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building a chain produces no output
# MAGIC
# MAGIC **Business question:** Operations needs trips that have a fare, with pickup
# MAGIC zone names in uppercase.
# MAGIC
# MAGIC `filter`, `withColumn`, and `select` are **transformations**. A
# MAGIC transformation returns a new DataFrame and adds a step to Spark's
# MAGIC **logical plan** — the description of the result. It does not process
# MAGIC rows.

# COMMAND ----------

zone_fares = (
    trips.filter(F.col("base_fare_amount").isNotNull())
    .withColumn("pickup_zone", F.upper(F.col("pickup_zone")))
    .select("trip_id", "pickup_zone", "base_fare_amount")
)

# COMMAND ----------

# MAGIC %md
# MAGIC That cell finished with no table. Spark recorded the three steps. It did
# MAGIC not read the fares.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformations return new DataFrames
# MAGIC
# MAGIC **Business question:** Does this review change `trips` for other reports?

# COMMAND ----------

print("zone_fares type:    ", type(zone_fares).__name__)
print("Source columns:     ", trips.columns)
print("Transformed columns:", zone_fares.columns)

trips.show()

# COMMAND ----------

# MAGIC %md
# MAGIC `trips` still has mixed-case zones and the missing fare on trip `1004`.
# MAGIC `pickup_zone` is uppercase only in `zone_fares`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Actions run the plan
# MAGIC
# MAGIC An **action** tells Spark to execute the plan. `show()` displays rows.
# MAGIC `count()` returns a Python `int`.
# MAGIC
# MAGIC **Business question:** Operations needs the list and how many trips have a
# MAGIC fare.

# COMMAND ----------

show_result = zone_fares.show()

print("show() returned:", type(show_result).__name__)

# COMMAND ----------

fare_count = zone_fares.count()

print("count() returned:", type(fare_count).__name__)
print("Trips with a fare:", fare_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Five trips have a fare. Trip `1004` is gone. Zone names are uppercase.
# MAGIC
# MAGIC Each action runs the plan again. `show()` and `count()` each processed the
# MAGIC same three steps.
# MAGIC
# MAGIC > **Note:** `groupBy` comes in `03 - Narrow vs Wide Transformations`. Do
# MAGIC > not add it here.

# COMMAND ----------

# MAGIC %md
# MAGIC ## `orderBy` and `limit` wait too
# MAGIC
# MAGIC **Business question:** Operations wants the two highest fares.
# MAGIC
# MAGIC `orderBy` and `limit` look like they sort and cut immediately. They are
# MAGIC still transformations.

# COMMAND ----------

top_fares = (
    zone_fares.orderBy(F.col("base_fare_amount").desc())
    .limit(2)
    .select("trip_id", "pickup_zone", "base_fare_amount")
)

# COMMAND ----------

# MAGIC %md
# MAGIC No rows yet. Call one action.

# COMMAND ----------

top_fares.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Trip `1001` (`12.50`) and trip `1005` (`11.25`) are the two highest fares.
# MAGIC Classify a call by whether it extends the plan or runs it — not by how
# MAGIC urgent the name sounds.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC * Transformations return a new DataFrame and extend the plan —
# MAGIC   `filter`, `withColumn`, `select`, `orderBy`, `limit`.
# MAGIC * Actions run the plan — `show`, `count`.
# MAGIC * The source DataFrame does not change.
# MAGIC * Chain transformations, then call one action. Each action runs the plan
# MAGIC   again.
# MAGIC
# MAGIC **Next:** `02 - Lazy Evaluation and the Query Plan` — why Spark waits, and
# MAGIC how to inspect the plan.
