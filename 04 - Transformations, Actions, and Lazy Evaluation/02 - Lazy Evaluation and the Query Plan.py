# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Lazy Evaluation and the Query Plan
# MAGIC
# MAGIC Spark waits for an action so it can see the whole chain, then rewrite the
# MAGIC plan.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Explain lazy evaluation
# MAGIC - Inspect the plan with `.explain()`
# MAGIC - See the optimizer move a late filter, and that the plan is the lineage

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach classic **all-purpose** compute
# MAGIC
# MAGIC This notebook rebuilds the same trips as
# MAGIC `01 - Transformations vs Actions`. Run this setup. Do not depend on
# MAGIC notebook 01 still being in the session.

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
# MAGIC ## Why Spark waits for an action
# MAGIC
# MAGIC **Lazy evaluation** means Spark records each transformation in a logical
# MAGIC plan and does not process rows until an action asks for a result.
# MAGIC
# MAGIC Notebook 01 built totals by zone: drop missing fare, then `upper`, then
# MAGIC `groupBy`. This time write `upper` first and the missing-fare filter last.
# MAGIC Spark waits so it can see the full chain before it chooses how to run it.

# COMMAND ----------

# Step 1: Normalize pickup zone names to uppercase
trips_upper = trips.withColumn("pickup_zone", F.upper("pickup_zone"))

# COMMAND ----------

# Step 2: Remove rows where fare is missing
trips_filter = trips_upper.filter(F.col("base_fare_amount").isNotNull())

# COMMAND ----------

# Step 3: Aggregate total revenue by pickup zone
trip_summary = (
    trips_filter.groupBy("pickup_zone")
    .agg(F.sum("base_fare_amount").alias("total_revenue"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC Those cells finished with no table. Spark has a plan for `trip_summary`,
# MAGIC not a computed table in memory. That recorded plan is the **lineage** —
# MAGIC the steps Spark can replay from the source rows.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inspect the query plan with `explain`
# MAGIC
# MAGIC **`.explain()`** prints how Spark understands the DataFrame. It does not
# MAGIC return rows the way `show()` does.

# COMMAND ----------

trip_summary.explain(mode="extended")

# COMMAND ----------

# MAGIC %md
# MAGIC Read the extended output from the bottom up. You do not need every
# MAGIC operator name. Look for `upper`, the fare filter, and `groupBy`.
# MAGIC
# MAGIC * **Parsed / analyzed plan:** your written order is still visible —
# MAGIC   `upper` first, then the filter, then the aggregate.
# MAGIC * **Optimized logical plan:** Spark may move the filter before `upper`,
# MAGIC   so trip `1004` never pays for the uppercase. On this tiny in-memory
# MAGIC   frame it may also fold the chain into a `LocalRelation`.
# MAGIC * **Physical plan:** how Spark will run that optimized plan.
# MAGIC
# MAGIC Same result as notebook 01. Cheaper path. That rewrite is why Spark
# MAGIC waited.

# COMMAND ----------

# MAGIC %md
# MAGIC ## One action runs the plan

# COMMAND ----------

trip_summary.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Totals by uppercase zone. Trip `1004` is gone. The result matches notebook
# MAGIC 01, even though this chain wrote `upper` before the filter.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Confirm the job in Spark UI
# MAGIC
# MAGIC After `show()`, open:
# MAGIC
# MAGIC **Spark UI** → **SQL / DataFrame** → **Completed Queries** → the query →
# MAGIC **Details for Query**
# MAGIC
# MAGIC You should see one job for that action. The plan in the UI is the
# MAGIC optimized plan, not the order of your Python lines.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC * Lazy evaluation — transformations accumulate in a plan; an action runs
# MAGIC   it.
# MAGIC * That plan is the lineage Spark keeps from the source rows.
# MAGIC * `.explain(mode="extended")` prints parsed, optimized, and physical
# MAGIC   plans.
# MAGIC * The optimizer may move a late filter earlier. The result stays the same.
# MAGIC
# MAGIC **Next:** `03 - Narrow vs Wide Transformations` — shuffle, stages, the
# MAGIC DAG, and what happens if a task fails.
