# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 - Filter Placement with WHERE and HAVING
# MAGIC
# MAGIC A filter can run before or after an aggregation, and its position changes the
# MAGIC question being answered. Filtering before `groupBy()` removes individual trips;
# MAGIC filtering after `agg()` removes whole groups.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Filter individual rows before aggregation using `.filter()`, equivalent to SQL `WHERE`.
# MAGIC - Filter aggregated groups using `.filter()` after `agg()`, equivalent to SQL `HAVING`.
# MAGIC - Decide whether a condition belongs before or after aggregation.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC This notebook uses the `trip_enriched` table created in Module 7 (Notebook `07`).
# MAGIC It contains **one row per trip**: a total of 106 trips.

# COMMAND ----------

from pyspark.sql import functions as F

trip_enriched_table = "rideshare_dev.processed.trip_enriched"

trip_enriched = spark.table(trip_enriched_table)  # noqa: F821

print("trip_enriched rows:", trip_enriched.count())

# COMMAND ----------

# DBTITLE 1,Section 1 - Filter before aggregation
# MAGIC %md
# MAGIC ## 1. Filter before aggregation — SQL `WHERE`
# MAGIC
# MAGIC **Question:** In each pickup borough, what is the total of tips greater than $5?
# MAGIC
# MAGIC The condition `tip_amount > 5` describes a single trip, so it filters rows
# MAGIC **before** grouping. Only trips with a tip over $5 reach the aggregation.
# MAGIC
# MAGIC ```sql
# MAGIC SELECT pickup_borough, SUM(tip_amount) AS total_tip
# MAGIC FROM trip_enriched
# MAGIC WHERE tip_amount > 5
# MAGIC GROUP BY pickup_borough;
# MAGIC ```
# MAGIC
# MAGIC In PySpark, place `.filter()` before `groupBy()`:

# COMMAND ----------

trip_enriched.filter(F.col("tip_amount") > 5).groupBy("pickup_borough").agg(
    F.round(F.sum("tip_amount"), 2).alias("total_tip"),
).orderBy(F.col("total_tip").desc()).show()

# COMMAND ----------

# DBTITLE 1,Section 2 - Filter after aggregation
# MAGIC %md
# MAGIC ## 2. Filter after aggregation — SQL `HAVING`
# MAGIC
# MAGIC **Question:** Which pickup boroughs earned more than $90 in total tips?
# MAGIC
# MAGIC The condition `total_tip > 90` describes a whole borough, not a single trip.
# MAGIC Each borough total must be calculated from all its trips first, so the filter
# MAGIC runs **after** aggregation.
# MAGIC
# MAGIC ```sql
# MAGIC SELECT pickup_borough, SUM(tip_amount) AS total_tip
# MAGIC FROM trip_enriched
# MAGIC GROUP BY pickup_borough
# MAGIC HAVING SUM(tip_amount) > 90;
# MAGIC ```
# MAGIC
# MAGIC The DataFrame API has no `.having()` method. Instead, place `.filter()` after
# MAGIC `agg()` and refer to the alias created there:

# COMMAND ----------

trip_enriched.groupBy("pickup_borough").agg(
    F.round(F.sum("tip_amount"), 2).alias("total_tip"),
).filter(F.col("total_tip") > 90).orderBy(F.col("total_tip").desc()).show()

# COMMAND ----------

# DBTITLE 1,WHERE vs HAVING
# MAGIC %md
# MAGIC ## 3. `WHERE` vs `HAVING`
# MAGIC
# MAGIC | | SQL `WHERE` | SQL `HAVING` |
# MAGIC |---|---|---|
# MAGIC | Filters | Individual rows | Aggregated groups |
# MAGIC | Applied | Before `GROUP BY` | After `GROUP BY` |
# MAGIC | PySpark | `.filter()` before `groupBy()` | `.filter()` after `agg()` |
# MAGIC
# MAGIC In PySpark, `.where()` is an alias for `.filter()`. Both can filter rows before
# MAGIC grouping or aggregated results afterward, depending on where they are used.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - A condition on a single row, such as `tip_amount > 5`, belongs before `groupBy()`.
# MAGIC - A condition on an aggregated value, such as `total_tip > 90`, belongs after `agg()`.
# MAGIC - PySpark uses `.filter()` for both; its position in the chain decides whether it
# MAGIC   acts like SQL `WHERE` or `HAVING`.
# MAGIC
# MAGIC **Next:** **`04 - Collections, Percentiles, and Distinct Counts`** — collecting
# MAGIC values into lists and sets, percentiles, and distinct counts.
