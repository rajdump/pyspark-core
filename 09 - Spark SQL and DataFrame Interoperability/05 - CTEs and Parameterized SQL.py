# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # 05 - CTEs and Parameterized SQL
# MAGIC
# MAGIC Organize multi-step SQL with CTEs, and pass values into SQL with named parameters instead of pasting them into the query text.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Name a query step with a CTE (`WITH ... AS`).
# MAGIC - Combine several CTEs in one query.
# MAGIC - Pass values into SQL with named parameters such as `:borough`.
# MAGIC - Use CTEs and named parameters together.
# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Load `rideshare_dev.processed.trip_enriched`. Expect 106 rows.
# MAGIC
# MAGIC This notebook compares each borough's total tip with the fleet total, first across all trips and then day by day for one borough.
# COMMAND ----------

trip_enriched = spark.table("rideshare_dev.processed.trip_enriched")  # noqa: F821

print(f"trip_enriched: {trip_enriched.count()} rows")  # expect 106

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Name a query step with a CTE
# MAGIC
# MAGIC **How much total tip did each borough collect?**
# MAGIC
# MAGIC `WITH borough_tips AS (...)` names the result of the `GROUP BY` query. The final `SELECT` then reads from `borough_tips` like a table.
# MAGIC
# MAGIC Expect 5 rows, one per borough.
# COMMAND ----------

# MAGIC %sql
# MAGIC WITH borough_tips AS (
# MAGIC   SELECT
# MAGIC     pickup_borough,
# MAGIC     SUM(tip_amount) AS total_tip
# MAGIC   FROM rideshare_dev.processed.trip_enriched
# MAGIC   GROUP BY pickup_borough
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM borough_tips
# MAGIC ORDER BY pickup_borough

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Combine several CTEs
# MAGIC
# MAGIC **What share of the fleet's total tip came from each borough?**
# MAGIC
# MAGIC The query defines two CTEs:
# MAGIC
# MAGIC - `borough_tips`: total tip per borough.
# MAGIC - `fleet_total`: total tip across all trips, in a single row.
# MAGIC
# MAGIC Because `fleet_total` has one row, `CROSS JOIN` adds the fleet total to every borough row. The final `SELECT` then calculates `tip_share_pct`. `NULLIF(f.fleet_tip, 0)` returns NULL instead of dividing by zero.
# MAGIC
# MAGIC Expect 5 rows, one per borough. The percentages show each borough's share of the fleet's total tip.
# COMMAND ----------

# MAGIC %sql
# MAGIC WITH borough_tips AS (
# MAGIC   SELECT
# MAGIC     pickup_borough,
# MAGIC     SUM(tip_amount) AS total_tip
# MAGIC   FROM rideshare_dev.processed.trip_enriched
# MAGIC   GROUP BY pickup_borough
# MAGIC ),
# MAGIC fleet_total AS (
# MAGIC   SELECT SUM(tip_amount) AS fleet_tip
# MAGIC   FROM rideshare_dev.processed.trip_enriched
# MAGIC )
# MAGIC SELECT
# MAGIC   b.pickup_borough,
# MAGIC   b.total_tip,
# MAGIC   f.fleet_tip,
# MAGIC   ROUND(100 * b.total_tip / NULLIF(f.fleet_tip, 0), 1) AS tip_share_pct
# MAGIC FROM borough_tips AS b
# MAGIC CROSS JOIN fleet_total AS f
# MAGIC ORDER BY b.pickup_borough

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Write the same query with nested subqueries
# MAGIC
# MAGIC This query returns the same 5 rows without CTEs. The borough totals and the fleet total are written as subqueries inside `FROM`.
# MAGIC
# MAGIC The result is identical. The difference is organization: CTEs name each step and list the steps in order, which usually makes multi-step SQL easier to read and change.
# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   b.pickup_borough,
# MAGIC   b.total_tip,
# MAGIC   f.fleet_tip,
# MAGIC   ROUND(100 * b.total_tip / NULLIF(f.fleet_tip, 0), 1) AS tip_share_pct
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     pickup_borough,
# MAGIC     SUM(tip_amount) AS total_tip
# MAGIC   FROM rideshare_dev.processed.trip_enriched
# MAGIC   GROUP BY pickup_borough
# MAGIC ) AS b
# MAGIC CROSS JOIN (
# MAGIC   SELECT SUM(tip_amount) AS fleet_tip
# MAGIC   FROM rideshare_dev.processed.trip_enriched
# MAGIC ) AS f
# MAGIC ORDER BY b.pickup_borough

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Pass a value with a named parameter
# MAGIC
# MAGIC `:borough` is a named parameter, a placeholder in the SQL text. `spark.sql(borough_sql, args={"borough": "Manhattan"})` supplies its value when the query runs.
# MAGIC
# MAGIC The `WHERE pickup_borough = :borough` filter is inside the borough subquery only, so `fleet_tip` still covers every trip.
# MAGIC
# MAGIC The first cell runs the query for Manhattan. The second cell runs the same SQL for each borough in a list.
# MAGIC
# MAGIC Use named parameters instead of an f-string that pastes the value into the SQL text. Spark keeps a parameter's value separate from the query, which protects against SQL injection.
# MAGIC
# MAGIC Expect one row per run: Manhattan at 43.7% and Queens at 11.2%.
# COMMAND ----------

borough_sql = """
SELECT
  b.pickup_borough,
  b.total_tip,
  f.fleet_tip,
  ROUND(100 * b.total_tip / NULLIF(f.fleet_tip, 0), 1) AS tip_share_pct
FROM (
  SELECT
    pickup_borough,
    SUM(tip_amount) AS total_tip
  FROM rideshare_dev.processed.trip_enriched
  WHERE pickup_borough = :borough
  GROUP BY pickup_borough
) AS b
CROSS JOIN (
  SELECT SUM(tip_amount) AS fleet_tip
  FROM rideshare_dev.processed.trip_enriched
) AS f
"""

manhattan = spark.sql(borough_sql, args={"borough": "Manhattan"})  # noqa: F821
manhattan.show()

# COMMAND ----------

boroughs = ["Manhattan", "Queens"]

for borough in boroughs:
    result = spark.sql(borough_sql, args={"borough": borough})  # noqa: F821
    result.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Combine CTEs and named parameters
# MAGIC
# MAGIC This applies the Section 2 share to each day, for one borough:
# MAGIC
# MAGIC - `borough_daily`: total tip per `trip_date` for the borough passed in `:borough`.
# MAGIC - `fleet_daily`: total tip per `trip_date` across all boroughs.
# MAGIC
# MAGIC The `LEFT JOIN` keeps every date from `fleet_daily`. On a day with no trips from the borough, `borough_tip` would be NULL.
# MAGIC
# MAGIC `:min_tip` sets the minimum tip required for a trip to be included. `COALESCE(tip_amount, 0)` treats a NULL tip as `0` when applying this filter. With `min_tip` set to `0`, every dated trip is kept. Trips without a `trip_date` are left out of both CTEs.
# MAGIC
# MAGIC Expect 14 rows, one per date. A share of 100% means all tips that day came from the borough, as on 2026-03-01.
# COMMAND ----------

daily_share_sql = """
WITH borough_daily AS (
  SELECT
    trip_date,
    max(pickup_borough) as pickup_borough,
    SUM(tip_amount) AS borough_tip
  FROM rideshare_dev.processed.trip_enriched
  WHERE pickup_borough = :borough
    AND trip_date IS NOT NULL
    AND COALESCE(tip_amount, 0) >= :min_tip
  GROUP BY trip_date
),
fleet_daily AS (
  SELECT
    trip_date,
    SUM(tip_amount) AS fleet_tip
  FROM rideshare_dev.processed.trip_enriched
  WHERE trip_date IS NOT NULL
    AND COALESCE(tip_amount, 0) >= :min_tip
  GROUP BY trip_date
)
SELECT
  f.trip_date,
  pickup_borough,
  b.borough_tip,
  f.fleet_tip,
  ROUND(100 * b.borough_tip / NULLIF(f.fleet_tip, 0), 1) AS tip_share_pct
FROM fleet_daily AS f
LEFT JOIN borough_daily AS b
  ON f.trip_date = b.trip_date
ORDER BY f.trip_date
"""

manhattan_daily = spark.sql(  # noqa: F821
    daily_share_sql,
    args={"borough": "Manhattan", "min_tip": 0},
)
print(f"manhattan_daily: {manhattan_daily.count()} rows")  # expect 14
manhattan_daily.show(14, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - A CTE (`WITH name AS (...)`) names a query step, so later steps can read it like a table.
# MAGIC - Several CTEs can be chained in one query. Each step has a name and appears in order, unlike nested subqueries.
# MAGIC - Named parameters (`:name` with `args={...}`) pass values into SQL when the query runs. Use them instead of f-strings: they keep values separate from the SQL text and protect against SQL injection.
# MAGIC
# MAGIC **Next:** `06 - End-to-End SQL Pipeline` rebuilds the Module 8 KPI contracts in Spark SQL.
