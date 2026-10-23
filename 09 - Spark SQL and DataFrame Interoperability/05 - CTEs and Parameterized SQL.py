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
# MAGIC This notebook compares each borough's total tip with the fleet total, then repeats that share for one borough.

# COMMAND ----------

trip_enriched = spark.table("rideshare_dev.processed.trip_enriched")  # noqa: F821

print(f"trip_enriched: {trip_enriched.count()} rows")  # expect 106

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Common Table Expressions
# MAGIC
# MAGIC **How much total tip did each borough collect?**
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
# MAGIC - `fleet_total`: total tip across all trips.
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
# MAGIC Without CTEs, SQL can use subqueries inside FROM to build the same result. 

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
# MAGIC ## 4. Nested subqueries with a named parameter
# MAGIC
# MAGIC To execute the same SQL with different values, use a named parameter like `:borough` in the query and provide its value through `args`. In PySpark, you use a Python variable in the filter.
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
# MAGIC ## 5. CTEs with a named parameter
# MAGIC
# MAGIC This is the Section 4 share, written with CTEs instead of nested subqueries. `:borough` filters `borough_tips` only. `fleet_total` still sums every trip.
# MAGIC
# MAGIC Expect one row per run: Manhattan at 43.7% and Queens at 11.2%.

# COMMAND ----------

cte_share_sql = """
WITH borough_tips AS (
  SELECT
    pickup_borough,
    SUM(tip_amount) AS total_tip
  FROM rideshare_dev.processed.trip_enriched
  WHERE pickup_borough = :borough
  GROUP BY pickup_borough
),
fleet_total AS (
  SELECT SUM(tip_amount) AS fleet_tip
  FROM rideshare_dev.processed.trip_enriched
)
SELECT
  b.pickup_borough,
  b.total_tip,
  f.fleet_tip,
  ROUND(100 * b.total_tip / NULLIF(f.fleet_tip, 0), 1) AS tip_share_pct
FROM borough_tips AS b
CROSS JOIN fleet_total AS f
"""

for borough in ["Manhattan", "Queens"]:
    result = spark.sql(cte_share_sql, args={"borough": borough})  # noqa: F821
    result.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - A CTE (`WITH name AS (...)`) names a query step, so later steps can read it like a table.
# MAGIC - Several CTEs can be chained in one query. Each step has a name and appears in order, unlike nested subqueries.
# MAGIC - Named parameters (`:name` with `args={...}`) pass values into SQL when the query runs. Use them instead of f-strings: they keep values separate from the SQL text and protect against SQL injection.
# MAGIC
# MAGIC **Next:** `06 - End-to-End SQL Pipeline` calculates the same three Module 8 KPIs in Spark SQL.