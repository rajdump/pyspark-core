# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # 04 - SQL Windows and QUALIFY
# MAGIC
# MAGIC Rewrite Module 8 window patterns in Spark SQL, and filter window results with `QUALIFY`.
# MAGIC
# MAGIC In this lesson, Part 1 ranks zones within each borough, from Module 8 `06 - Window Functions Fundamentals`.
# MAGIC
# MAGIC Part 2 calculates a running total from `07 - Running Totals and Window Frames` and compares each day with the previous day from `08 - Lag and Lead`.
# MAGIC
# MAGIC `QUALIFY` is the new piece. The DataFrame API has no `.qualify()` method; in Module 8, you added the rank column, then filtered it with `.filter()`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Rank rows within groups with `ROW_NUMBER() OVER (...)`.
# MAGIC - Keep the top rows in each group with `QUALIFY`.
# MAGIC - Calculate a running total with a window frame.
# MAGIC - Compare each row with the previous one using `LAG`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC This notebook uses two KPI tables that Module 8 already built:
# MAGIC
# MAGIC - `kpi_zone_performance`: one row per borough and pickup zone, with zone metrics such as `total_tip`. Expect 20 rows.
# MAGIC - `kpi_daily_trip_summary`: one row per `trip_date`, with `total_distance_miles` for that day. Expect 14 rows.

# COMMAND ----------

kpi_zone = spark.table(  # noqa: F821
    "rideshare_dev.processed.kpi_zone_performance"
)
kpi_daily = spark.table(  # noqa: F821
    "rideshare_dev.processed.kpi_daily_trip_summary"
)

print(f"kpi_zone_performance: {kpi_zone.count()} rows")  # expect 20
print(f"kpi_daily_trip_summary: {kpi_daily.count()} rows")  # expect 14

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1 — Rank zones within each borough
# MAGIC
# MAGIC ### 1. Rank zones by total tip
# MAGIC
# MAGIC `ROW_NUMBER()` numbers the zones in each borough, starting at 1 for the highest `total_tip`. `PARTITION BY pickup_borough` restarts the numbering for each borough.
# MAGIC
# MAGIC Expect 20 rows, one per zone.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   pickup_borough,
# MAGIC   pickup_zone,
# MAGIC   total_tip,
# MAGIC   ROW_NUMBER() OVER (
# MAGIC     PARTITION BY pickup_borough
# MAGIC     ORDER BY total_tip DESC
# MAGIC   ) AS rn
# MAGIC FROM rideshare_dev.processed.kpi_zone_performance
# MAGIC ORDER BY pickup_borough, rn

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Keep the top 2 zones with `QUALIFY`
# MAGIC
# MAGIC `QUALIFY` filters rows on the result of a window function, the same way `HAVING` filters on the result of an aggregate. Here it keeps the zones ranked 1 and 2 in each borough.
# MAGIC
# MAGIC Expect 9 rows: two zones for each borough, except Staten Island, which has only one zone.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   pickup_borough,
# MAGIC   pickup_zone,
# MAGIC   total_tip,
# MAGIC   ROW_NUMBER() OVER (
# MAGIC     PARTITION BY pickup_borough
# MAGIC     ORDER BY total_tip DESC
# MAGIC   ) AS rn
# MAGIC FROM rideshare_dev.processed.kpi_zone_performance
# MAGIC QUALIFY ROW_NUMBER() OVER (
# MAGIC   PARTITION BY pickup_borough
# MAGIC   ORDER BY total_tip DESC
# MAGIC ) <= 2
# MAGIC ORDER BY pickup_borough, rn

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Write the same top-2 filter with a subquery
# MAGIC
# MAGIC This query keeps the same top 2 zones without `QUALIFY`. `WHERE` can't filter on a window function in the same query, so the subquery calculates `rn` first, and the outer query filters with `WHERE rn <= 2`.
# MAGIC
# MAGIC `QUALIFY` does the same filtering in one query, without the extra subquery.
# MAGIC
# MAGIC Expect the same 9 rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT pickup_borough, pickup_zone, total_tip, rn
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     pickup_borough,
# MAGIC     pickup_zone,
# MAGIC     total_tip,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC       PARTITION BY pickup_borough
# MAGIC       ORDER BY total_tip DESC
# MAGIC     ) AS rn
# MAGIC   FROM rideshare_dev.processed.kpi_zone_performance
# MAGIC ) ranked
# MAGIC WHERE rn <= 2
# MAGIC ORDER BY pickup_borough, rn

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2 — Track distance across days
# MAGIC
# MAGIC ### 4. Running distance total
# MAGIC
# MAGIC `SUM(...) OVER (ORDER BY trip_date ...)` adds each day's distance to the total of all earlier days. 
# MAGIC
# MAGIC The frame `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` covers every row from the first day up to the current day.
# MAGIC
# MAGIC Expect 14 rows. `running_distance` starts at 21.35, then 113.34, and ends at 793.20.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   trip_date,
# MAGIC   total_distance_miles,
# MAGIC   SUM(total_distance_miles) OVER (
# MAGIC     ORDER BY trip_date
# MAGIC     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
# MAGIC   ) AS running_distance
# MAGIC FROM rideshare_dev.processed.kpi_daily_trip_summary
# MAGIC ORDER BY trip_date

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Compare with the previous day using `LAG`
# MAGIC
# MAGIC `LAG(total_distance_miles, 1)` returns the previous day's distance. Subtracting it from the current day's distance gives `distance_change`.
# MAGIC
# MAGIC The first day has no previous row, so its `prev_day` and `distance_change` are NULL.
# MAGIC
# MAGIC Expect `distance_change` to start with NULL, then 70.64, −61.99, 25.52.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   trip_date,
# MAGIC   total_distance_miles,
# MAGIC   SUM(total_distance_miles) OVER (
# MAGIC     ORDER BY trip_date
# MAGIC     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
# MAGIC   ) AS running_distance,
# MAGIC   LAG(total_distance_miles, 1) OVER (ORDER BY trip_date) AS prev_day,
# MAGIC   total_distance_miles
# MAGIC     - LAG(total_distance_miles, 1) OVER (ORDER BY trip_date) AS distance_change
# MAGIC FROM rideshare_dev.processed.kpi_daily_trip_summary
# MAGIC ORDER BY trip_date

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6. Label the direction of change
# MAGIC
# MAGIC A `CASE` expression labels each day `up`, `down`, or `flat` based on `distance_change`. The inner query calculates `distance_change`, and the outer query labels it.
# MAGIC
# MAGIC The NULL check comes first. Otherwise, the first day's NULL `distance_change` would fail every comparison and fall through to `ELSE 'flat'`.
# MAGIC
# MAGIC Expect 14 rows. The first day is labeled `n/a`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   trip_date,
# MAGIC   total_distance_miles,
# MAGIC   running_distance,
# MAGIC   prev_day,
# MAGIC   distance_change,
# MAGIC   CASE
# MAGIC     WHEN distance_change IS NULL THEN 'n/a'
# MAGIC     WHEN distance_change > 0 THEN 'up'
# MAGIC     WHEN distance_change < 0 THEN 'down'
# MAGIC     ELSE 'flat'
# MAGIC   END AS direction
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     trip_date,
# MAGIC     total_distance_miles,
# MAGIC     SUM(total_distance_miles) OVER (
# MAGIC       ORDER BY trip_date
# MAGIC       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
# MAGIC     ) AS running_distance,
# MAGIC     LAG(total_distance_miles, 1) OVER (ORDER BY trip_date) AS prev_day,
# MAGIC     total_distance_miles
# MAGIC       - LAG(total_distance_miles, 1) OVER (ORDER BY trip_date) AS distance_change
# MAGIC   FROM rideshare_dev.processed.kpi_daily_trip_summary
# MAGIC ) daily_change
# MAGIC ORDER BY trip_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` numbers rows within each group.
# MAGIC - `QUALIFY` filters on window function results in the same query. Without it, calculate the window in a subquery and filter with `WHERE`.
# MAGIC - A running total is a windowed `SUM` with the frame `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`.
# MAGIC - `LAG` returns the previous row's value. The first row gets NULL, so check for NULL first in any `CASE` that uses it.
# MAGIC
# MAGIC **Next:** `05 - CTEs and Parameterized SQL`