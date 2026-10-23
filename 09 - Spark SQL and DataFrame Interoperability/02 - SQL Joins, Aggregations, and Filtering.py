# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - SQL Joins, Aggregations, and Filtering
# MAGIC
# MAGIC Build one SQL query step by step: add columns, join a second table, group the result, and filter the groups.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Add calculated columns with `CASE WHEN` and `COALESCE`.
# MAGIC - Join two tables and qualify column names with table aliases.
# MAGIC - Summarize rows with `GROUP BY`.
# MAGIC - Filter grouped results with `HAVING`.
# MAGIC - Find rows with no match using `NOT EXISTS`.
# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Load the two tables used in this notebook:
# MAGIC
# MAGIC - `trip_enriched`: one row per trip. Expect 106 rows.
# MAGIC - `trip_driver_assignment`: one row per trip that has a driver. Expect 100 rows.
# MAGIC
# MAGIC Trips 101–106 have no driver assignment.

# COMMAND ----------

trip_enriched = spark.table("rideshare_dev.processed.trip_enriched")  # noqa: F821
trip_driver_assignment = spark.table(  # noqa: F821
    "rideshare_dev.processed.trip_driver_assignment"
)

print(f"trip_enriched: {trip_enriched.count()} rows")  # expect 106
print(f"trip_driver_assignment: {trip_driver_assignment.count()} rows")  # expect 100

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Start with the trip columns
# MAGIC
# MAGIC Select the four columns the query needs. Each step after this adds one piece to the same query.
# MAGIC
# MAGIC Some values are NULL. Keep them for now:
# MAGIC
# MAGIC - `tip_amount` is NULL for trips 103 and 106.
# MAGIC - `base_fare_amount` is NULL for trips 104 and 106.
# MAGIC
# MAGIC Expect 106 rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT trip_id, service_type, tip_amount, base_fare_amount
# MAGIC FROM rideshare_dev.processed.trip_enriched

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Group service types into tiers with `CASE WHEN`
# MAGIC
# MAGIC Add a `tier` column based on `service_type`:
# MAGIC
# MAGIC | `service_type` | `tier` |
# MAGIC |---|---|
# MAGIC | `PREMIUM` | `high` |
# MAGIC | `STANDARD`, `XL` | `standard` |
# MAGIC | Anything else | `other` |
# MAGIC
# MAGIC `CASE WHEN` adds a value to each row. It doesn't add or remove rows, so expect 106 rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   trip_id,
# MAGIC   service_type,
# MAGIC   tip_amount,
# MAGIC   base_fare_amount,
# MAGIC   CASE
# MAGIC     WHEN service_type = 'PREMIUM' THEN 'high'
# MAGIC     WHEN service_type IN ('STANDARD', 'XL') THEN 'standard'
# MAGIC     ELSE 'other'
# MAGIC   END AS tier
# MAGIC FROM rideshare_dev.processed.trip_enriched

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Replace NULL tips with `COALESCE`
# MAGIC
# MAGIC `COALESCE(tip_amount, 0)` returns `tip_amount` when it has a value and `0` when it is NULL. Name the result `safe_tip`.
# MAGIC
# MAGIC Check trips 103 and 106: `tip_amount` is still NULL, and `safe_tip` is `0`.
# MAGIC
# MAGIC Expect 106 rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   trip_id,
# MAGIC   service_type,
# MAGIC   tip_amount,
# MAGIC   base_fare_amount,
# MAGIC   CASE
# MAGIC     WHEN service_type = 'PREMIUM' THEN 'high'
# MAGIC     WHEN service_type IN ('STANDARD', 'XL') THEN 'standard'
# MAGIC     ELSE 'other'
# MAGIC   END AS tier,
# MAGIC   COALESCE(tip_amount, 0) AS safe_tip
# MAGIC FROM rideshare_dev.processed.trip_enriched

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Join the driver assignment table
# MAGIC
# MAGIC Join `trip_driver_assignment` on `trip_id` to keep only trips that have a driver. The table aliases are `t` for `trip_enriched` and `d` for `trip_driver_assignment`.
# MAGIC
# MAGIC Both tables have a `service_type` column. This query uses `service_type` without an alias, so Spark can't tell which table it means. Run it and read the error.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   t.trip_id,
# MAGIC   tip_amount,
# MAGIC   base_fare_amount,
# MAGIC   CASE
# MAGIC     WHEN service_type = 'PREMIUM' THEN 'high'
# MAGIC     WHEN service_type IN ('STANDARD', 'XL') THEN 'standard'
# MAGIC     ELSE 'other'
# MAGIC   END AS tier,
# MAGIC   COALESCE(tip_amount, 0) AS safe_tip
# MAGIC FROM rideshare_dev.processed.trip_enriched AS t
# MAGIC INNER JOIN rideshare_dev.processed.trip_driver_assignment AS d
# MAGIC   ON t.trip_id = d.trip_id

# COMMAND ----------

# MAGIC %md
# MAGIC ### Fix the error
# MAGIC
# MAGIC Add the `t.` alias to `service_type`, and to the other `trip_enriched` columns so every column's source is clear.
# MAGIC
# MAGIC An `INNER JOIN` keeps only trips with a match in both tables. Expect 100 rows: trips 101–106 are removed.
# MAGIC
# MAGIC Trips 103 and 106 were among those removed, so no remaining trip has a NULL tip. `safe_tip` now equals `tip_amount` on every row.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   t.trip_id,
# MAGIC   t.tip_amount,
# MAGIC   t.base_fare_amount,
# MAGIC   CASE
# MAGIC     WHEN t.service_type = 'PREMIUM' THEN 'high'
# MAGIC     WHEN t.service_type IN ('STANDARD', 'XL') THEN 'standard'
# MAGIC     ELSE 'other'
# MAGIC   END AS tier,
# MAGIC   COALESCE(t.tip_amount, 0) AS safe_tip
# MAGIC FROM rideshare_dev.processed.trip_enriched AS t
# MAGIC INNER JOIN rideshare_dev.processed.trip_driver_assignment AS d
# MAGIC   ON t.trip_id = d.trip_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Summarize by tier with `GROUP BY`
# MAGIC
# MAGIC So far the query returns one row per trip. `GROUP BY tier` returns one row per tier instead.
# MAGIC
# MAGIC For each tier, calculate the trip count, average tip, and total base fare. Spark SQL lets you use the `tier` alias in `GROUP BY`.
# MAGIC
# MAGIC Expect 3 rows:
# MAGIC
# MAGIC | `tier` | `trip_count` | `avg_tip` | `total_base_fare` |
# MAGIC |---|---:|---:|---:|
# MAGIC | `high` | 15 | 5.73 | 966.75 |
# MAGIC | `standard` | 64 | 2.93 | 1970.15 |
# MAGIC | `other` | 21 | 1.09 | 308.68 |

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   CASE
# MAGIC     WHEN t.service_type = 'PREMIUM' THEN 'high'
# MAGIC     WHEN t.service_type IN ('STANDARD', 'XL') THEN 'standard'
# MAGIC     ELSE 'other'
# MAGIC   END AS tier,
# MAGIC   COUNT(*) AS trip_count,
# MAGIC   ROUND(AVG(COALESCE(t.tip_amount, 0)), 2) AS avg_tip,
# MAGIC   SUM(t.base_fare_amount) AS total_base_fare
# MAGIC FROM rideshare_dev.processed.trip_enriched AS t
# MAGIC INNER JOIN rideshare_dev.processed.trip_driver_assignment AS d
# MAGIC   ON t.trip_id = d.trip_id
# MAGIC GROUP BY tier

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Filter groups with `HAVING`
# MAGIC
# MAGIC `WHERE` filters rows before grouping. `HAVING` filters groups after grouping.
# MAGIC
# MAGIC Keep only tiers with a total base fare above 500.
# MAGIC
# MAGIC Expect 2 rows. `other` is removed because its total is 308.68.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   CASE
# MAGIC     WHEN t.service_type = 'PREMIUM' THEN 'high'
# MAGIC     WHEN t.service_type IN ('STANDARD', 'XL') THEN 'standard'
# MAGIC     ELSE 'other'
# MAGIC   END AS tier,
# MAGIC   COUNT(*) AS trip_count,
# MAGIC   ROUND(AVG(COALESCE(t.tip_amount, 0)), 2) AS avg_tip,
# MAGIC   SUM(t.base_fare_amount) AS total_base_fare
# MAGIC FROM rideshare_dev.processed.trip_enriched AS t
# MAGIC INNER JOIN rideshare_dev.processed.trip_driver_assignment AS d
# MAGIC   ON t.trip_id = d.trip_id
# MAGIC GROUP BY tier
# MAGIC HAVING total_base_fare > 500

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Find trips with no driver using `NOT EXISTS`
# MAGIC
# MAGIC `NOT EXISTS` keeps a trip when the subquery finds no matching `trip_id` in `trip_driver_assignment`.
# MAGIC
# MAGIC Expect 6 rows: trips 101–106.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT t.trip_id
# MAGIC FROM rideshare_dev.processed.trip_enriched AS t
# MAGIC WHERE NOT EXISTS (
# MAGIC   SELECT 1
# MAGIC   FROM rideshare_dev.processed.trip_driver_assignment AS d
# MAGIC   WHERE d.trip_id = t.trip_id
# MAGIC )
# MAGIC ORDER BY t.trip_id

# COMMAND ----------

# MAGIC %md
# MAGIC `LEFT ANTI JOIN` returns the same result. Both keep rows from the left table that have no match in the right table.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - `CASE WHEN` and `COALESCE` add columns without changing the row count.
# MAGIC - After a join, qualify shared column names with a table alias, such as `t.service_type`.
# MAGIC - An `INNER JOIN` keeps only rows that match in both tables.
# MAGIC - `GROUP BY` returns one row per group.
# MAGIC - `WHERE` filters rows before grouping; `HAVING` filters groups after.
# MAGIC - `NOT EXISTS` finds rows with no match in another table.
# MAGIC
# MAGIC **Next:** `03 - SQL Pivot, Unpivot, and Sampling`
