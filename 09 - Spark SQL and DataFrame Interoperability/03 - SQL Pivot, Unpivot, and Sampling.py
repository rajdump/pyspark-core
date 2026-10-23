# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 - SQL Pivot, Unpivot, and Sampling
# MAGIC
# MAGIC Use Spark SQL to reshape trip counts between rows and columns, then sample trip records.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Turn service types into columns with `PIVOT`.
# MAGIC - Replace missing counts with `COALESCE`.
# MAGIC - Turn service type columns back into rows with `UNPIVOT`.
# MAGIC - Sample rows with `TABLESAMPLE`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Use `trip_enriched`, which contains **106 trips**, to count trips by pickup borough and service type.

# COMMAND ----------

trip_enriched = spark.table("rideshare_dev.processed.trip_enriched")  # noqa: F821

print(f"trip_enriched: {trip_enriched.count()} rows")  # expect 106

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Count trips by borough and service type
# MAGIC
# MAGIC Count trips for each existing combination of `pickup_borough` and `service_type`.
# MAGIC
# MAGIC `GROUP BY` returns **18 rows**. Combinations with no trips are absent from the result.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   pickup_borough,
# MAGIC   service_type,
# MAGIC   COUNT(*) AS trip_count
# MAGIC FROM rideshare_dev.processed.trip_enriched
# MAGIC GROUP BY pickup_borough, service_type
# MAGIC ORDER BY pickup_borough, service_type

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Turn service types into columns with `PIVOT`
# MAGIC
# MAGIC Use `PIVOT` to put the five service types into separate columns and count trips for each borough.
# MAGIC
# MAGIC The result has **5 rows, one per borough**. When a borough has no trips for a listed service type, its count is `NULL`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM (
# MAGIC   SELECT pickup_borough, service_type, trip_id
# MAGIC   FROM rideshare_dev.processed.trip_enriched
# MAGIC )
# MAGIC PIVOT (
# MAGIC   COUNT(trip_id)
# MAGIC   FOR service_type IN (
# MAGIC     'STANDARD',
# MAGIC     'PREMIUM',
# MAGIC     'XL',
# MAGIC     'SHARED',
# MAGIC     'UNKNOWN'
# MAGIC   )
# MAGIC )
# MAGIC ORDER BY pickup_borough

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Replace missing counts with `0`
# MAGIC
# MAGIC Use `COALESCE()` to show `0` instead of `NULL` for service types with no trips in a borough.
# MAGIC
# MAGIC The first SQL cell creates a temporary view named `borough_service_wide`. The next cell queries that view to display the updated counts. The view is available in the current Spark session.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW borough_service_wide AS
# MAGIC SELECT
# MAGIC   pickup_borough,
# MAGIC   COALESCE(STANDARD, 0) AS STANDARD,
# MAGIC   COALESCE(PREMIUM, 0) AS PREMIUM,
# MAGIC   COALESCE(XL, 0) AS XL,
# MAGIC   COALESCE(SHARED, 0) AS SHARED,
# MAGIC   COALESCE(UNKNOWN, 0) AS UNKNOWN
# MAGIC FROM (
# MAGIC   SELECT *
# MAGIC   FROM (
# MAGIC     SELECT pickup_borough, service_type, trip_id
# MAGIC     FROM rideshare_dev.processed.trip_enriched
# MAGIC   )
# MAGIC   PIVOT (
# MAGIC     COUNT(trip_id)
# MAGIC     FOR service_type IN (
# MAGIC       'STANDARD',
# MAGIC       'PREMIUM',
# MAGIC       'XL',
# MAGIC       'SHARED',
# MAGIC       'UNKNOWN'
# MAGIC     )
# MAGIC   )
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM borough_service_wide
# MAGIC ORDER BY pickup_borough

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Turn service type columns back into rows with `UNPIVOT`
# MAGIC
# MAGIC `UNPIVOT` converts the five service type columns into two columns: `service_type` and `trip_count`.
# MAGIC
# MAGIC The result has **25 rows** (5 boroughs × 5 service types), including combinations with a count of `0`. By default, `UNPIVOT` excludes `NULL` values; replacing them with `0` in Step 3 keeps those combinations in the result.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM borough_service_wide
# MAGIC UNPIVOT (
# MAGIC   trip_count FOR service_type IN (
# MAGIC     STANDARD,
# MAGIC     PREMIUM,
# MAGIC     XL,
# MAGIC     SHARED,
# MAGIC     UNKNOWN
# MAGIC   )
# MAGIC )
# MAGIC ORDER BY pickup_borough, service_type

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Take a random sample with `TABLESAMPLE`
# MAGIC
# MAGIC `TABLESAMPLE (25 PERCENT)` returns roughly 25% of the trips, so expect about 25 rows. Without a seed, each run can return a different sample.
# MAGIC
# MAGIC Add `REPEATABLE (seed)` to get the same sample on each run while the table is unchanged.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.trip_enriched TABLESAMPLE (25 PERCENT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - SQL `PIVOT` has no `GROUP BY`. It groups by every column the inner query selects except the pivot column and the aggregated column, so select only the columns you need. PySpark defines the grouping column with `.groupBy()`.
# MAGIC - SQL `COALESCE` and PySpark `.fillna(0)` can replace missing pivot counts with `0`.
# MAGIC - SQL `UNPIVOT` excludes `NULL` values by default, while PySpark `.unpivot()` keeps them. Use `UNPIVOT INCLUDE NULLS` to keep them in SQL.
# MAGIC - SQL `TABLESAMPLE (25 PERCENT)` and PySpark `.sample(fraction=0.25)` both sample approximately 25% of the rows. Use `REPEATABLE (42)` in SQL or `seed=42` in PySpark for repeatability.
# MAGIC
# MAGIC
# MAGIC **Next:** `04 - SQL Windows and QUALIFY`