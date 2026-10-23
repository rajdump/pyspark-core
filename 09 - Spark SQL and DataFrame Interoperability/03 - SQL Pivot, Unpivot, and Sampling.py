# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - SQL Pivot, Unpivot, and Sampling
# MAGIC
# MAGIC Reshape trip counts between rows and columns with SQL, and take a random sample of a table.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Turn row values into columns with `PIVOT`.
# MAGIC - Replace missing pivot values with `0`.
# MAGIC - Turn columns back into rows with `UNPIVOT`.
# MAGIC - Take a random sample with `TABLESAMPLE`.
# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Load `rideshare_dev.processed.trip_enriched`. Expect 106 rows.
# MAGIC
# MAGIC This notebook counts trips by `pickup_borough` and `service_type`.

# COMMAND ----------

trip_enriched = spark.table("rideshare_dev.processed.trip_enriched")  # noqa: F821

print(f"trip_enriched: {trip_enriched.count()} rows")  # expect 106

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Count trips by borough and service type
# MAGIC
# MAGIC `GROUP BY` returns one row for each borough and service type pair that has at least one trip. A pair with no trips doesn't appear at all.
# MAGIC
# MAGIC For example, the Bronx has `STANDARD`, `XL`, and `SHARED` trips but no `PREMIUM` or `UNKNOWN` trips, so it appears in only three rows:
# MAGIC
# MAGIC | pickup_borough | service_type | trip_count |
# MAGIC |---|---|---:|
# MAGIC | Bronx | SHARED | 1 |
# MAGIC | Bronx | STANDARD | 6 |
# MAGIC | Bronx | XL | 3 |
# MAGIC
# MAGIC Expect 18 rows.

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
# MAGIC `PIVOT` returns one row per borough and one column for each `service_type` listed in `IN (...)`. Each cell holds the trip count for that borough and service type.
# MAGIC
# MAGIC Every pair now has a cell. A pair with no trips gets NULL:
# MAGIC
# MAGIC | pickup_borough | STANDARD | PREMIUM | XL | SHARED | UNKNOWN |
# MAGIC |---|---:|---:|---:|---:|---:|
# MAGIC | Bronx | 6 | NULL | 3 | 1 | NULL |
# MAGIC
# MAGIC Expect 5 rows, one per borough, with `pickup_borough` and 5 service type columns.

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
# MAGIC ## 3. Replace NULL with `0` and save the result as a temp view
# MAGIC
# MAGIC Wrap each service type column in `COALESCE(..., 0)` so a pair with no trips shows `0` instead of NULL.
# MAGIC
# MAGIC `CREATE OR REPLACE TEMP VIEW` saves the result as `borough_service_wide`, so later cells can query it by name. The view exists only for the current session.
# MAGIC
# MAGIC The first cell creates the view. The second cell queries it:
# MAGIC
# MAGIC | pickup_borough | STANDARD | PREMIUM | XL | SHARED | UNKNOWN |
# MAGIC |---|---:|---:|---:|---:|---:|
# MAGIC | Bronx | 6 | 0 | 3 | 1 | 0 |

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
# MAGIC ## 4. Turn columns back into rows with `UNPIVOT`
# MAGIC
# MAGIC `UNPIVOT` turns the five service type columns back into rows. Each row has a `service_type` and its `trip_count`.
# MAGIC
# MAGIC The Bronx now has five rows, including the two service types with no trips:
# MAGIC
# MAGIC | pickup_borough | service_type | trip_count |
# MAGIC |---|---|---:|
# MAGIC | Bronx | PREMIUM | 0 |
# MAGIC | Bronx | SHARED | 1 |
# MAGIC | Bronx | STANDARD | 6 |
# MAGIC | Bronx | UNKNOWN | 0 |
# MAGIC | Bronx | XL | 3 |
# MAGIC
# MAGIC Expect 25 rows: 5 boroughs × 5 service types. Step 1 returned 18 rows because pairs with no trips were missing.
# MAGIC
# MAGIC This is why Step 3 replaces NULL with `0`. `UNPIVOT` skips NULL cells by default, so unpivoting the Step 2 result would return 18 rows again.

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
# MAGIC `TABLESAMPLE (25 PERCENT)` returns a random sample of about 25% of the rows. The percentage is approximate, so the row count isn't exactly a quarter of 106.
# MAGIC
# MAGIC Expect roughly 25 rows. The exact count and the rows themselves change each time you run the cell.
# MAGIC
# MAGIC To get the same rows on every run, add `REPEATABLE (seed)` after `TABLESAMPLE (...)`. In PySpark, pass a seed to `.sample()`, as in Module 8 `10 - Sampling`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.trip_enriched TABLESAMPLE (25 PERCENT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC How a borough and service type pair with no trips appears at each step:
# MAGIC
# MAGIC | Step | Pair with no trips |
# MAGIC |---|---|
# MAGIC | `GROUP BY` | No row |
# MAGIC | `PIVOT` | NULL cell |
# MAGIC | `COALESCE` | `0` |
# MAGIC | `UNPIVOT` | Row with `trip_count` of `0` |
# MAGIC
# MAGIC - `UNPIVOT` skips NULL cells by default, so replace NULL with `0` first if you want every pair as a row.
# MAGIC - A temp view stores a result under a name that later `%sql` cells can query.
# MAGIC - `TABLESAMPLE` returns an approximate random sample. Add `REPEATABLE (seed)` to get the same rows each run.
# MAGIC
# MAGIC **Next:** `04 - SQL Windows and QUALIFY`
