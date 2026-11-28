# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 06 - End-to-End SQL Pipeline
# MAGIC
# MAGIC Module 8 `08-aggregations-and-window-functions/11-build-kpi-tables` built three KPI tables with the DataFrame API. This notebook calculates the same three KPIs in Spark SQL, with the same formulas. It only runs the queries; it doesn't write any tables.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Rebuild the three Module 8 KPI calculations in Spark SQL.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Load the two managed tables created in Module 7, **07-joins-and-set-operations/07-build-unified-curated-tables**:
# MAGIC
# MAGIC - `rideshare_dev.processed.trip_enriched` — 106 rows, one row per trip.
# MAGIC - `rideshare_dev.processed.trip_driver_assignment` — 100 rows, one row per `driver_id`, `trip_id`.
# MAGIC
# MAGIC The next cell checks those source row counts.

# COMMAND ----------

trip_enriched = spark.table("rideshare_dev.processed.trip_enriched")  # noqa: F821
trip_driver_assignment = spark.table(  # noqa: F821
    "rideshare_dev.processed.trip_driver_assignment"
)

print(f"trip_enriched: {trip_enriched.count()} rows")  # expect 106
print(f"trip_driver_assignment: {trip_driver_assignment.count()} rows")  # expect 100

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. What does daily trip activity look like?
# MAGIC
# MAGIC Finance wants a daily summary of trips. For each day, calculate:
# MAGIC
# MAGIC - number of trips
# MAGIC - total base fare
# MAGIC - total tips
# MAGIC - total driver payout
# MAGIC - total distance
# MAGIC - average trip distance
# MAGIC - average ride duration
# MAGIC
# MAGIC Some trips have no `trip_date`. If we group them as-is, SQL puts them in a separate `NULL` group, which isn't a real day.
# MAGIC
# MAGIC So remove those trips first, then group the rest by `trip_date`.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1a — Keep dated trips
# MAGIC
# MAGIC Keep only rows where `trip_date` is not NULL.
# MAGIC
# MAGIC Expect 100 rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.trip_enriched
# MAGIC WHERE trip_date IS NOT NULL

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1b — Aggregate by day
# MAGIC
# MAGIC Use the same `WHERE` filter, then group by `trip_date` and calculate the daily measures. Sort by `trip_date` to see the days in calendar order.
# MAGIC
# MAGIC The data covers 14 days, so expect 14 rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   trip_date,
# MAGIC   COUNT(*) AS trip_count,
# MAGIC   SUM(base_fare_amount) AS total_base_fare,
# MAGIC   SUM(tip_amount) AS total_tip,
# MAGIC   SUM(driver_payout_amount) AS total_driver_payout,
# MAGIC   SUM(trip_distance_miles) AS total_distance_miles,
# MAGIC   ROUND(AVG(trip_distance_miles), 2) AS avg_distance_miles,
# MAGIC   ROUND(AVG(ride_duration_mins), 2) AS avg_ride_duration_mins
# MAGIC FROM rideshare_dev.processed.trip_enriched
# MAGIC WHERE trip_date IS NOT NULL
# MAGIC GROUP BY trip_date
# MAGIC ORDER BY trip_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Which pickup zones generate the most business?
# MAGIC
# MAGIC Operations wants to compare pickup zones. For each zone, calculate:
# MAGIC
# MAGIC - number of trips
# MAGIC - total base fare
# MAGIC - total tips
# MAGIC - tip percentage
# MAGIC - average trip distance
# MAGIC - average ride duration
# MAGIC
# MAGIC Tip percentage is calculated as total tips divided by total base fare, multiplied by 100. The calculation is performed only when the total base fare is greater than zero; otherwise, the result is `NULL`.
# MAGIC
# MAGIC All trips are included in the zone summary, even when some values are `NULL`.
# MAGIC
# MAGIC `COUNT(*)` counts every trip. `SUM()` and `AVG()` skip only the `NULL` values in the column they're calculating.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2a — Aggregate by pickup zone
# MAGIC
# MAGIC Group by `pickup_borough` and `pickup_zone`, and calculate the trip count, total base fare, and total tips. Each zone has one `pickup_location_id`, so `MAX(pickup_location_id)` returns that ID.
# MAGIC
# MAGIC There are 20 pickup zones, so expect 20 rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   pickup_borough,
# MAGIC   pickup_zone,
# MAGIC   MAX(pickup_location_id) AS pickup_location_id,
# MAGIC   COUNT(*) AS trip_count,
# MAGIC   SUM(base_fare_amount) AS total_base_fare,
# MAGIC   SUM(tip_amount) AS total_tip
# MAGIC FROM rideshare_dev.processed.trip_enriched
# MAGIC GROUP BY pickup_borough, pickup_zone
# MAGIC ORDER BY pickup_borough, pickup_zone

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2b — Add tip percentage and averages
# MAGIC
# MAGIC Keep the same grouping, and add `tip_percent_of_base` and the two averages. The `CASE` applies the greater-than-zero check.
# MAGIC
# MAGIC Expect the same 20 rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   pickup_borough,
# MAGIC   pickup_zone,
# MAGIC   MAX(pickup_location_id) AS pickup_location_id,
# MAGIC   COUNT(*) AS trip_count,
# MAGIC   SUM(base_fare_amount) AS total_base_fare,
# MAGIC   SUM(tip_amount) AS total_tip,
# MAGIC   CASE
# MAGIC     WHEN SUM(base_fare_amount) > 0
# MAGIC     THEN ROUND(100 * SUM(tip_amount) / SUM(base_fare_amount), 1)
# MAGIC   END AS tip_percent_of_base,
# MAGIC   ROUND(AVG(trip_distance_miles), 2) AS avg_distance_miles,
# MAGIC   ROUND(AVG(ride_duration_mins), 2) AS avg_ride_duration_mins
# MAGIC FROM rideshare_dev.processed.trip_enriched
# MAGIC GROUP BY pickup_borough, pickup_zone
# MAGIC ORDER BY pickup_borough, pickup_zone

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Which drivers cover the most distance?
# MAGIC
# MAGIC Fleet operations wants a productivity summary for each driver. For each driver, calculate:
# MAGIC
# MAGIC - number of trips
# MAGIC - total distance driven
# MAGIC - average ride duration
# MAGIC - service types handled
# MAGIC
# MAGIC `COLLECT_SET` gathers each driver's distinct service types into a list, and `SORT_ARRAY` puts them in alphabetical order.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3a — Aggregate by driver
# MAGIC
# MAGIC A CTE named `driver_agg` holds the per-driver totals, and the outer query selects from it. Each `driver_id` has one name, so `MAX(driver_name)` returns that name.
# MAGIC
# MAGIC There are 12 drivers, so expect 12 rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH driver_agg AS (
# MAGIC   SELECT
# MAGIC     driver_id,
# MAGIC     MAX(driver_name) AS driver_name,
# MAGIC     COUNT(*) AS trip_count,
# MAGIC     SUM(trip_distance_miles) AS total_distance_miles,
# MAGIC     ROUND(AVG(ride_duration_mins), 2) AS avg_ride_duration_mins,
# MAGIC     SORT_ARRAY(COLLECT_SET(service_type)) AS unique_service_types
# MAGIC   FROM rideshare_dev.processed.trip_driver_assignment
# MAGIC   GROUP BY driver_id
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM driver_agg
# MAGIC ORDER BY driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3b — Rank drivers by total distance
# MAGIC
# MAGIC Same CTE. The outer query ranks all drivers from highest to lowest total distance with `DENSE_RANK`. Drivers with the same total get the same rank.
# MAGIC
# MAGIC Sort by rank to see the drivers who covered the most distance first. Expect 12 rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH driver_agg AS (
# MAGIC   SELECT
# MAGIC     driver_id,
# MAGIC     MAX(driver_name) AS driver_name,
# MAGIC     COUNT(*) AS trip_count,
# MAGIC     SUM(trip_distance_miles) AS total_distance_miles,
# MAGIC     ROUND(AVG(ride_duration_mins), 2) AS avg_ride_duration_mins,
# MAGIC     SORT_ARRAY(COLLECT_SET(service_type)) AS unique_service_types
# MAGIC   FROM rideshare_dev.processed.trip_driver_assignment
# MAGIC   GROUP BY driver_id
# MAGIC )
# MAGIC SELECT
# MAGIC   driver_id,
# MAGIC   driver_name,
# MAGIC   trip_count,
# MAGIC   total_distance_miles,
# MAGIC   avg_ride_duration_mins,
# MAGIC   unique_service_types,
# MAGIC   DENSE_RANK() OVER (
# MAGIC     ORDER BY total_distance_miles DESC
# MAGIC   ) AS distance_dense_rank
# MAGIC FROM driver_agg
# MAGIC ORDER BY distance_dense_rank, driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC This notebook calculated the same three KPIs as Module 8 `08-aggregations-and-window-functions/11-build-kpi-tables`, in Spark SQL:
# MAGIC
# MAGIC | Module 8 table | Answers | Rows |
# MAGIC |---|---|---:|
# MAGIC | `kpi_daily_trip_summary` | What does daily trip activity look like? | 14 days |
# MAGIC | `kpi_zone_performance` | Which pickup zones generate the most business? | 20 zones |
# MAGIC | `kpi_driver_productivity` | Which drivers cover the most distance? | 12 drivers |
# MAGIC
# MAGIC The formulas match Module 8. Module 8 saved each result with `saveAsTable()`; this notebook only runs the queries.
# MAGIC
# MAGIC **Next:** Module 10 — Delta Lake Foundations (`10-delta-lake-foundations/01-parquet-rewrite-vs-delta-update`)
