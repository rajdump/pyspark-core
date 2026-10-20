# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 06 - Window Functions Fundamentals
# MAGIC
# MAGIC Both `groupBy().agg()` and window functions can calculate summaries such as trip counts, total trip distance, and average trip distance. The difference is in how they return the results.
# MAGIC
# MAGIC - `groupBy().agg()` groups rows and returns one summary row per group.
# MAGIC - Window functions calculate summaries for a group of related rows while keeping every individual row. For example, each trip retains its own distance and also shows the total and average trip distance for its driver.
# MAGIC
# MAGIC In this lesson, you’ll compare the two approaches, then use window functions to rank trips within each driver and select the top trips per driver.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Compare `groupBy().agg()` with window aggregations.
# MAGIC - Use `row_number()`, `rank()`, and `dense_rank()` to rank rows within each group.
# MAGIC - Filter ranked rows to select the top rows from each group.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC This notebook uses the `trip_driver_assignment` table created in Module 7
# MAGIC (Notebook `07`). Each row represents one driver-trip assignment: 100 assignments
# MAGIC across 12 drivers.
# MAGIC
# MAGIC The examples use drivers **D001** and **D010** only: 17 assignments. D010 has two
# MAGIC trips with the same distance, which the ranking section needs.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

trip_driver_assignment = spark.table("rideshare_dev.processed.trip_driver_assignment")  # noqa: F821

D001_D010 = trip_driver_assignment.filter(F.col("driver_id").isin("D001", "D010"))

D001_D010.select(
    "driver_id",
    "trip_id",
    "trip_distance_miles",
).orderBy("driver_id", "trip_id").show(truncate=False)

print("Rows:", D001_D010.count())

# COMMAND ----------

# DBTITLE 1,Section 1 - groupBy versus window aggregations
# MAGIC %md
# MAGIC ## 1. Compare `groupBy().agg()` and window functions
# MAGIC
# MAGIC **Question:** How many trips did each driver take, and what were their total and
# MAGIC average trip distances?
# MAGIC
# MAGIC Both approaches below use the same three calculations: `count()`, `sum()`, and
# MAGIC `avg()`. Only the shape of the result changes.
# MAGIC
# MAGIC ### Using `groupBy().agg()`

# COMMAND ----------

driver_summary = D001_D010.groupBy("driver_id").agg(
    F.count("*").alias("driver_trip_count"),
    F.sum("trip_distance_miles").alias("driver_total_distance"),
    F.round(F.avg("trip_distance_miles"), 2).alias("driver_avg_distance"),
)

driver_summary.orderBy("driver_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC The 17 input rows become **2 rows**, one per driver. The individual trips are no
# MAGIC longer visible.
# MAGIC
# MAGIC - D001 took 9 trips, with a total distance of 78.50 miles and an average of 8.72 miles.
# MAGIC - D010 took 8 trips, with a total distance of 69.55 miles and an average of 8.69 miles.
# MAGIC
# MAGIC ### Using window functions
# MAGIC
# MAGIC A window aggregation has two parts:
# MAGIC
# MAGIC 1. Aggregate function: Defines what to calculate, such as `count()`, `sum()`, or `avg()`.
# MAGIC 2. Window specification: Defines which rows are included in the calculation.
# MAGIC
# MAGIC ```
# MAGIC driver_window = Window.partitionBy("driver_id")
# MAGIC F.sum("trip_distance_miles").over(driver_window)
# MAGIC ```
# MAGIC
# MAGIC - `Window.partitionBy("driver_id")` defines one window partition per driver. Each contains all rows with the same `driver_id`, without combining them.
# MAGIC - `.over(driver_window)` tells Spark to calculate the sum using the rows belonging to each trip's driver.
# MAGIC
# MAGIC The window aggregation adds 78.50 miles to each of D001's 9 rows and 69.55 miles to each of D010's 8 rows. Each trip keeps its own distance.

# COMMAND ----------

driver_window = Window.partitionBy("driver_id")

driver_metrics = (
    D001_D010
    .withColumn("driver_trip_count", F.count("*").over(driver_window))
    .withColumn("driver_total_distance", F.sum("trip_distance_miles").over(driver_window))
    .withColumn(
        "driver_avg_distance",
        F.round(F.avg("trip_distance_miles").over(driver_window), 2),
    )
)

driver_metrics.select(
    "driver_id",
    "trip_id",
    "trip_distance_miles",
    "driver_trip_count",
    "driver_total_distance",
    "driver_avg_distance",
).orderBy("driver_id", "trip_id").show(truncate=False)

print("driver_metrics rows:", driver_metrics.count())

# COMMAND ----------

# MAGIC %md
# MAGIC The result still has **17 rows**.
# MAGIC
# MAGIC - D001 still appears in **9 rows**. Each row keeps its own `trip_distance_miles` and shows 9 trips, 78.50 total miles, and 8.72 miles per trip on average.
# MAGIC - D010 still appears in **8 rows**, with 8 trips, 69.55 total miles, and 8.69 miles per trip on average.
# MAGIC
# MAGIC | | `groupBy().agg()` | Window aggregations |
# MAGIC |---|---|---|
# MAGIC | Output rows | 2 | 17 |
# MAGIC | D001 rows | 1 | 9 |
# MAGIC | D010 rows | 1 | 8 |
# MAGIC | Aggregate values | Once per driver | Repeated on each of the driver's rows |
# MAGIC | Grain | One row per driver | One row per trip assignment |
# MAGIC
# MAGIC `groupBy().agg()` changes the grain from one row per trip assignment to one row per
# MAGIC driver. Window aggregations preserve the original grain while adding driver-level
# MAGIC values to each row.
# MAGIC
# MAGIC The window aggregation is equivalent to this SQL query:
# MAGIC
# MAGIC ```sql
# MAGIC SELECT
# MAGIC     driver_id,
# MAGIC     trip_id,
# MAGIC     trip_distance_miles,
# MAGIC     COUNT(*) OVER (
# MAGIC         PARTITION BY driver_id
# MAGIC     ) AS driver_trip_count,
# MAGIC     SUM(trip_distance_miles) OVER (
# MAGIC         PARTITION BY driver_id
# MAGIC     ) AS driver_total_distance,
# MAGIC     ROUND(
# MAGIC         AVG(trip_distance_miles) OVER (
# MAGIC             PARTITION BY driver_id
# MAGIC         ), 2
# MAGIC     ) AS driver_avg_distance
# MAGIC FROM rideshare_dev.processed.trip_driver_assignment
# MAGIC WHERE driver_id IN ('D001', 'D010');
# MAGIC ```
# MAGIC
# MAGIC `OVER (PARTITION BY driver_id)` in SQL corresponds to `Window.partitionBy("driver_id")`
# MAGIC used with `.over()` in PySpark.

# COMMAND ----------

# DBTITLE 1,Section 2 - Rank trips within each driver
# MAGIC %md
# MAGIC ## 2. Rank trips within each driver
# MAGIC
# MAGIC **Question:** How does each trip rank by distance among the driver's trips?
# MAGIC
# MAGIC Ranking needs an order within each partition. Add `orderBy()` to the window
# MAGIC specification: `partitionBy("driver_id")` keeps each driver's trips together, and
# MAGIC `orderBy()` sorts those trips from the longest distance to the shortest. Ranking
# MAGIC functions raise an error on a window without `orderBy()`.
# MAGIC
# MAGIC | Function | When distances tie |
# MAGIC |---|---|
# MAGIC | `row_number()` | Gives each row a unique sequential number |
# MAGIC | `rank()` | Gives tied rows the same rank, then leaves a gap |
# MAGIC | `dense_rank()` | Gives tied rows the same rank, with no gap |
# MAGIC
# MAGIC When trips have the same distance, `row_number()` needs an additional ordering
# MAGIC column to produce repeatable results. We use `trip_id` to break ties. For `rank()`
# MAGIC and `dense_rank()`, we order only by distance so trips with equal distances receive
# MAGIC the same rank. Adding `trip_id` to those windows would remove the ties.
# MAGIC
# MAGIC Aggregate windows without `orderBy()` calculate a value across the entire partition.
# MAGIC Adding `orderBy()` changes the default window frame and can produce running
# MAGIC aggregates instead. We keep aggregate and ranking windows separate. Window frames are
# MAGIC covered in Notebook 07.

# COMMAND ----------

distance_rank_window = Window.partitionBy("driver_id").orderBy(
    F.col("trip_distance_miles").desc()
)

distance_row_number_window = Window.partitionBy("driver_id").orderBy(
    F.col("trip_distance_miles").desc(),
    F.col("trip_id").asc(),
)

ranked_trips = (
    D001_D010
    .withColumn("distance_row_number", F.row_number().over(distance_row_number_window))
    .withColumn("distance_rank", F.rank().over(distance_rank_window))
    .withColumn("distance_dense_rank", F.dense_rank().over(distance_rank_window))
)

ranked_trips.select(
    "driver_id",
    "trip_id",
    "trip_distance_miles",
    "distance_row_number",
    "distance_rank",
    "distance_dense_rank",
).orderBy("driver_id", "distance_row_number").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC D001 has no tied distances, so `row_number()`, `rank()`, and `dense_rank()` match on every D001 row.
# MAGIC
# MAGIC D010's trips 22 and 79 both have **8.81 miles**:
# MAGIC
# MAGIC - `rank()` and `dense_rank()` give both trips **4**.
# MAGIC - `row_number()` gives trip 22 **4** and trip 79 **5**.
# MAGIC - The next trip, at 7.65 miles, gets `rank()` **6** because two rows share rank 4,
# MAGIC   but `dense_rank()` **5** because it leaves no gap.
# MAGIC
# MAGIC In SQL, the `row_number()` ranking is written as:
# MAGIC
# MAGIC ```sql
# MAGIC ROW_NUMBER() OVER (
# MAGIC     PARTITION BY driver_id
# MAGIC     ORDER BY trip_distance_miles DESC, trip_id
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC `PARTITION BY` and `ORDER BY` correspond to `partitionBy()` and `orderBy()` in the
# MAGIC PySpark window specification.

# COMMAND ----------

# DBTITLE 1,Section 3 - Keep the top rows per driver
# MAGIC %md
# MAGIC ## 3. Keep the top rows per driver
# MAGIC
# MAGIC **Question:** What are the two longest trips for each driver?
# MAGIC
# MAGIC Ranking keeps every row. Filtering on the ranking column selects the top rows from
# MAGIC each group without changing what an individual row represents.

# COMMAND ----------

top_two_per_driver = ranked_trips.filter(F.col("distance_row_number") <= 2)

top_two_per_driver.orderBy("driver_id", "distance_row_number").select(
    "driver_id",
    "trip_id",
    "trip_distance_miles",
    "distance_row_number",
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Both drivers have at least two trips, so selecting the top two trips per driver
# MAGIC returns 4 rows.
# MAGIC
# MAGIC - D001: trip 8 (12.75 miles) and trip 81 (12.31 miles).
# MAGIC - D010: trip 64 (13.99 miles) and trip 69 (12.90 miles).
# MAGIC
# MAGIC `08 - Top-N per Group and Sampling` covers Top-N selection in more detail.

# COMMAND ----------

# DBTITLE 1,Key Takeaways
# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - `groupBy().agg()` returns one row per group. A window aggregation adds the group
# MAGIC   value to every row and keeps the original grain.
# MAGIC - `Window.partitionBy()` defines the related rows, and `.over()` applies a function to
# MAGIC   them.
# MAGIC - `row_number()` assigns a unique number. `rank()` gives tied rows the same rank,
# MAGIC   then skips positions (4, 4, 6). `dense_rank()` gives tied rows the same rank
# MAGIC   with no gap.
# MAGIC - Filtering ranked rows keeps the top rows in each group. Each result row still
# MAGIC   represents one driver-trip assignment.
# MAGIC
# MAGIC **Next:** `07 - Running Totals and Lag and Lead`
