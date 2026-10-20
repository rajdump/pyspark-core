# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 07 - Running Totals and Window Frames
# MAGIC
# MAGIC In Notebook `06`, `Window.partitionBy()` calculated a single summary across an entire group, so the same total appeared on every row in that group.
# MAGIC
# MAGIC In this lesson, you will use `orderBy()` and `rowsBetween()` to control the **window frame**—the subset of rows in a partition included in each row's calculation—to compute running totals, first values, and last values.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Calculate a running total using `orderBy()` and `rowsBetween(Window.unboundedPreceding, Window.currentRow)`.
# MAGIC - Explain why `orderBy()` without `rowsBetween()` combines tied rows (`RANGE` vs `ROWS`).
# MAGIC - Retrieve the first and last values in each partition using `first_value()` and `last_value()`.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC This notebook uses the `trip_enriched` table created in Module 7 (Notebook `07`).
# MAGIC To keep every output small enough to inspect row by row, the examples filter to
# MAGIC **Brooklyn** and **Manhattan** trips on **`2026-03-01`** and **`2026-03-02`** (9 rows:
# MAGIC 2 in Brooklyn and 7 in Manhattan).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

trip_enriched = spark.table("rideshare_dev.processed.trip_enriched")  # noqa: F821

sample_trips = trip_enriched.filter(
    F.col("pickup_borough").isin("Brooklyn", "Manhattan")
    & F.col("trip_date").isin("2026-03-01", "2026-03-02")
)

sample_trips.select(
    "pickup_borough",
    "trip_date",
    "hour_of_day",
    "trip_id",
    "base_fare_amount",
).orderBy("pickup_borough", "trip_date", "hour_of_day", "trip_id").show(truncate=False)

print("Rows:", sample_trips.count())

# COMMAND ----------

partition_window = Window.partitionBy("pickup_borough")

running_totals = (
    sample_trips
    .withColumn(
        "borough_total_fare",
        F.round(F.sum("base_fare_amount").over(partition_window), 2)
    )
)

running_totals.select(
    "pickup_borough",
    "trip_date",
    "hour_of_day",
    "trip_id",
    "base_fare_amount",
    "borough_total_fare"
).orderBy("pickup_borough", "trip_date", "hour_of_day", "trip_id").show(truncate=False)

# COMMAND ----------

partition_window = Window.partitionBy("pickup_borough")

running_window = (
    Window.partitionBy("pickup_borough")
    .orderBy("trip_date", "hour_of_day", "trip_id")
)

running_totals = (
    sample_trips
    .withColumn(
        "borough_total_fare",
        F.round(F.sum("base_fare_amount").over(partition_window), 2),
    )
    .withColumn(
        "running_fare",
        F.round(F.sum("base_fare_amount").over(running_window), 2),
    )
)

running_totals.select(
    "pickup_borough",
    "trip_date",
    "hour_of_day",
    "trip_id",
    "base_fare_amount",
    "borough_total_fare",
    "running_fare",
).orderBy("pickup_borough", "trip_date", "hour_of_day", "trip_id").show(truncate=False)

# COMMAND ----------

partition_window = Window.partitionBy("pickup_borough")

running_window = (
    Window.partitionBy("pickup_borough")
    .orderBy("trip_date", "hour_of_day", "trip_id")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

running_totals = (
    sample_trips
    .withColumn(
        "borough_total_fare",
        F.round(F.sum("base_fare_amount").over(partition_window), 2),
    )
    .withColumn(
        "running_fare",
        F.round(F.sum("base_fare_amount").over(running_window), 2),
    )
)

running_totals.select(
    "pickup_borough",
    "trip_date",
    "hour_of_day",
    "trip_id",
    "base_fare_amount",
    "borough_total_fare",
    "running_fare",
).orderBy("pickup_borough", "trip_date", "hour_of_day", "trip_id").show(truncate=False)

# COMMAND ----------

partition_window = Window.partitionBy("pickup_borough")

running_window = (
    Window.partitionBy("pickup_borough")
    .orderBy("trip_date")
)

running_totals = (
    sample_trips
    .withColumn(
        "borough_total_fare",
        F.round(F.sum("base_fare_amount").over(partition_window), 2),
    )
    .withColumn(
        "running_fare",
        F.round(F.sum("base_fare_amount").over(running_window), 2),
    )
)

running_totals.select(
    "pickup_borough",
    "trip_date",
    "hour_of_day",
    "trip_id",
    "base_fare_amount",
    "borough_total_fare",
    "running_fare",
).orderBy("pickup_borough", "trip_date", "hour_of_day", "trip_id").show(truncate=False)

# COMMAND ----------

default_range_window = (
    Window.partitionBy("pickup_borough")
    .orderBy("trip_date")
)

explicit_rows_window = (
    Window.partitionBy("pickup_borough")
    .orderBy("trip_date", "hour_of_day", "trip_id")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

range_vs_rows = (
    sample_trips
    .withColumn(
        "running_fare_default_range",
        F.round(F.sum("base_fare_amount").over(default_range_window), 2),
    )
    .withColumn(
        "running_fare_rows",
        F.round(F.sum("base_fare_amount").over(explicit_rows_window), 2),
    )
)

range_vs_rows.select(
    "pickup_borough",
    "trip_date",
    "hour_of_day",
    "trip_id",
    "base_fare_amount",
    "running_fare_default_range",
    "running_fare_rows",
).orderBy("pickup_borough", "trip_date", "hour_of_day", "trip_id").show(truncate=False)

# COMMAND ----------

current_row_window = (
    Window.partitionBy("pickup_borough")
    .orderBy("trip_date", "hour_of_day", "trip_id")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

full_partition_window = (
    Window.partitionBy("pickup_borough")
    .orderBy("trip_date", "hour_of_day", "trip_id")
    .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
)

first_and_last = (
    sample_trips
    .withColumn("first_fare", F.first_value("base_fare_amount").over(current_row_window))
    .withColumn("last_fare_current_row", F.last_value("base_fare_amount").over(current_row_window))
    .withColumn(
        "last_fare_full_partition",
        F.last_value("base_fare_amount").over(full_partition_window),
    )
)

first_and_last.select(
    "pickup_borough",
    "trip_date",
    "hour_of_day",
    "trip_id",
    "base_fare_amount",
    "first_fare",
    "last_fare_current_row",
    "last_fare_full_partition",
).orderBy("pickup_borough", "trip_date", "hour_of_day", "trip_id").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Section 1 - Partition total vs running total
# MAGIC %md
# MAGIC ## 1. Compare a partition total with a running total
# MAGIC
# MAGIC **Question:** For each borough, what is the cumulative `base_fare_amount` after each trip?
# MAGIC
# MAGIC Compare two window specifications on the same `sum("base_fare_amount")` calculation:
# MAGIC
# MAGIC 1. **Partition total (`Window.partitionBy("pickup_borough")`):** Includes every row in the borough at once, so the full borough total repeats on every row.
# MAGIC 2. **Running total (`orderBy(...)` + `rowsBetween(Window.unboundedPreceding, Window.currentRow)`):** Orders the trips within each borough and sums from the **first row** (`Window.unboundedPreceding`) up to the **current row** (`Window.currentRow`).

# COMMAND ----------

partition_window = Window.partitionBy("pickup_borough")

running_window = (
    Window.partitionBy("pickup_borough")
    .orderBy("trip_date", "hour_of_day", "trip_id")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

running_totals = (
    sample_trips
    .withColumn(
        "borough_total_fare",
        F.round(F.sum("base_fare_amount").over(partition_window), 2),
    )
    .withColumn(
        "running_fare",
        F.round(F.sum("base_fare_amount").over(running_window), 2),
    )
)

running_totals.select(
    "pickup_borough",
    "trip_date",
    "hour_of_day",
    "trip_id",
    "base_fare_amount",
    "borough_total_fare",
    "running_fare",
).orderBy("pickup_borough", "trip_date", "hour_of_day", "trip_id").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC - **Brooklyn:** `borough_total_fare` is `148.25` on both rows, while `running_fare` grows from `55.65` to `148.25`.
# MAGIC - **Manhattan:** `borough_total_fare` is `256.22` on all 7 rows, while `running_fare` starts fresh at `15.09` and adds each trip's fare until reaching `256.22` on the final row.
# MAGIC
# MAGIC Equivalent SQL query for `running_fare`:
# MAGIC
# MAGIC ```sql
# MAGIC ROUND(
# MAGIC     SUM(base_fare_amount) OVER (
# MAGIC         PARTITION BY pickup_borough
# MAGIC         ORDER BY trip_date, hour_of_day, trip_id
# MAGIC         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
# MAGIC     ), 2
# MAGIC ) AS running_fare
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Section 2 - Default RANGE vs explicit ROWS
# MAGIC %md
# MAGIC ## 2. Why `rowsBetween()` matters when sort values tie
# MAGIC
# MAGIC **Question:** What happens if you order by `trip_date` without specifying `rowsBetween()`?
# MAGIC
# MAGIC When a window includes `orderBy()` but omits `rowsBetween()`, Spark uses a **`RANGE` frame** by default. A `RANGE` frame groups all rows with the same `orderBy()` value together, so every trip on the same date receives the full total for that date.
# MAGIC
# MAGIC Adding `.rowsBetween(Window.unboundedPreceding, Window.currentRow)` switches to a **`ROWS` frame**, which accumulates one physical row at a time.

# COMMAND ----------

default_range_window = (
    Window.partitionBy("pickup_borough")
    .orderBy("trip_date")
)

explicit_rows_window = (
    Window.partitionBy("pickup_borough")
    .orderBy("trip_date", "hour_of_day", "trip_id")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

range_vs_rows = (
    sample_trips
    .withColumn(
        "running_fare_default_range",
        F.round(F.sum("base_fare_amount").over(default_range_window), 2),
    )
    .withColumn(
        "running_fare_rows",
        F.round(F.sum("base_fare_amount").over(explicit_rows_window), 2),
    )
)

range_vs_rows.select(
    "pickup_borough",
    "trip_date",
    "hour_of_day",
    "trip_id",
    "base_fare_amount",
    "running_fare_default_range",
    "running_fare_rows",
).orderBy("pickup_borough", "trip_date", "hour_of_day", "trip_id").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Look at Manhattan's three trips on `2026-03-01` (`15.09`, `73.62`, and `6.49`):
# MAGIC
# MAGIC - **`running_fare_default_range`:** All three rows share `trip_date = 2026-03-01`, so every one of them shows `95.20` (`15.09 + 73.62 + 6.49`).
# MAGIC - **`running_fare_rows`:** Accumulates one row at a time (`15.09` → `88.71` → `95.20`).

# COMMAND ----------

# DBTITLE 1,Section 3 - First and last value in each group
# MAGIC %md
# MAGIC ## 3. Get the first and last value in each group
# MAGIC
# MAGIC **Question:** For each borough, what were the first trip's fare and the final trip's fare?
# MAGIC
# MAGIC - `first_value(column)` returns the value from the **first row** of the window frame.
# MAGIC - `last_value(column)` returns the value from the **last row** of the window frame.
# MAGIC
# MAGIC If the window frame stops at `Window.currentRow`, the "last row" visible to Spark is the current row itself! To read the final row of the entire partition, extend the frame end to `Window.unboundedFollowing`.

# COMMAND ----------

current_row_window = (
    Window.partitionBy("pickup_borough")
    .orderBy("trip_date", "hour_of_day", "trip_id")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

full_partition_window = (
    Window.partitionBy("pickup_borough")
    .orderBy("trip_date", "hour_of_day", "trip_id")
    .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
)

first_and_last = (
    sample_trips
    .withColumn("first_fare", F.first_value("base_fare_amount").over(current_row_window))
    .withColumn("last_fare_current_row", F.last_value("base_fare_amount").over(current_row_window))
    .withColumn(
        "last_fare_full_partition",
        F.last_value("base_fare_amount").over(full_partition_window),
    )
)

first_and_last.select(
    "pickup_borough",
    "trip_date",
    "hour_of_day",
    "trip_id",
    "base_fare_amount",
    "first_fare",
    "last_fare_current_row",
    "last_fare_full_partition",
).orderBy("pickup_borough", "trip_date", "hour_of_day", "trip_id").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC - **`first_fare`:** Shows the borough's first fare on every row (`55.65` for Brooklyn, `15.09` for Manhattan).
# MAGIC - **`last_fare_current_row`:** Because the frame ends at `Window.currentRow`, it simply repeats each row's own `base_fare_amount`.
# MAGIC - **`last_fare_full_partition`:** Because the frame extends to `Window.unboundedFollowing`, every row shows the borough's final trip fare (`92.60` for Brooklyn, `43.16` for Manhattan).

# COMMAND ----------

# DBTITLE 1,Key Takeaways
# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - A window with only `partitionBy()` calculates across all rows in the partition at once.
# MAGIC - Adding `orderBy()` and `rowsBetween(Window.unboundedPreceding, Window.currentRow)` calculates a running total from the first row through the current row.
# MAGIC - When `orderBy()` is used without `rowsBetween()`, Spark defaults to a `RANGE` frame that combines tied sort values; use `rowsBetween()` when you want row-by-row accumulation.
# MAGIC - `first_value()` reads the first row in the window frame; `last_value()` requires `rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)` to read the partition's final row.
# MAGIC
# MAGIC **Next:** `08 - Lag and Lead`