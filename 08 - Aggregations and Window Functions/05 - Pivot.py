# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Pivot
# MAGIC
# MAGIC In earlier lessons, you used `groupBy()` to calculate summaries for each group.
# MAGIC
# MAGIC Suppose you want to compare trip counts across pickup boroughs and service
# MAGIC types. Using `groupBy()`, each borough and service type combination appears
# MAGIC in a separate row.
# MAGIC
# MAGIC In this lesson, you'll use `pivot()` to display service types as separate
# MAGIC columns, making it easier to compare their trip counts across boroughs.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Group by two columns to calculate trip counts for each combination.
# MAGIC - Use `pivot()` to turn service types into columns.
# MAGIC - Understand when pivoting is useful and when it should be avoided.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.
# MAGIC
# MAGIC This notebook uses `rideshare_dev.processed.trip_enriched`, created in
# MAGIC Module 07. Each row represents one trip, and the table contains 106 trips.

# COMMAND ----------

from pyspark.sql import functions as F

trip_enriched_table = "rideshare_dev.processed.trip_enriched"
trip_enriched = spark.table(trip_enriched_table)  # noqa: F821

# COMMAND ----------

# DBTITLE 1,Section 1 - Count trips by borough and service type
# MAGIC %md
# MAGIC ## 1. Count trips by borough and service type
# MAGIC
# MAGIC **Question:** How many trips does each pickup borough have for each
# MAGIC service type?
# MAGIC
# MAGIC `groupBy("pickup_borough", "service_type")` groups trips by both columns.
# MAGIC Each group contains trips with the same pickup borough and service type.
# MAGIC
# MAGIC `count("trip_id")` calculates the number of trips in each group.

# COMMAND ----------

trips_by_borough_service = (
    trip_enriched.groupBy("pickup_borough", "service_type")
    .agg(F.count("trip_id").alias("trip_count"))
)

trips_by_borough_service.orderBy("pickup_borough", "service_type").show(50)

# COMMAND ----------

# MAGIC %md
# MAGIC The result contains **18 borough–service type combinations**. Manhattan
# MAGIC appears in five rows because it has trips in all five service types.
# MAGIC
# MAGIC These counts are correct, but comparing service types across boroughs
# MAGIC requires looking at multiple rows.

# COMMAND ----------

# DBTITLE 1,Section 2 - Turn service types into columns
# MAGIC %md
# MAGIC ## 2. Turn service types into columns with `pivot()`
# MAGIC
# MAGIC **Question:** Can we display each borough on one row, with separate columns
# MAGIC for each service type?
# MAGIC
# MAGIC `pivot()` changes the layout of grouped results by converting values from
# MAGIC one column into separate output columns.
# MAGIC
# MAGIC In this example, each pickup borough becomes one row, each service type
# MAGIC becomes a column, and `count("trip_id")` calculates the trip counts.
# MAGIC
# MAGIC We pass the service types explicitly to control which columns appear and
# MAGIC their order.

# COMMAND ----------

service_types = ["STANDARD", "PREMIUM", "XL", "SHARED", "UNKNOWN"]

trips_by_borough_wide = (
    trip_enriched.groupBy("pickup_borough")
    .pivot("service_type", service_types)
    .agg(F.count("trip_id"))
)

trips_by_borough_wide.orderBy("pickup_borough").show()

# COMMAND ----------

# MAGIC %md
# MAGIC The result now has **one row per pickup borough**, with separate columns
# MAGIC for each service type.
# MAGIC
# MAGIC Manhattan has 22 STANDARD trips, 10 PREMIUM, 3 XL, 8 SHARED, and 1 UNKNOWN.
# MAGIC
# MAGIC These are the same counts calculated in Section 1, but arranged into
# MAGIC columns instead of separate rows.
# MAGIC
# MAGIC The Bronx has no PREMIUM trips, so its PREMIUM value is `NULL`.

# COMMAND ----------

# DBTITLE 1,Section 3 - When not to use pivot
# MAGIC %md
# MAGIC ## 3. When not to use `pivot()`
# MAGIC
# MAGIC Each distinct pivot value can become a separate output column. If the pivot
# MAGIC column contains many distinct values, the result can become very wide.
# MAGIC
# MAGIC Let's compare the number of distinct service types and trip IDs.

# COMMAND ----------

print("service_type distinct:", trip_enriched.select("service_type").distinct().count())
print("trip_id distinct:", trip_enriched.select("trip_id").distinct().count())

# COMMAND ----------

# MAGIC %md
# MAGIC `service_type` has **5 distinct values**, while `trip_id` has **106**.
# MAGIC
# MAGIC Pivoting by service type creates five service-type columns, but pivoting by
# MAGIC trip ID could create 106 columns.
# MAGIC
# MAGIC Choose pivot columns with a small, meaningful set of values.

# COMMAND ----------

# DBTITLE 1,Key Takeaways
# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - `groupBy()` with multiple columns groups rows by their combinations.
# MAGIC - `pivot()` converts category values into output columns.
# MAGIC - `agg()` calculates values for each grouped and pivoted combination.
# MAGIC - Use explicit pivot values to control the output columns, and avoid
# MAGIC   pivoting columns with too many distinct values.
# MAGIC
# MAGIC **Next:** `06 - Window Functions Fundamentals`
