# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Jobs, Stages, and Tasks
# MAGIC
# MAGIC `filter` and `upper` process data within the **existing partitions**.
# MAGIC `groupBy` requires a **shuffle**.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Differentiate narrow from wide transformations
# MAGIC - wide transformations divides Job into Stages

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach classic **all-purpose** compute and Access mode should be `dedicated`

# COMMAND ----------

spark.conf.set("spark.sql.adaptive.enabled", "false")  # noqa: F821
spark.conf.set("spark.sql.shuffle.partitions", "2")  # noqa: F821

# COMMAND ----------

from decimal import Decimal

from pyspark.sql import functions as F

rows = [
    (1001, "Midtown East", Decimal("12.50")),
    (1002, "chelsea", Decimal("8.75")),
    (1003, "williamsburg", Decimal("6.20")),
    (1004, "Chelsea", None),
    (1005, "Williamsburg", Decimal("11.25")),
    (1006, "midtown East", Decimal("9.10")),
]

schema_ddl = (
    "trip_id bigint, pickup_zone string, base_fare_amount decimal(10,2)"
)

trips = spark.createDataFrame(  # pyright: ignore[reportUndefinedVariable]  # noqa: F821
    rows,
    schema_ddl,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Narrow transformations - Stage 1
# MAGIC
# MAGIC Each task processes its input partition by applying this filter condition.
# MAGIC
# MAGIC This filter is a narrow transformation because each task can process its
# MAGIC partition independently, without moving data to another partition.

# COMMAND ----------

# Step 1: Remove rows where fare is missing
trips_filter = trips.filter(F.col("base_fare_amount").isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC The next transformation `upper` continues processing the data within the
# MAGIC same partitions.
# MAGIC
# MAGIC Both transformations process records within the existing partitions and
# MAGIC neither requires data to move between partitions.

# COMMAND ----------

# Step 2: Normalize pickup zone names to uppercase
trips_upper = trips_filter.withColumn("pickup_zone", F.upper("pickup_zone"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Wide transformations - Stage 2
# MAGIC
# MAGIC At this point, records for the same pickup zone may exist in different
# MAGIC partitions.
# MAGIC
# MAGIC To calculate revenue for each pickup zone, Spark must bring records with
# MAGIC the same key together
# MAGIC
# MAGIC This process requires data movement between partitions. This data movement
# MAGIC across the cluster is called a shuffle.

# COMMAND ----------

# Step 3: Aggregate total revenue by pickup zone
trip_summary = (
    trips_upper.groupBy("pickup_zone")
    .agg(F.sum("base_fare_amount").alias("total_revenue"))
)

# COMMAND ----------

trip_summary.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC In this notebook, we learned how transformations affect Spark partitions.
# MAGIC
# MAGIC - Spark divides input data into **partitions**, and each partition can be
# MAGIC   processed by a **task**.
# MAGIC - **Narrow transformations** such as `filter` and `upper` process data
# MAGIC   within the existing partitions without moving data between partitions.
# MAGIC - **Wide transformations** such as `groupBy` require related records from
# MAGIC   different partitions to be brought together.
# MAGIC - This movement of data between partitions is called a **shuffle**.
# MAGIC
# MAGIC **Next:** `05 - Common DataFrame Actions` — `first`, `take`, `toPandas`,
# MAGIC and driver memory. Writes wait for Module 5.
