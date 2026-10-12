# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 - Sort-Merge Join vs Broadcast Hash Join
# MAGIC
# MAGIC Each trip contains numeric IDs for its pickup and dropoff locations. To get the corresponding zone names, we join the `trip` DataFrame with `zone_lookup` twice—once for pickup and once for dropoff.
# MAGIC
# MAGIC Module 6 notebooks 01–04 must have run so `curated/trip` exists.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Join the same lookup DataFrame twice using aliases.
# MAGIC - Resolve duplicate column names using alias-qualified `F.col()` and `.alias()`.
# MAGIC - Understand how broadcast joins work and when to use them.
# MAGIC - Identify Sort-Merge Join and Broadcast Hash Join operators in the physical plan.
# MAGIC - Verify that both join strategies produce the same results.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.

# COMMAND ----------

# MAGIC %md
# MAGIC - `trip` is the fact DataFrame, containing 106 rows, with one row per trip. Each trip has a `pickup_location_id` and a `dropoff_location_id`.
# MAGIC - `zone_lookup` is the **dimension** DataFrame: one row per zone (22 rows),
# MAGIC   with `borough_name` and `zone_name` for each `location_id`.

# COMMAND ----------

from pyspark.sql import functions as F

landing_root = "/Volumes/rideshare_dev/landing/source_files"
curated_root = "/Volumes/rideshare_dev/processed/output_files/curated"

zone_json_path = f"{landing_root}/zone_lookup/zone_lookup.json"
curated_trip_path = f"{curated_root}/trip"

zone_lookup_schema_ddl = """
location_id int,
borough_name string,
zone_name string,
service_zone string
"""

zone_lookup = (
    spark.read.format("json")  # noqa: F821
    .schema(zone_lookup_schema_ddl)
    .load(zone_json_path)
)

trip = spark.read.format("parquet").load(curated_trip_path)  # noqa: F821

# COMMAND ----------

zone_lookup.printSchema()

# COMMAND ----------

trip.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Repeated lookup without broadcast
# MAGIC
# MAGIC Spark can automatically choose a broadcast join when one side of the join is small enough, based on the configured broadcast threshold.
# MAGIC
# MAGIC So we first disable automatic broadcasting.

# COMMAND ----------

broadcast_threshold_str = spark.conf.get("spark.sql.autoBroadcastJoinThreshold"); 
broadcast_threshold = int(broadcast_threshold_str.rstrip('b'))

print("Broadcast threshold:", broadcast_threshold / (1024 * 1024), "MiB")

# COMMAND ----------

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")  
spark.conf.set("spark.databricks.adaptive.autoBroadcastJoinThreshold", "-1")

# COMMAND ----------

# MAGIC %md
# MAGIC `trip` contains two location columns: `pickup_location_id` and `dropoff_location_id`. Both reference `location_id` in `zone_lookup`.
# MAGIC
# MAGIC We join `zone_lookup` twice, using separate aliases:
# MAGIC - `pz` for pickup location details.
# MAGIC - `dz` for dropoff location details.
# MAGIC
# MAGIC Both are **left joins**, so all trips are retained even when a location ID has no matching record in `zone_lookup`.

# COMMAND ----------

t = trip.alias("t")
pz = zone_lookup.alias("pz")
dz = zone_lookup.alias("dz")

trip_with_zones = (
    t.join(pz, F.col("t.pickup_location_id") == F.col("pz.location_id"), "left")
    .join(dz, F.col("t.dropoff_location_id") == F.col("dz.location_id"), "left")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Clean up the columns
# MAGIC
# MAGIC Both lookups add the same four columns, so the result has duplicate names.

# COMMAND ----------

print(trip_with_zones.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC After joining `zone_lookup` twice, the columns `location_id`, `borough_name`, `zone_name`, and `service_zone ` appear twice—once for pickup and once for dropoff.

# COMMAND ----------

zone_columns = [
    F.col("t.trip_id"),
    F.col("t.service_type"),
    F.col("t.pickup_location_id"),
    F.col("pz.borough_name").alias("pickup_borough"),
    F.col("pz.zone_name").alias("pickup_zone"),
    F.col("t.dropoff_location_id"),
    F.col("dz.borough_name").alias("dropoff_borough"),
    F.col("dz.zone_name").alias("dropoff_zone"),
    F.col("t.trip_distance_miles"),
]

trip_zones = trip_with_zones.select(*zone_columns)

trip_zones.orderBy("trip_id").show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Repeated lookup with broadcast
# MAGIC
# MAGIC Broadcasting is an execution strategy, not a join type.  
# MAGIC
# MAGIC A **broadcast join** sends a full copy of the small DataFrame to every
# MAGIC executor. Each executor then joins its own part of the large DataFrame
# MAGIC locally, so the large side does not need to be shuffled for that join.
# MAGIC
# MAGIC `F.broadcast()` asks Spark to broadcast `zone_lookup`, even though automatic broadcasting is still off.

# COMMAND ----------

trip_with_zones_broadcast = (
    t.join(F.broadcast(pz), F.col("t.pickup_location_id") == F.col("pz.location_id"), "left")
    .join(F.broadcast(dz), F.col("t.dropoff_location_id") == F.col("dz.location_id"), "left")
)

# COMMAND ----------

trip_zones_broadcast = trip_with_zones_broadcast.select(*zone_columns)

trip_zones_broadcast.orderBy("trip_id").show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Restore the original broadcast threshold.

# COMMAND ----------

spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
spark.conf.unset("spark.databricks.adaptive.autoBroadcastJoinThreshold")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaway
# MAGIC
# MAGIC - Use aliases to join the same lookup DataFrame multiple times.
# MAGIC - Use alias-qualified `F.col()` and `.alias()` to resolve duplicate column names.
# MAGIC - A **Sort-Merge Join** shuffles and sorts data by the join keys, while a **Broadcast Hash Join** broadcasts the smaller DataFrame to avoid shuffling the larger side for the join.
# MAGIC - Use `F.broadcast()` to hint that Spark should broadcast a small lookup DataFrame.
# MAGIC - Compare the physical plans. Both strategies produce the same join results.
# MAGIC
# MAGIC **Next:** `04 - Semi Joins and Anti Joins`