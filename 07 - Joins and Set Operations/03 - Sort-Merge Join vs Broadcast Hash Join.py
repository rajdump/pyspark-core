# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 - Sort-Merge Join vs Broadcast Hash Join
# MAGIC
# MAGIC Each trip stores its pickup and dropoff locations as numeric IDs. To show
# MAGIC zone names, join the trip data to the zone lookup twice. Run the joins
# MAGIC first as a sort-merge join, then as a broadcast hash join, and compare
# MAGIC the plans and the results.
# MAGIC Module 6 notebooks 01–04 must have run so `curated/trip` exists.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Join the same lookup DataFrame twice using aliases.
# MAGIC - Resolve duplicate column names with alias-qualified `F.col()` and `.alias()`.
# MAGIC - Explain what a broadcast join is and when it helps.
# MAGIC - Identify shuffle-based and broadcast-based joins in a physical plan.
# MAGIC - Confirm that a broadcast join returns the same data as a shuffle-based join.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup
# MAGIC
# MAGIC - `trip` is the **fact** DataFrame: one row per trip (106 rows), with
# MAGIC   `pickup_location_id` and `dropoff_location_id`.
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
# MAGIC To compare join strategies, we first disable automatic broadcasting by setting `spark.sql.autoBroadcastJoinThreshold` to `-1`. This allows us to examine a shuffle-based join plan without Spark automatically selecting a broadcast join.

# COMMAND ----------

broadcast_threshold_str = spark.conf.get("spark.sql.autoBroadcastJoinThreshold"); broadcast_threshold = int(broadcast_threshold_str.rstrip('b'))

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
# MAGIC `location_id`, `borough_name`, `zone_name`, and `service_zone` each appear
# MAGIC twice. `.select("zone_name")` would fail as ambiguous. Select each column
# MAGIC through its alias and give it a name that says what it means.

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
# MAGIC A **broadcast join** sends a full copy of the small DataFrame to every
# MAGIC executor. Each executor then joins its own part of the large DataFrame
# MAGIC locally, so the large side does not need to be shuffled for that join.
# MAGIC This helps when one side is small, like the 22-row `zone_lookup`.
# MAGIC
# MAGIC Broadcasting is an execution strategy, not a join type. The joins below
# MAGIC are still the same two left joins. `F.broadcast()` asks Spark to broadcast
# MAGIC `zone_lookup`, even though automatic broadcasting is still off.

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
# MAGIC ### Reading the plan
# MAGIC
# MAGIC - **`BroadcastExchange`**: Spark collects `zone_lookup` and sends a copy to
# MAGIC   every executor.
# MAGIC - **`BroadcastHashJoin`**: each executor joins its `trip` rows to the
# MAGIC   broadcast copy.
# MAGIC
# MAGIC On Photon, look for `PhotonBroadcastHashJoin` and a Photon broadcast
# MAGIC exchange instead.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Compare the results and the plans
# MAGIC
# MAGIC | | Without broadcast | With `F.broadcast()` |
# MAGIC |---|---|---|
# MAGIC | Join operator | `SortMergeJoin` | `BroadcastHashJoin` |
# MAGIC | `trip` (large side) | Shuffled by the join key | Stays where it is |
# MAGIC | `zone_lookup` (small side) | Shuffled by the join key | Copied to every executor |
# MAGIC
# MAGIC `F.broadcast()` changes how Spark runs the join, not what it returns.
# MAGIC Apply the same column cleanup and compare the rows. `trip_id` is unique,
# MAGIC so sorting by it makes the comparison independent of row order.

# COMMAND ----------

trip_zones_broadcast = trip_with_zones_broadcast.select(*zone_columns)

rows_without_broadcast = trip_zones.orderBy("trip_id").collect()
rows_with_broadcast = trip_zones_broadcast.orderBy("trip_id").collect()
same_rows = rows_without_broadcast == rows_with_broadcast

print("Rows without broadcast:", len(rows_without_broadcast))
print("Rows with broadcast:", len(rows_with_broadcast))
print("Same data:", same_rows)

# COMMAND ----------

# MAGIC %md
# MAGIC Restore the original broadcast threshold.

# COMMAND ----------

spark.conf.set(  # noqa: F821
    "spark.sql.autoBroadcastJoinThreshold", original_broadcast_threshold
)

print("Threshold restored:", spark.conf.get("spark.sql.autoBroadcastJoinThreshold"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaway
# MAGIC
# MAGIC - Join a lookup DataFrame more than once by giving each copy its own alias.
# MAGIC - Select through the aliases and rename at once, so no duplicate column
# MAGIC   names reach later steps.
# MAGIC - Broadcast a small lookup DataFrame with `F.broadcast()`, and confirm
# MAGIC   `BroadcastHashJoin` in the plan.
# MAGIC - Broadcasting changes the execution strategy, not the result.
# MAGIC
# MAGIC **Next:** `04 - Semi Joins and Anti Joins`