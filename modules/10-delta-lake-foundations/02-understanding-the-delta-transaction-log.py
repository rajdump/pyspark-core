# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Understanding the Delta Transaction Log
# MAGIC
# MAGIC The Delta transaction log records changes made to a Delta table, such as inserts, updates, and deletes. It plays a key role in providing **ACID transactions**: each transaction is committed completely or not at all **(Atomicity)**, and readers see a consistent table state **(Isolation)**.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Explore the `_delta_log` folder and its numbered JSON log files.
# MAGIC - Identify the actions in a log file: `protocol`, `metaData`, `commitInfo`, `add`, and `remove`.
# MAGIC - Use `DESCRIBE HISTORY` to inspect key columns such as `version`, `timestamp`, `operation`, and `operationMetrics`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC Create a small trips dataset and reset `fare_log_delta/` so the notebook can be re-run

# COMMAND ----------

import json
from decimal import Decimal

from pyspark.sql import functions as F

delta_path = (
    "/Volumes/rideshare_dev/processed/output_files/practice/"
    "fare_log_delta/"
)
log_path = f"{delta_path}_delta_log"

extract_schema = """
trip_id bigint NOT NULL,
service_type string NOT NULL,
payment_method string NOT NULL,
base_fare_amount decimal(10,2) NOT NULL,
tip_amount decimal(10,2) NOT NULL
"""

trips_extract = spark.createDataFrame(
    [
        (1001, "STANDARD", "card", Decimal("20.00"), Decimal("3.00")),
        (1002, "SHARED", "cash", Decimal("15.00"), Decimal("0.00")),
        (1003, "PREMIUM", "card", Decimal("40.00"), Decimal("6.00")),
        (1004, "STANDARD", "wallet", Decimal("25.00"), Decimal("2.50")),
    ],
    schema=extract_schema,
)

dbutils.fs.rm(delta_path, True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Version 0 — 0 Rows (schema only)
# MAGIC
# MAGIC Create an empty DataFrame and ensure that `deletion vectors` are disabled. By default, `optimized writes` target a file size of 128 MB. With three small rows, you will end up with one file. 
# MAGIC
# MAGIC Next, list the contents of the folder along with the `_delta_log`.

# COMMAND ----------

(
    spark.createDataFrame([], extract_schema).write.format("delta")
    .mode("overwrite")
    .option("delta.enableDeletionVectors", "false")
    .option("delta.autoOptimize.optimizeWrite", "true")
    .save(delta_path)
)

print("Data files after creating empty dataframe")
display(dbutils.fs.ls(delta_path))

# COMMAND ----------

print("transaction log folder _delta_log v0")
display(dbutils.fs.ls(log_path))

# COMMAND ----------

v0_log = spark.read.json(f"{log_path}/00000000000000000000.json")
print("v0 columns:", v0_log.columns)
display(v0_log)

# COMMAND ----------

delta_now = spark.read.format("delta").load(delta_path)
print(f"delta rows = {delta_now.count()} (expect 0)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Version 1 — `add` trips 1001–1003
# MAGIC
# MAGIC Append records from **1001–1003**, Delta transaction log records this change by adding new JSON transaction log file.

# COMMAND ----------

trips_1001_to_1003 = trips_extract.filter(
    F.col("trip_id").isin(1001, 1002, 1003)
)

(
    trips_1001_to_1003.write.format("delta")
    .mode("append")
    .save(delta_path)
)


print("Data files after adding 3 Trip records")
display(dbutils.fs.ls(delta_path))

# COMMAND ----------

print("transaction log folder _delta_log v1")
display(dbutils.fs.ls(log_path))

# COMMAND ----------

v1_log = spark.read.json(f"{log_path}/00000000000000000001.json")
print("v1 columns:", v1_log.columns)
display(v1_log)

# COMMAND ----------

delta_now = spark.read.format("delta").load(delta_path)
display(delta_now.orderBy("trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Version 2 — `add` trip 1004
# MAGIC
# MAGIC - Append record **1004**, Delta transaction log records this change by adding new JSON transaction log file.

# COMMAND ----------

trip_1004 = trips_extract.filter(F.col("trip_id") == 1004)

(
    trip_1004.write.format("delta")
    .mode("append")
    .save(delta_path)
)

print("Data files after adding 1 Trip records")
display(dbutils.fs.ls(delta_path))

# COMMAND ----------

print("transaction log folder _delta_log v2")
display(dbutils.fs.ls(log_path))

# COMMAND ----------

v2_log = spark.read.json(f"{log_path}/00000000000000000002.json")
print("v2 columns:", v2_log.columns)
display(v2_log)

# COMMAND ----------

delta_now = spark.read.format("delta").load(delta_path)
display(delta_now.orderBy("trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Version 3 — `UPDATE` trip 1003 (`remove` + `add`)
# MAGIC
# MAGIC Delta cannot change a Parquet file in place. Instead, it writes a new data file with the corrected data, and the transaction log records two actions:
# MAGIC
# MAGIC - `remove` — The old data file is no longer part of the table.
# MAGIC - `add` — The new data file becomes part of the table.
# MAGIC
# MAGIC The old data file may remain in storage, but Delta no longer reads it as part of the current table version.

# COMMAND ----------

spark.sql(
    f"""
    UPDATE delta.`{delta_path}`
    SET tip_amount = 10.00
    WHERE trip_id = 1003
    """
)

print("Delta data files after UPDATE (leftover files may remain)")
display(dbutils.fs.ls(delta_path))


# COMMAND ----------

print("transaction log folder _delta_log v3")
display(dbutils.fs.ls(log_path))

# COMMAND ----------

v3_log = spark.read.json(f"{log_path}/00000000000000000003.json")
print("v3 columns:", v3_log.columns)
display(v3_log)

# COMMAND ----------

delta_now = spark.read.format("delta").load(delta_path)
display(delta_now.orderBy("trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Version 4 — `DELETE` trip 1002 (`remove` + `add`)
# MAGIC
# MAGIC Remove trip **1002** the same way.

# COMMAND ----------

spark.sql(
    f"""
    DELETE FROM delta.`{delta_path}`
    WHERE trip_id = 1002
    """
)


print("Data files after deleting a Trip records")
display(dbutils.fs.ls(delta_path))

# COMMAND ----------

print("transaction log folder _delta_log v4")
display(dbutils.fs.ls(log_path))

# COMMAND ----------

v4_log = spark.read.json(f"{log_path}/00000000000000000004.json")
print("v4 columns:", v4_log.columns)
display(v4_log)

# COMMAND ----------

delta_now = spark.read.format("delta").load(delta_path)
display(delta_now.orderBy("trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Replay `add` / `remove` vs `ls`
# MAGIC
# MAGIC A Delta table snapshot contains the data files that are currently active.
# MAGIC
# MAGIC * `add` — makes a data file part of the table.
# MAGIC * `remove` — removes a data file from the current table state.
# MAGIC * `ls` — shows the physical files that still exist in storage, including files Delta no longer uses.
# MAGIC
# MAGIC > **Warning:** Reading all Parquet files directly from the folder is not the same as reading the Delta table.
# MAGIC

# COMMAND ----------

snapshot_files = set()
commit_files = sorted(
    file_info.path
    for file_info in dbutils.fs.ls(log_path)
    if file_info.path.endswith(".json")
)

for commit_file in commit_files:
    file_name = commit_file.rsplit("/", 1)[-1]
    version = int(file_name.replace(".json", ""))
    actions = []
    for line in dbutils.fs.head(commit_file).splitlines():
        if not line.strip():
            continue
        action = json.loads(line)
        if "add" in action:
            snapshot_files.add(action["add"]["path"])
            actions.append("add")
        elif "remove" in action:
            snapshot_files.discard(action["remove"]["path"])
            actions.append("remove")
        elif "protocol" in action:
            actions.append("protocol")
        elif "metaData" in action:
            actions.append("metaData")
        elif "commitInfo" in action:
            actions.append("commitInfo")
    print(f"v{version} actions: {actions}")

print("current snapshot files from add/remove:")
for name in sorted(snapshot_files):
    print(f"  {name}")
print(f"snapshot file count = {len(snapshot_files)}")

parquet_on_disk = [
    file_info.name
    for file_info in dbutils.fs.ls(delta_path)
    if file_info.name.endswith(".parquet")
]
print(f"parquet files on disk = {len(parquet_on_disk)}")
print("ls of the folder (ignore .crc and _delta_log):")
display(dbutils.fs.ls(delta_path))

# COMMAND ----------

# MAGIC %md
# MAGIC Snapshot file count can be **smaller** than `.parquet` files on disk. A
# MAGIC Delta read still returns **3** rows.

# COMMAND ----------

# MAGIC %md
# MAGIC ## `DESCRIBE HISTORY`
# MAGIC
# MAGIC Stop here. Do not query a past version.

# COMMAND ----------

history = spark.sql(f"DESCRIBE HISTORY delta.`{delta_path}`")
display(history)

# COMMAND ----------

# MAGIC %md
# MAGIC You should see versions **0**–**4**. Time travel is notebook 04.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - Each commit creates one new log file and one new table version
# MAGIC - Appends record `add`. `UPDATE` and `DELETE` record `remove` + `add`
# MAGIC - Removed files stay on disk, but Delta no longer reads them
# MAGIC - `ls` shows every file. Delta reads only the active files
# MAGIC - `DESCRIBE HISTORY` shows every version, newest first
# MAGIC
# MAGIC **Next:** `03 - Managed vs External Delta Tables`