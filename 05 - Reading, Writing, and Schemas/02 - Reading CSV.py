# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Reading CSV
# MAGIC
# MAGIC Read **`trip`** from landing with an explicit schema.
# MAGIC
# MAGIC `/Volumes/rideshare_dev/landing/source_files/trip/`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Read CSV with an explicit schema vs **`inferSchema`**
# MAGIC - Apply light reshape; write a practice output
# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Import PySpark helpers and set paths for the **`trip`** dataset.
# MAGIC
# MAGIC Course **`trip`** columns (from `docs/data/dataset-overview.md`):
# MAGIC **`trip_id`** (bigint), **`service_type`** (string),
# MAGIC **`pickup_location_id`** (int), **`dropoff_location_id`** (int),
# MAGIC **`trip_distance_miles`** (decimal(8,2)), **`request_to_pickup_mins`**
# MAGIC (int), **`ride_duration_mins`** (int),
# MAGIC **`driver_arrival_to_pickup_mins`** (int).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

landing_root = "/Volumes/rideshare_dev/landing/source_files"
trip_csv_path = f"{landing_root}/trip/trip.csv"
practice_root = "/Volumes/rideshare_dev/processed/output_files/practice"
practice_output_path = f"{practice_root}/trip_csv_roundtrip/"
malformed_demo_path = f"{practice_root}/malformed_csv_demo/"

print(f"trip_csv_path = {trip_csv_path}")
print(f"practice_output_path = {practice_output_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Source path
# MAGIC
# MAGIC **`trip/trip.csv`** was copied into the landing volume in Notebook 01.

# COMMAND ----------

display(dbutils.fs.ls(f"{landing_root}/trip"))

# COMMAND ----------

# MAGIC %md
# MAGIC You should see **`trip.csv`** and the full-size controlled-bad
# MAGIC **`bad_trip_data.csv`** variant in that folder. The path variable
# MAGIC **`trip_csv_path`** points specifically to **`trip.csv`** for the reads below.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Default CSV read
# MAGIC
# MAGIC Spark's CSV default is **`header=False`**: every row is treated as data and
# MAGIC columns get generic names (**`_c0`**, **`_c1`**, …). Only after you see that
# MAGIC behavior does **`header=True`** make sense.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2a. Without header
# MAGIC
# MAGIC Read **`trip.csv`** with no options — the first line of the file (the real
# MAGIC column names) is ingested as an ordinary data row.

# COMMAND ----------

trip_no_header = spark.read.csv(trip_csv_path)

print("Default read without header (generic column names):")
trip_no_header.printSchema()
trip_no_header.show(1, vertical=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2b. With **`header=True`** — two equivalent syntaxes
# MAGIC
# MAGIC Tell Spark the first row is column names. Still no schema inference — every
# MAGIC column stays **`string`**. Spark exposes two equivalent ways to read CSV:

# COMMAND ----------

trip_strings_shorthand = spark.read.option("header", True).csv(trip_csv_path)

trip_strings = (
    spark.read.format("csv").option("header", True).load(trip_csv_path)
)

print("Shorthand — .option(...).csv(path):")
trip_strings_shorthand.printSchema()

print("Generic — .format('csv').option(...).load(path):")
trip_strings.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Both forms read the same CSV. See the **Reading CSV** lesson for the
# MAGIC **`DataFrameReader`** chain. The remaining format notebooks use
# MAGIC **`format(...).load(...)`**.

# COMMAND ----------

print("Sample row from trip_strings:")
trip_strings.show(1, vertical=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Schema inference
# MAGIC
# MAGIC **`inferSchema=True`** asks Spark to scan the file and guess column types.
# MAGIC Convenient for exploration; less predictable in production. Use
# MAGIC **`.show(1, vertical=True)`** on wide tables so one sample row is easy to
# MAGIC read alongside **`printSchema()`**.

# COMMAND ----------

trip_inferred = (
    spark.read.format("csv")
    .option("header", True)
    .option("inferSchema", True)
    .load(trip_csv_path)
)

print("Inferred schema:")
trip_inferred.printSchema()
trip_inferred.show(1, vertical=True)

# COMMAND ----------

# MAGIC %md
# MAGIC Compare the inferred type of **`trip_distance_miles`** with the contract
# MAGIC type **`decimal(8,2)`** in the next section.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Explicit schema
# MAGIC
# MAGIC The production pattern: declare the contract up front and pass it to
# MAGIC **`.schema(...)`**. Module 2 introduced two equivalent forms — a **DDL
# MAGIC schema string** and a **`StructType`**. File reads accept either.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4a. DDL schema string
# MAGIC
# MAGIC A comma-separated list of **`column_name type`** pairs — the same style used
# MAGIC in **`createDataFrame(..., schema_ddl)`** back in Module 2.

# COMMAND ----------

trip_schema_ddl = """
trip_id bigint,
service_type string,
pickup_location_id int,
dropoff_location_id int,
trip_distance_miles decimal(8,2),
request_to_pickup_mins int,
ride_duration_mins int,
driver_arrival_to_pickup_mins int
"""

trip = (
    spark.read.format("csv")
    .option("header", True)
    .schema(trip_schema_ddl)
    .load(trip_csv_path)
)

print("Read with DDL schema:")
trip.printSchema()
trip.show(1, vertical=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4b. `StructType` schema
# MAGIC
# MAGIC **`StructType`** is the same contract expressed as Python objects — useful
# MAGIC when a schema is built or reused programmatically.

# COMMAND ----------

trip_schema = StructType(
    [
        StructField("trip_id", LongType(), False),
        StructField("service_type", StringType(), False),
        StructField("pickup_location_id", IntegerType(), False),
        StructField("dropoff_location_id", IntegerType(), False),
        StructField("trip_distance_miles", DecimalType(8, 2), False),
        StructField("request_to_pickup_mins", IntegerType(), False),
        StructField("ride_duration_mins", IntegerType(), False),
        StructField("driver_arrival_to_pickup_mins", IntegerType(), False),
    ]
)

trip_via_struct = (
    spark.read.format("csv")
    .option("header", True)
    .schema(trip_schema)
    .load(trip_csv_path)
)

print("Same file read with StructType (schemas should match):")
trip_via_struct.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Use **`trip`** (DDL read) for the rest of this notebook.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Schema validation
# MAGIC
# MAGIC After any read, confirm three things before downstream steps: Spark's schema,
# MAGIC column names, and a quick row sample. On small landing files, a row count is
# MAGIC cheap sanity check too.

# COMMAND ----------

print("Spark schema:")
trip.printSchema()

print(f"\nColumn names ({len(trip.columns)} columns):")
print(trip.columns)

print("\nSample row:")
trip.show(1, vertical=True)

row_count = trip.count()
print(f"\nRow count: {row_count} (expect 100 for the course trip file)")

# COMMAND ----------

# MAGIC %md
# MAGIC **`printSchema()`** and **`.columns`** inspect metadata on the driver — they
# MAGIC do not modify data, add steps to the logical plan, or trigger a Spark job.
# MAGIC **`count()`** is an action — it executes the read plan and scans the file.
# MAGIC In production jobs, row-count checks often catch empty files or partial loads
# MAGIC early.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Malformed records
# MAGIC
# MAGIC Do **not** edit the landed **`trip.csv`**. Write a tiny demo file under
# MAGIC **`practice/`** and compare **`FAILFAST`**, **`PERMISSIVE`**, and
# MAGIC **`DROPMALFORMED`**. Row 2 stores text in the decimal column, so every read
# MAGIC passes an explicit schema for Spark to parse against.

# COMMAND ----------

malformed_csv_path = f"{malformed_demo_path}bad_trips.csv"
malformed_schema = (
    "trip_id int, service_type string, trip_distance_miles decimal(8,2)"
)

dbutils.fs.mkdirs(malformed_demo_path)
dbutils.fs.put(
    malformed_csv_path,
    """trip_id,service_type,trip_distance_miles
1,Standard,5.54
2,Premium,not_a_distance
3,Standard,4.44
""",
    True,
)

print(f"Wrote demo file to {malformed_csv_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC **`not_a_distance`** cannot be parsed as **`decimal(8,2)`**. With
# MAGIC **`FAILFAST`**, the first action that reads row 2 throws an error.

# COMMAND ----------

try:
    (
        spark.read.format("csv")
        .option("header", True)
        .option("mode", "FAILFAST")
        .schema(malformed_schema)
        .load(malformed_csv_path)
        .show()
    )
except Exception as exc:
    print(f"FAILFAST stopped the read: {type(exc).__name__}")
    print(str(exc)[:400])

# COMMAND ----------

# MAGIC %md
# MAGIC **`PERMISSIVE`** is the default. It keeps row 2 and sets
# MAGIC **`trip_distance_miles`** to null. Add **`_corrupt_record`** to the schema
# MAGIC to see the original line.

# COMMAND ----------

permissive_schema = f"{malformed_schema}, _corrupt_record string"

(
    spark.read.format("csv")
    .option("header", True)
    .option("mode", "PERMISSIVE")
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .schema(permissive_schema)
    .load(malformed_csv_path)
    .show(truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC **`DROPMALFORMED`** drops row 2 and returns only the rows that parse.

# COMMAND ----------

(
    spark.read.format("csv")
    .option("header", True)
    .option("mode", "DROPMALFORMED")
    .schema(malformed_schema)
    .load(malformed_csv_path)
    .show(truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Light reshape
# MAGIC
# MAGIC Before writing, **`select`** a small column set for a downstream preview.
# MAGIC This module stops at light reshape — deeper transforms belong in Module 6.

# COMMAND ----------

trip_subset = trip.select(
    F.col("trip_id"),
    F.col("service_type"),
    F.col("pickup_location_id"),
    F.col("trip_distance_miles"),
)

trip_subset.show(3)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. CSV round trip
# MAGIC
# MAGIC Write the subset to **`practice/trip_csv_roundtrip/`**, then read it back.
# MAGIC CSV is still text on disk — Spark does **not** remember that
# MAGIC **`trip_distance_miles`** was a decimal.

# COMMAND ----------

trip_subset.write.format("csv").mode("overwrite").option("header", True).save(
    practice_output_path
)

# Shorthand equivalent:
# trip_subset.write.mode("overwrite").option("header", True).csv(practice_output_path)

print(f"Wrote CSV folder to {practice_output_path}")
display(dbutils.fs.ls(practice_output_path))

# COMMAND ----------

roundtrip_strings = (
    spark.read.format("csv").option("header", True).load(practice_output_path)
)

print("Re-read without a schema (types revert to string):")
roundtrip_strings.printSchema()
roundtrip_strings.show(1, vertical=True)

# COMMAND ----------

trip_subset_schema_ddl = (
    "trip_id bigint, service_type string, pickup_location_id int, "
    "trip_distance_miles decimal(8,2)"
)

roundtrip_typed = (
    spark.read.format("csv")
    .option("header", True)
    .schema(trip_subset_schema_ddl)
    .load(practice_output_path)
)

print("Re-read with explicit schema (types restored):")
roundtrip_typed.printSchema()
roundtrip_typed.show(1, vertical=True)

# COMMAND ----------

# MAGIC %md
# MAGIC We used **`.mode("overwrite")`** so re-running this cell replaces the prior
# MAGIC folder. Save modes in depth — append, error, ignore — are covered in
# MAGIC **07 - Write Patterns and Table Preview**. Parquet (next formats in this
# MAGIC module) preserves types without this round-trip loss.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - **Default CSV read** — without **`header`**, Spark uses **`_c0`**, **`_c1`**, …
# MAGIC   and treats every row as data; **`header=True`** uses the first row as
# MAGIC   column names (still all **`string`** types without a schema)
# MAGIC - **`inferSchema=True`** — Spark guesses types after an extra data pass;
# MAGIC   fine for exploration, risky for production contracts
# MAGIC - **Explicit schema (DDL or `StructType`)** — recommended production
# MAGIC   pattern; types apply at read time
# MAGIC - **Validation** — check **`printSchema()`**, column names, samples, and
# MAGIC   row counts before trusting a landing file
# MAGIC - **Malformed rows** — a value that cannot be parsed into its schema type,
# MAGIC   or a row with a different number of values than the schema:
# MAGIC   **`FAILFAST`** fails when an action reaches the row; **`PERMISSIVE`** keeps
# MAGIC   it with null and the original line in **`_corrupt_record`**;
# MAGIC   **`DROPMALFORMED`** drops it
# MAGIC - **CSV round trip** — writing CSV loses Spark types; re-apply a schema on
# MAGIC   read (Parquet avoids this — coming up next)
# MAGIC
# MAGIC **Next:** **03 - Reading JSON** — read **`zone_lookup`** (JSON Lines) from
# MAGIC the landing volume.
