# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Reading CSV
# MAGIC
# MAGIC Read **`trip`** dataset from `/Volumes/rideshare_dev/landing/source_files/trip/`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Read CSV with an explicit schema vs **`inferSchema`**
# MAGIC - Apply light reshape; write a practice output

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Attach **all-purpose compute**.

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
# MAGIC **`trip/trip.csv` and `bad_trip_data.csv`** dataset's was copied into the landing volume in Notebook 01.

# COMMAND ----------

display(dbutils.fs.ls(f"{landing_root}/trip"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. CSV header
# MAGIC
# MAGIC ### 2a. Without header
# MAGIC
# MAGIC Read `trip.csv` without any CSV options set. 
# MAGIC
# MAGIC Since `header=True` is not specified, Spark considers the first line as a data row rather than using it as column names.

# COMMAND ----------

trip_no_header = spark.read.csv(trip_csv_path)
trip_no_header.show(3)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2b. With **`header=True`**
# MAGIC
# MAGIC Tell Spark to use the first row as column names. But still schema inference is off, every column remains **`string`**.

# COMMAND ----------

trip_strings = (
    spark.read.format("csv").option("header", True).load(trip_csv_path)
)

trip_strings.printSchema()
trip_strings.show(3)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Another way to read CSV

# COMMAND ----------

trip_strings_shorthand = spark.read.option("header", True).csv(trip_csv_path)

trip_strings_shorthand.show(3)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Schema inference
# MAGIC
# MAGIC `inferSchema=True` asks Spark to inspect the CSV values and determine the column types.
# MAGIC
# MAGIC It is useful for exploration, but when the expected schema is already known, an explicit schema gives you more control.

# COMMAND ----------

trip_inferred = (
    spark.read.format("csv")
    .option("header", True)
    .option("inferSchema", True)
    .load(trip_csv_path)
)

trip_inferred.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Compare Spark's inferred type for **`trip_distance_miles`** with the expected type **`decimal(8,2)`** in the next section.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Explicit schema
# MAGIC
# MAGIC For a known schema, define the column names and types up front and pass the schema to **`.schema(...)`**.
# MAGIC
# MAGIC As introduced in Module 2, you can provide the schema as either a **DDL string** or a **StructType**.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5a. DDL schema string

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

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5b. `StructType` schema

# COMMAND ----------

trip_schema = StructType(
    [
        StructField("trip_id", LongType()),
        StructField("service_type", StringType()),
        StructField("pickup_location_id", IntegerType()),
        StructField("dropoff_location_id", IntegerType()),
        StructField("trip_distance_miles", DecimalType(8, 2)),
        StructField("request_to_pickup_mins", IntegerType()),
        StructField("ride_duration_mins", IntegerType()),
        StructField("driver_arrival_to_pickup_mins", IntegerType()),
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
# MAGIC ## 6. Malformed records
# MAGIC
# MAGIC A **malformed record** is a row that does not fit the schema — for example,
# MAGIC text in a number column. The read option **`mode`** decides what Spark does
# MAGIC with it: **`FAILFAST`**, **`PERMISSIVE`** (default), or **`DROPMALFORMED`**.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6a. Create a demo file
# MAGIC
# MAGIC The course **`trip.csv`** is clean, so write a small 3-row file under
# MAGIC **`practice/`**. Row 2 has **`not_a_distance`** in
# MAGIC **`trip_distance_miles`**, which the schema declares as **`decimal(8,2)`**.
# MAGIC Every read below passes this schema — without one, every column is a
# MAGIC string and nothing would be malformed.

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
# MAGIC ### 6b. `FAILFAST` — stop on the first bad row
# MAGIC
# MAGIC The read fails as soon as an action reaches row 2. Use it when bad input
# MAGIC must stop the pipeline.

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
# MAGIC ### 6c. `PERMISSIVE` — keep the row, null the bad value
# MAGIC
# MAGIC The default mode. Row 2 is kept with **`trip_distance_miles`** set to null.
# MAGIC Add a **`_corrupt_record`** string column to the schema to capture the
# MAGIC original line for inspection.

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
# MAGIC ### 6d. `DROPMALFORMED` — drop the bad row
# MAGIC
# MAGIC Row 2 is removed; only rows 1 and 3 are returned. The drop is silent — no
# MAGIC error, no record of what was lost.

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
# MAGIC **07 - Write Patterns and Table Preview**. Parquet preserves types without
# MAGIC this round-trip loss — see **04 - Reading Parquet**.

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
# MAGIC - **Malformed rows** — a value that cannot be parsed into its schema type,
# MAGIC   or a row with a different number of values than the schema:
# MAGIC   **`FAILFAST`** fails when an action reaches the row; **`PERMISSIVE`** keeps
# MAGIC   it with null and the original line in **`_corrupt_record`**;
# MAGIC   **`DROPMALFORMED`** drops it
# MAGIC - **CSV round trip** — writing CSV loses Spark types; re-apply a schema on
# MAGIC   read (Parquet avoids this — see **04 - Reading Parquet**)
# MAGIC
# MAGIC **Next:** **03 - Reading JSON** — read **`zone_lookup`** (JSON Lines) from
# MAGIC the landing volume.