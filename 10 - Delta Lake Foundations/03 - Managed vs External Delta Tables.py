# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Managed vs External Delta Tables
# MAGIC
# MAGIC RideEase stores the same four trips in a managed Delta table and an external Delta table. Compare who chooses each storage path, what `DROP TABLE` does to the files, and how to register the external table again.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Identify who chooses the storage location for a managed Delta table and for an external Delta table
# MAGIC - Show what happens to each table's data when you run `DROP TABLE`
# MAGIC - Register an external Delta table again using the files that remain
# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Build the four RideEase trips. Drop `fare_managed_lab` and `fare_external_lab` if they exist, and delete only the external lab folder `external-tables/fare_external_lab`.
# MAGIC
# MAGIC That reset does not delete the `el_rideshare_dev` root or any other shared path.

# COMMAND ----------

from decimal import Decimal

from pyspark.sql.types import (
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
)

managed_table = "rideshare_dev.processed.fare_managed_lab"
external_table = "rideshare_dev.processed.fare_external_lab"

# Course external location — not a Volume path.
external_location_url = (
    spark.sql("DESCRIBE EXTERNAL LOCATION el_rideshare_dev")
    .select("url")
    .first()["url"]
    .rstrip("/")
)
# Lab subfolder only. Reset deletes this folder, never the location root.
external_table_path = (
    f"{external_location_url}/external-tables/fare_external_lab"
)
if not external_table_path.startswith(
    f"{external_location_url}/external-tables/"
):
    raise ValueError(
        "Reset refused: delete target must stay under external-tables/"
    )

extract_schema = StructType(
    [
        StructField("trip_id", LongType(), False),
        StructField("service_type", StringType(), False),
        StructField("payment_method", StringType(), False),
        StructField("base_fare_amount", DecimalType(10, 2), False),
        StructField("tip_amount", DecimalType(10, 2), False),
    ]
)

trips_extract = spark.createDataFrame(
    [
        (1001, "STANDARD", "card", Decimal("20.00"), Decimal("3.00")),
        (1002, "SHARED", "cash", Decimal("15.00"), Decimal("0.00")),
        (1003, "PREMIUM", "card", Decimal("40.00"), Decimal("6.00")),
        (1004, "STANDARD", "wallet", Decimal("25.00"), Decimal("2.50")),
    ],
    schema=extract_schema,
)
trips_extract.createOrReplaceTempView("trips_extract")

# Reset: drop both lab names, then delete only the lab folder.
spark.sql(f"DROP TABLE IF EXISTS {managed_table}")
spark.sql(f"DROP TABLE IF EXISTS {external_table}")
dbutils.fs.rm(external_table_path, True)

print(f"managed_table = {managed_table}")
print(f"external_table = {external_table}")
print(f"external_table_path = {external_table_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create managed and external tables
# MAGIC
# MAGIC Both tables use the same Delta columns.
# MAGIC
# MAGIC Leave `LOCATION` off the managed table. Unity Catalog chooses its storage path.
# MAGIC
# MAGIC Set `LOCATION` on the external table to the lab folder from setup.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- No LOCATION: Unity Catalog chooses the path.
# MAGIC CREATE TABLE rideshare_dev.processed.fare_managed_lab (
# MAGIC   trip_id BIGINT,
# MAGIC   service_type STRING,
# MAGIC   payment_method STRING,
# MAGIC   base_fare_amount DECIMAL(10, 2),
# MAGIC   tip_amount DECIMAL(10, 2)
# MAGIC )
# MAGIC USING DELTA

# COMMAND ----------

# LOCATION is the only difference. Same columns as the managed table.
spark.sql(
    f"""
    CREATE TABLE {external_table} (
      trip_id BIGINT,
      service_type STRING,
      payment_method STRING,
      base_fare_amount DECIMAL(10, 2),
      tip_amount DECIMAL(10, 2)
    )
    USING DELTA
    LOCATION '{external_table_path}'
    """
)

print(f"managed rows = {spark.table(managed_table).count()} (expect 0)")
print(f"external rows = {spark.table(external_table).count()} (expect 0)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Insert the same four trips
# MAGIC
# MAGIC Insert those four trips into both tables.

# COMMAND ----------

spark.sql(f"INSERT INTO {managed_table} SELECT * FROM trips_extract")
spark.sql(f"INSERT INTO {external_table} SELECT * FROM trips_extract")

print(f"managed rows = {spark.table(managed_table).count()} (expect 4)")
print(f"external rows = {spark.table(external_table).count()} (expect 4)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compare table types and storage paths
# MAGIC
# MAGIC Check `table_type` and `storage_path`, then `format` and `location`.
# MAGIC
# MAGIC The managed path is one Unity Catalog chose. The external path is the lab folder from setup.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- MANAGED vs EXTERNAL, and the storage path for each name.
# MAGIC SELECT table_name, table_type, storage_path
# MAGIC FROM rideshare_dev.information_schema.tables
# MAGIC WHERE table_schema = 'processed'
# MAGIC   AND table_name IN ('fare_managed_lab', 'fare_external_lab')
# MAGIC ORDER BY table_name

# COMMAND ----------

# format and location for the same two tables.
display(spark.sql(f"DESCRIBE DETAIL {managed_table}"))
display(spark.sql(f"DESCRIBE DETAIL {external_table}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drop both tables
# MAGIC
# MAGIC `DROP TABLE` removes each name from Unity Catalog.
# MAGIC
# MAGIC The managed table's data is deleted with that name. The external table's files stay in the lab folder. List that folder before and after the drop.

# COMMAND ----------

# Lab folder while the external table still exists.
print("External lab folder before DROP:")
display(spark.sql(f"LIST '{external_table_path}'"))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Removes both catalog names. External files stay in the lab folder.
# MAGIC DROP TABLE rideshare_dev.processed.fare_managed_lab;
# MAGIC DROP TABLE rideshare_dev.processed.fare_external_lab

# COMMAND ----------

# Same folder after DROP. The files are still there.
print("External lab folder after DROP:")
display(spark.sql(f"LIST '{external_table_path}'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Re-register the external table
# MAGIC
# MAGIC The lab folder still has the Delta files. Create the external table again at that `LOCATION`, and omit the column list so Delta reads the schema from the files.

# COMMAND ----------

# New catalog name over the existing folder. No column list.
spark.sql(
    f"""
    CREATE TABLE {external_table}
    USING DELTA
    LOCATION '{external_table_path}'
    """
)

external_df = spark.table(external_table)
print(f"external rows = {external_df.count()} (expect 4)")
display(external_df.orderBy("trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - Unity Catalog chooses a managed table's storage path. `LOCATION` chooses an external table's path.
# MAGIC - `DROP TABLE` deletes the managed table's data. The external table's files stay in the lab folder.
# MAGIC - `CREATE TABLE ... LOCATION`, without a column list, registers that folder as the external table again.
# MAGIC
# MAGIC **Next:** `04 - Delta Time Travel and Restore`
