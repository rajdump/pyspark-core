# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Managed vs External Delta Tables
# MAGIC Delta tables can be created as managed or external tables. Both table types are registered in Unity Catalog and can be queried using catalog.schema.table.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Create a managed table and an external table, and compare where their data is stored.
# MAGIC - Explain what `DROP TABLE` does to each type of table.
# MAGIC - Re-register an external table over its existing data files.
# MAGIC - Compare `DESCRIBE TABLE`, `DESCRIBE EXTENDED`, and `DESCRIBE DETAIL` on that external table.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Prepare four trips and reset both lab tables.
# MAGIC
# MAGIC The reset also deletes the dedicated external lab folder.

# COMMAND ----------

from decimal import Decimal

managed_table = "rideshare_dev.processed.fare_managed_lab"
external_table = "rideshare_dev.processed.fare_external_lab"

external_location_url = (
    spark.sql("DESCRIBE EXTERNAL LOCATION el_rideshare_dev")
    .select("url")
    .first()["url"]
    .rstrip("/")
)
external_table_path = f"{external_location_url}/external-tables/fare_external_lab"

table_columns = """
trip_id BIGINT,
service_type STRING,
payment_method STRING,
base_fare_amount DECIMAL(10, 2),
tip_amount DECIMAL(10, 2)
"""

trips_extract = spark.createDataFrame(
    [
        (1001, "STANDARD", "card", Decimal("20.00"), Decimal("3.00")),
        (1002, "SHARED", "cash", Decimal("15.00"), Decimal("0.00")),
        (1003, "PREMIUM", "card", Decimal("40.00"), Decimal("6.00")),
        (1004, "STANDARD", "wallet", Decimal("25.00"), Decimal("2.50")),
    ],
    schema=table_columns,
)
trips_extract.createOrReplaceTempView("trips_extract")

# Reset
spark.sql(f"DROP TABLE IF EXISTS {managed_table}")
spark.sql(f"DROP TABLE IF EXISTS {external_table}")
dbutils.fs.rm(external_table_path, True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create managed and external tables
# MAGIC
# MAGIC Create two Delta tables with the same schema:
# MAGIC
# MAGIC - Managed table: Unity Catalog chooses the storage location.
# MAGIC - External table: we set the storage location with `LOCATION`

# COMMAND ----------

spark.sql(f"CREATE TABLE {managed_table} ({table_columns}) USING DELTA")

spark.sql(
    f"""
    CREATE TABLE {external_table} ({table_columns})
    USING DELTA
    LOCATION '{external_table_path}'
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Insert the same four trips
# MAGIC
# MAGIC Insert four trips into each table and display them.

# COMMAND ----------

spark.sql(f"INSERT INTO {managed_table} SELECT * FROM trips_extract")
spark.sql(f"INSERT INTO {external_table} SELECT * FROM trips_extract")

# COMMAND ----------

display(spark.table(managed_table).orderBy("trip_id"))


# COMMAND ----------

display(spark.table(external_table).orderBy("trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compare table types and storage paths
# MAGIC
# MAGIC Use Unity Catalog metadata to compare `table_type` and `storage_path`.

# COMMAND ----------

display(
    spark.sql(
        """
        SELECT table_name, table_type, storage_path
        FROM rideshare_dev.information_schema.tables
        WHERE table_schema = 'processed'
          AND table_name IN ('fare_managed_lab', 'fare_external_lab')
        ORDER BY table_name
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drop both tables
# MAGIC
# MAGIC List the external table’s files before and after `DROP TABLE`, and check Unity Catalog for both tables.
# MAGIC
# MAGIC After the drop, neither table is registered, but the external table’s files remain.

# COMMAND ----------

print("External path before DROP TABLE:")
display(spark.sql(f"LIST '{external_table_path}'"))

# COMMAND ----------

spark.sql(f"DROP TABLE {managed_table}")
spark.sql(f"DROP TABLE {external_table}")

# COMMAND ----------

display(
    spark.sql(
        """
        SELECT table_name, table_type, storage_path
        FROM rideshare_dev.information_schema.tables
        WHERE table_schema = 'processed'
          AND table_name IN ('fare_managed_lab', 'fare_external_lab')
        ORDER BY table_name
        """
    )
)

# COMMAND ----------

print("External path after DROP TABLE:")
display(spark.sql(f"LIST '{external_table_path}'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Re-register the external table
# MAGIC
# MAGIC Create the external table again using the same storage path, without specifying columns.
# MAGIC
# MAGIC Delta uses the existing schema recorded in `_delta_log`.

# COMMAND ----------

spark.sql(
    f"""
    CREATE TABLE {external_table}
    USING DELTA
    LOCATION '{external_table_path}'
    """
)

display(spark.table(external_table).orderBy("trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Describe the external table
# MAGIC
# MAGIC `fare_external_lab` is registered again. These three commands describe that same table. Each result has a different shape.

# COMMAND ----------

# One row per column: col_name, data_type, comment
display(spark.sql(f"DESCRIBE TABLE {external_table}"))

# COMMAND ----------

# Same column list, then Detailed Table Information.
# Type is EXTERNAL, Provider is delta, and Location is the external path.
display(spark.sql(f"DESCRIBE EXTENDED {external_table}"))

# COMMAND ----------

# One row for the latest snapshot: location, numFiles, and sizeInBytes.
# properties lists only settings that were set.
display(spark.sql(f"DESCRIBE DETAIL {external_table}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - Managed tables use a storage location selected by Unity Catalog.
# MAGIC - External tables use a storage location specified with `LOCATION`.
# MAGIC - Dropping a managed table marks its data for deletion. Dropping an external table leaves its files in place.
# MAGIC - An external Delta table can be registered again over its existing data.
# MAGIC - `DESCRIBE TABLE` lists columns. `DESCRIBE EXTENDED` adds catalog details. `DESCRIBE DETAIL` returns the current Delta snapshot.
# MAGIC
# MAGIC **Next:** `04 - Delta Time Travel and Restore`