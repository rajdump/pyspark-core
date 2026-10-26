# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Delta Time Travel and Restore
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Inspect the version history of a Delta table.
# MAGIC - Query an earlier version of a Delta table by version number or timestamp.
# MAGIC - Restore a Delta table to an earlier version.
# MAGIC - Explain what limits how far back you can time travel.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Create a managed Delta table and prepare four trips. The table is recreated on every run, so its history starts clean.

# COMMAND ----------

from decimal import Decimal

lab_table = "rideshare_dev.processed.fare_timetravel_lab"

# Small source dataset used to create a controlled Delta history
trips_extract = spark.createDataFrame(
    [
        (1001, "STANDARD", "card", Decimal("20.00"), Decimal("3.00")),
        (1002, "SHARED", "cash", Decimal("15.00"), Decimal("0.00")),
        (1003, "PREMIUM", "card", Decimal("40.00"), Decimal("6.00")),
        (1004, "STANDARD", "wallet", Decimal("25.00"), Decimal("2.50")),
    ],
    "trip_id LONG, service_type STRING, payment_method STRING, "
    "base_fare_amount DECIMAL(10, 2), tip_amount DECIMAL(10, 2)",
)
# SQL statements below read from this temporary view
trips_extract.createOrReplaceTempView("trips_extract")

# COMMAND ----------

# Recreate the lab table so every run starts with a clean history.
# This CREATE TABLE is version 0.
spark.sql(f"DROP TABLE IF EXISTS {lab_table}")
spark.sql(
    f"""
    CREATE TABLE {lab_table} (
      trip_id BIGINT,
      service_type STRING,
      payment_method STRING,
      base_fare_amount DECIMAL(10, 2),
      tip_amount DECIMAL(10, 2)
    )
    USING DELTA
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build table history
# MAGIC
# MAGIC `CREATE TABLE` in Setup created version 0. The next four operations create versions 1–4.

# COMMAND ----------

# First data version: trips 1001–1003
spark.sql(
    f"""
    INSERT INTO {lab_table}
    SELECT * FROM trips_extract
    WHERE trip_id <= 1003
    """
)

# COMMAND ----------

# Add trip 1004 — table state immediately before the update
spark.sql(
    f"""
    INSERT INTO {lab_table}
    SELECT * FROM trips_extract
    WHERE trip_id = 1004
    """
)
display(spark.table(lab_table).orderBy("trip_id"))

# COMMAND ----------

# Correct the tip for trip 1003
spark.sql(
    f"""
    UPDATE {lab_table}
    SET tip_amount = 10.00
    WHERE trip_id = 1003
    """
)
display(spark.table(lab_table).orderBy("trip_id"))

# COMMAND ----------

# Simulate an accidental delete of trip 1002
spark.sql(
    f"""
    DELETE FROM {lab_table}
    WHERE trip_id = 1002
    """
)
display(spark.table(lab_table).orderBy("trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Explore history with `DESCRIBE HISTORY`
# MAGIC
# MAGIC `DESCRIBE HISTORY` lets you inspect the versions recorded for a Delta table.
# MAGIC
# MAGIC For this lesson, focus on:
# MAGIC
# MAGIC * **`version`** — identifies the table version
# MAGIC * **`timestamp`** — when the version was created
# MAGIC * **`operation`** — the type of operation that created the version
# MAGIC
# MAGIC Ignore the other columns for now.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, timestamp, operation FROM (DESCRIBE HISTORY rideshare_dev.processed.fare_timetravel_lab)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Time travel by version
# MAGIC
# MAGIC Time travel lets you **read** an earlier version of a Delta table without changing its current state.

# COMMAND ----------

# Table as it looked at version 2 (before the tip update)
before_update = spark.sql(
    f"""
    SELECT *
    FROM {lab_table}
    VERSION AS OF 2
    """
)
display(before_update.orderBy("trip_id"))

# Current table — time travel does not change it
current = spark.table(lab_table)
display(current.orderBy("trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Time travel by timestamp
# MAGIC
# MAGIC If you don't know the version number, you can use the time when the table was last correct.
# MAGIC
# MAGIC Here we take version 3's commit time from `DESCRIBE HISTORY` and read the table as it was at that time.

# COMMAND ----------

# Version 3's commit time, as text in the session time zone
version_3_ts = (
    spark.sql(f"DESCRIBE HISTORY {lab_table}")
    .where("version = 3")
    .selectExpr("CAST(timestamp AS STRING)")
    .first()[0]
)

# Expected: same as version 3 (4 trips, trip 1003 tip = 10.00)
display(
    spark.sql(f"SELECT * FROM {lab_table} TIMESTAMP AS OF '{version_3_ts}'")
    .orderBy("trip_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Time travel with PySpark
# MAGIC
# MAGIC Delta time travel is also available through the DataFrame reader. Use the `versionAsOf` option to load a specific historical version of the table.

# COMMAND ----------

# Same version 2, through the DataFrame reader
historical_df = spark.read.option("versionAsOf", 2).table(lab_table)
display(historical_df.orderBy("trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Restore an earlier state
# MAGIC
# MAGIC Time travel only reads an earlier version; the current table does not change. `RESTORE` makes an earlier version the current table by committing a new version.
# MAGIC
# MAGIC `RESTORE` also accepts a timestamp:
# MAGIC
# MAGIC ```sql
# MAGIC RESTORE TABLE ... TO TIMESTAMP AS OF '<timestamp>'
# MAGIC ```

# COMMAND ----------

# Recover version 3: after the UPDATE, before the DELETE
spark.sql(
    f"""
    RESTORE TABLE {lab_table}
    TO VERSION AS OF 3
    """
)
# 1002 is back; the corrected tip remains
display(spark.table(lab_table).orderBy("trip_id"))

# HISTORY lists RESTORE as a new version after DELETE
display(
    spark.sql(f"DESCRIBE HISTORY {lab_table}")
    .select("version", "timestamp", "operation")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Retention: how far back can you go?
# MAGIC
# MAGIC Time travel and `RESTORE` depend on retained transaction history and data files.
# MAGIC
# MAGIC - Delta keeps transaction history for **30 days** by default.
# MAGIC - For this Unity Catalog managed table, Databricks blocks time travel to versions older than `delta.deletedFileRetentionDuration` (**7 days** by default), even if the data files still exist.
# MAGIC - `VACUUM` removes data files the table no longer needs. On managed tables, predictive optimization can run `VACUUM` automatically when enabled.
# MAGIC
# MAGIC A version may appear in `DESCRIBE HISTORY` but no longer be available for time travel.
# MAGIC
# MAGIC > **Warning:** Do not run `VACUUM` in this lab.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - `DESCRIBE HISTORY` shows the committed versions of a Delta table.
# MAGIC - Time travel reads an earlier version, by version number or timestamp, without changing the current table.
# MAGIC - `RESTORE` creates a new version that makes an earlier table state current again.
# MAGIC - Retention settings limit how far back you can time travel or restore.
# MAGIC
# MAGIC **Next:** Module 11 `00 - Copy Fare DV Lab File`, then `01 - Deletion Vectors, REORG TABLE, and VACUUM`.
