# Databricks notebook source
# MAGIC %md
# MAGIC # 99 - Reset Module 12 Tables
# MAGIC
# MAGIC Removes everything this module created, so the batches can be replayed from
# MAGIC `20260301_2300`. Run it only when you want to start over.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Remove the module's tables and landed extracts to replay the batches.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drop the tables

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.stg_fleet_drivers;
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd1;
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd3;
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd2;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remove the landed extracts

# COMMAND ----------

# Deletes the landing folder and everything in it (True = recursive).
dbutils.fs.rm(  # noqa: F821
    "/Volumes/rideshare_dev/landing/source_files/rideease_fleet/drivers/incremental",
    True,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC The staging table, the three SCD tables, and the landed driver extracts are
# MAGIC removed. Start again with batch `20260301_2300`.
