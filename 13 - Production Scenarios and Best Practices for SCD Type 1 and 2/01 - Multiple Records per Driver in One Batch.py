# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Multiple Records per Driver in One Batch
# MAGIC
# MAGIC Module 12's SCD Type 1 `MERGE`, and its Type 2 `MERGE` then `INSERT`,
# MAGIC assume one change per driver in each daily batch. A production extract can
# MAGIC send more than one row for the same driver in one file.
# MAGIC
# MAGIC This notebook uses two small lab tables for illustration. It does not
# MAGIC change the Module 12 tables.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Create a Type 1 and a Type 2 lab table for this notebook.
# MAGIC - Seed both tables with one current D006 row.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Session time zone is UTC. The two `_m13` tables below are for
# MAGIC illustration only. Module 12's `dim_driver_scd1` and `dim_driver_scd2` are
# MAGIC not read or written here.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- updated_at is UTC; to_date uses this session's time zone
# MAGIC SET TIME ZONE 'UTC'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the target tables
# MAGIC
# MAGIC Drop and recreate only the two `_m13` lab tables so this setup is
# MAGIC rerunnable.

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd1_m13;
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd2_m13

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE rideshare_dev.processed.dim_driver_scd1_m13 (
# MAGIC   driver_id STRING,
# MAGIC   home_zone_id INT,
# MAGIC   updated_at TIMESTAMP
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   -- surrogate key: one value per version (driver_id repeats)
# MAGIC   driver_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC   driver_id STRING,
# MAGIC   home_zone_id INT,
# MAGIC   updated_at TIMESTAMP,
# MAGIC   -- valid from the start date up to, not including, the end date
# MAGIC   effective_start_date DATE,
# MAGIC   effective_end_date DATE,
# MAGIC   is_current BOOLEAN
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Insert D006
# MAGIC
# MAGIC For illustration: both tables start with one current D006 row at home
# MAGIC zone 19.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd1_m13 (
# MAGIC   driver_id, home_zone_id, updated_at
# MAGIC ) VALUES (
# MAGIC   'D006', 19, TIMESTAMP '2026-02-12 09:00:00'
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_date, effective_end_date, is_current
# MAGIC ) VALUES (
# MAGIC   'D006', 19, TIMESTAMP '2026-02-12 09:00:00',
# MAGIC   DATE '2026-02-12', NULL, true
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd1_m13

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd2_m13
