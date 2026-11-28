# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 - Copy Fare DV Lab File
# MAGIC
# MAGIC Setup notebook for the Deletion Vectors lesson.
# MAGIC
# MAGIC It copies `data/lab/fare_dv_lab.parquet` to `external-tables/fare_dv_lab` on the external location.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Convert a Parquet folder to Delta.

# COMMAND ----------

# Target folder on the external location.
lab_path = (
    spark.sql("DESCRIBE EXTERNAL LOCATION el_rideshare_dev")
    .select("url")
    .first()["url"]
    .rstrip("/")
    + "/external-tables/fare_dv_lab"
)
dest_file = f"{lab_path}/fare_dv_lab.parquet"

# COMMAND ----------

# Drop the table from a previous run. Files stay.
spark.sql("DROP TABLE IF EXISTS rideshare_dev.processed.fare_dv_lab")

# COMMAND ----------

# Delete the folder from a previous run.
dbutils.fs.rm(lab_path, True)

# COMMAND ----------

# Copy the Parquet file from the course folder to the target folder.
from pathlib import Path

dbutils.fs.mkdirs(lab_path)
dbutils.fs.cp(
    f"file:{Path.cwd().parents[1]}/data/lab/fare_dv_lab.parquet",
    dest_file,
)

# COMMAND ----------

# Check the copied file.
display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# Convert the folder to Delta and check for _delta_log.
spark.sql(f"CONVERT TO DELTA parquet.`{lab_path}`")
display(spark.sql(f"LIST '{lab_path}'"))