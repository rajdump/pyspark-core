# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 - Copy Fare DV Lab File
# MAGIC
# MAGIC Copy dataset `data/lab/fare_dv_lab.parquet` to `/external-tables/fare_dv_lab` for upcoming Deletion Vector lesson
# MAGIC
# MAGIC ## Learning objectives
# MAGIC - CONVERT Parquet format TO DELTA

# COMMAND ----------

# Folder on the external location where notebook 01 will register the table.
lab_path = (
    spark.sql("DESCRIBE EXTERNAL LOCATION el_rideshare_dev")
    .select("url")
    .first()["url"]
    .rstrip("/")
    + "/external-tables/fare_dv_lab"
)
dest_file = f"{lab_path}/fare_dv_lab.parquet"

# COMMAND ----------

# Clear a leftover catalog name. This does not delete the files.
spark.sql("DROP TABLE IF EXISTS rideshare_dev.processed.fare_dv_lab")

# COMMAND ----------

# Remove leftover files so the copy starts from an empty folder.
dbutils.fs.rm(lab_path, True)

# COMMAND ----------

from pathlib import Path

# Walk up from this notebook until the course folder (data/raw) is found.
repo_root = next(
    (
        path
        for path in [Path.cwd(), *Path.cwd().parents]
        if (path / "data" / "raw").is_dir()
    ),
    None,
)
if repo_root is None:
    raise FileNotFoundError("Open this notebook from the course Git folder.")
src = repo_root / "data" / "lab" / "fare_dv_lab.parquet"
if not src.is_file():
    raise FileNotFoundError(f"Missing {src}")

# Copy that file into the external location.
dbutils.fs.mkdirs(lab_path)
dbutils.fs.cp(f"file:{src.resolve()}", dest_file)

# COMMAND ----------

# Confirm the Parquet file is in place before converting it.
display(spark.sql(f"LIST '{lab_path}'"))

# COMMAND ----------

# DBTITLE 1,Convert Parquet to Delta
# Turn the Parquet folder into Delta in place. No CREATE TABLE.
spark.sql(f"CONVERT TO DELTA parquet.`{lab_path}`")
# Delta adds a transaction log beside the data files.
display(spark.sql(f"LIST '{lab_path}'"))
