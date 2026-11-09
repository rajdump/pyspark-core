# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Ingest Driver Incremental Extracts
# MAGIC
# MAGIC RideEase's fleet system sends a file every night at 23:00 UTC with the
# MAGIC drivers that changed that day. This notebook lands 14 days of these files
# MAGIC (1–14 March 2026) in the landing Volume and loads them into one staging
# MAGIC table, `stg_fleet_drivers`. Notebooks `01`–`04` build the SCD tables from it.
# MAGIC
# MAGIC Run this notebook from the course Git folder before notebook `01`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Land daily source files in a Unity Catalog Volume.
# MAGIC - Load the files into a staging table with load columns.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Paths for the driver files in the course folder and in the landing Volume.

# COMMAND ----------

import shutil
from pathlib import Path


def find_repo_root(start: Path) -> Path:
    for path in [start, *start.parents]:
        if (path / "data" / "raw").is_dir():
            return path
    raise FileNotFoundError(
        "Could not find a folder containing data/raw. "
        "Open this notebook from the course Git folder and try again."
    )


repo_root = find_repo_root(Path.cwd())
source_folder = repo_root / "data/raw/rideease_fleet/drivers/incremental"
landing_folder = Path(
    "/Volumes/rideshare_dev/landing/source_files/rideease_fleet/drivers/incremental"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Land the driver files
# MAGIC
# MAGIC Copy the 14 nightly files to the landing Volume, keeping the `2026/03/DD`
# MAGIC folders. Expect **14** files.

# COMMAND ----------

shutil.copytree(source_folder, landing_folder, dirs_exist_ok=True)

landed_files = sorted(landing_folder.rglob("*.csv"))
for path in landed_files:
    print(path.relative_to(landing_folder))
print(f"\n{len(landed_files)} files")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load `stg_fleet_drivers`
# MAGIC
# MAGIC Read all 14 files with an explicit schema and add three load columns:
# MAGIC
# MAGIC - `batch_id` — the extract run, from the file name, e.g. `20260305_2300`
# MAGIC - `extract_date` — the day the file covers
# MAGIC - `source_file` — the file the row came from
# MAGIC
# MAGIC Days without changes have header-only files, so they add no rows.
# MAGIC Expect **20** rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE rideshare_dev.processed.stg_fleet_drivers AS
# MAGIC SELECT
# MAGIC   *,
# MAGIC   regexp_extract(_metadata.file_name, 'drivers_([0-9]{8}_[0-9]{4})', 1) AS batch_id,
# MAGIC   to_date(regexp_extract(_metadata.file_name, 'drivers_([0-9]{8})', 1), 'yyyyMMdd')
# MAGIC     AS extract_date,
# MAGIC   _metadata.file_name AS source_file
# MAGIC FROM read_files(
# MAGIC   '/Volumes/rideshare_dev/landing/source_files/rideease_fleet/drivers/incremental',
# MAGIC   format => 'csv',
# MAGIC   header => true,
# MAGIC   timestampFormat => 'yyyy-MM-dd HH:mm:ss',
# MAGIC   schema => '
# MAGIC     driver_id STRING, driver_name STRING, license_number STRING,
# MAGIC     phone_number STRING, home_zone_id INT,
# MAGIC     vehicle_make STRING, vehicle_model STRING, vehicle_year INT,
# MAGIC     vehicle_body_type STRING, driver_status STRING,
# MAGIC     created_at TIMESTAMP, updated_at TIMESTAMP'
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC ORDER BY extract_date, driver_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the staging table
# MAGIC
# MAGIC Count the rows per day. Expect **8** days with changes:
# MAGIC
# MAGIC | `extract_date` | Rows |
# MAGIC |---|---:|
# MAGIC | 2026-03-01 | 11 |
# MAGIC | 2026-03-05 | 3 |
# MAGIC | 2026-03-07 to 2026-03-12 | 1 each |

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT extract_date, count(*) AS row_count
# MAGIC FROM rideshare_dev.processed.stg_fleet_drivers
# MAGIC GROUP BY extract_date
# MAGIC ORDER BY extract_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC The 14 nightly driver files are in the landing Volume, and their 20 rows
# MAGIC are in `stg_fleet_drivers` with `batch_id`, `extract_date`, and
# MAGIC `source_file`.
# MAGIC
# MAGIC | Object | Contents |
# MAGIC |---|---|
# MAGIC | `…/source_files/rideease_fleet/drivers/incremental/` | 14 files |
# MAGIC | `rideshare_dev.processed.stg_fleet_drivers` | 20 rows |
# MAGIC
# MAGIC **Next:** `01 - MERGE and SCD Type 1`
