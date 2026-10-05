# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Unity Catalog Volumes and Data Landing
# MAGIC
# MAGIC This lab prepares the storage layout used by the upcoming file-reading and
# MAGIC file-writing labs, then copies the course sample files into
# MAGIC `/Volumes/rideshare_dev/landing/source_files`.
# MAGIC
# MAGIC Read the **Unity Catalog objects** and **Unity Catalog Volumes and Data
# MAGIC Landing** lessons before running this lab. They explain why each step
# MAGIC below exists.
# MAGIC
# MAGIC > **Prerequisite**
# MAGIC >
# MAGIC > This lab uses an existing Unity Catalog Storage Credential. Set its name
# MAGIC > in the `storage_credential` variable in the lab configuration.
# MAGIC
# MAGIC The next cell holds the Azure values for this lab. Replace the examples
# MAGIC with your own values, then run the remaining cells in order.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Prepare the Unity Catalog storage structure used throughout this module
# MAGIC - Copy the course source files into the landing volume and verify the setup

# COMMAND ----------

# Lab config — overwrite with YOUR Azure values before running.
# Author defaults are examples only.

storage_account = "sadevdbxeus2"
container = "container-dev-dbx"
storage_credential = "ac_dev_dbx_eus2"
adls_folder = "rideshare"

abfss_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/{adls_folder}"
)

print(f"abfss_root = {abfss_root}")
print(f"storage_credential = {storage_credential}")

# COMMAND ----------

# MAGIC %md
# MAGIC > #### 1. Create the rideshare project folder manually in the Azure Portal
# MAGIC >
# MAGIC > Using the `container` and `adls_folder` values from the lab
# MAGIC > configuration, create this structure in Azure storage. For the default
# MAGIC > lab values, the project folder is `rideshare`.
# MAGIC >
# MAGIC > ```text
# MAGIC > {container}/
# MAGIC > └── {adls_folder}/
# MAGIC > ```

# COMMAND ----------

# MAGIC %md
# MAGIC > #### 2. Create an External Location for the `rideshare` ADLS path
# MAGIC >
# MAGIC > The `rideshare` folder now exists in ADLS.
# MAGIC >
# MAGIC > The next cell creates External Location `el_rideshare_dev` from:
# MAGIC >
# MAGIC > `abfss_root` + the configured Storage Credential
# MAGIC >
# MAGIC > The cell after that describes the External Location so you can confirm
# MAGIC > it was created.

# COMMAND ----------

spark.sql(f"""
CREATE EXTERNAL LOCATION IF NOT EXISTS el_rideshare_dev
    URL '{abfss_root}'
    WITH (STORAGE CREDENTIAL {storage_credential})
    COMMENT 'External location for the rideshare development project'
""")

# COMMAND ----------

# MAGIC %sql DESCRIBE EXTERNAL LOCATION el_rideshare_dev;

# COMMAND ----------

# MAGIC %md
# MAGIC > #### 3. Test the External Location
# MAGIC >
# MAGIC > Before creating volumes that use this ADLS path, verify that Databricks
# MAGIC > can access the `rideshare` location successfully.
# MAGIC >
# MAGIC > 1. Open **Catalog Explorer** → **External Locations** → `el_rideshare_dev`
# MAGIC > 2. Click **Test connection**
# MAGIC > 3. Confirm that the storage-access checks succeed
# MAGIC >
# MAGIC > You may also see a **File Events Read** check. File Events support
# MAGIC > features such as Auto Loader and file-arrival triggers. Those features
# MAGIC > are not used by the basic volume and file read/write steps in this lab.
# MAGIC
# MAGIC <details>
# MAGIC <summary><strong>Troubleshooting: File Events Read Failed (click to expand)</strong></summary>
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Step 1 — Verify Azure RBAC role assignments for the managed identity**
# MAGIC
# MAGIC Confirm Azure RBAC **role assignments** for the access connector's
# MAGIC managed identity behind **your** `storage_credential`. Do not look for
# MAGIC all four assignments on the storage-account IAM page.
# MAGIC
# MAGIC File Events configuration can vary by Azure Databricks setup and feature
# MAGIC version. The checks below reflect the configuration used for this course
# MAGIC environment.
# MAGIC
# MAGIC On the **storage account** (Azure Portal → Storage Account → Access Control
# MAGIC (IAM)):
# MAGIC
# MAGIC 1. Storage Blob Data Contributor
# MAGIC 2. Storage Queue Data Contributor
# MAGIC 3. Storage Account Contributor
# MAGIC
# MAGIC On the **resource group that contains the storage account**:
# MAGIC
# MAGIC 4. EventGrid Data Contributor
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Step 2 — Check for ABAC conditions on role assignments**
# MAGIC
# MAGIC Look at the **Condition** column in the role assignments list.
# MAGIC If any role assignment shows "Add" (instead of "None"), it has a restricting
# MAGIC condition.
# MAGIC
# MAGIC **Fix:** Delete the conditioned role assignment, then re-add the same role
# MAGIC assignment **without** conditions (select "Not constrained" on the
# MAGIC Conditions tab).
# MAGIC
# MAGIC *Note: The conditions editor won't let you save with zero conditions —
# MAGIC you must delete and re-create the assignment.*
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Step 3 — Check storage account networking**
# MAGIC
# MAGIC Go to Storage Account → Networking. Confirm:
# MAGIC - **Public network access** = "Enabled from all networks", OR
# MAGIC - If firewalled: "Allow Azure services on the trusted services list" is checked
# MAGIC
# MAGIC The queue endpoint (`*.queue.core.windows.net`) must be reachable from
# MAGIC the Databricks control plane.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Step 4 — Wait for role-assignment propagation and re-test**
# MAGIC
# MAGIC Azure role-assignment changes can take **5–10 minutes** to propagate.
# MAGIC After fixing role assignments, wait a few minutes, then click **Test
# MAGIC connection** again. The UI shows the cached last result until you
# MAGIC explicitly re-run it.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# MAGIC %md
# MAGIC > #### 4. Create the `rideshare_dev` catalog and `landing` schema
# MAGIC >
# MAGIC > The next cells create catalog `rideshare_dev` with managed storage at
# MAGIC > `{abfss_root}/uc-managed`, then schema `rideshare_dev.landing`.

# COMMAND ----------

spark.sql(f"""
CREATE CATALOG IF NOT EXISTS rideshare_dev
MANAGED LOCATION '{abfss_root}/uc-managed'
COMMENT 'Catalog for the rideshare development project'
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG rideshare_dev;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT current_catalog();

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS rideshare_dev.landing
# MAGIC COMMENT 'Incoming rideshare source files';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN rideshare_dev;

# COMMAND ----------

# MAGIC %md
# MAGIC > #### 5. Create the landing external volume
# MAGIC >
# MAGIC > The next cells create external volume
# MAGIC > `rideshare_dev.landing.source_files` at `{abfss_root}/landing`, then one
# MAGIC > folder per dataset under `/Volumes/rideshare_dev/landing/source_files`.

# COMMAND ----------

spark.sql(f"""
CREATE EXTERNAL VOLUME IF NOT EXISTS rideshare_dev.landing.source_files
LOCATION '{abfss_root}/landing'
COMMENT 'Landing volume for original rideshare source files'
""")

# COMMAND ----------

# Create one folder per dataset inside the landing volume

volume_path = "/Volumes/rideshare_dev/landing/source_files"

source_folders = [
    "trip",
    "trip_time",
    "zone_lookup",
    "payment",
    "drivers",
]

for folder in source_folders:
    dbutils.fs.mkdirs(f"{volume_path}/{folder}")

# COMMAND ----------

# Confirm the folders were created
display(dbutils.fs.ls(volume_path))

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE VOLUME rideshare_dev.landing.source_files;

# COMMAND ----------

# MAGIC %md
# MAGIC > #### 6. Copy the course source files into the landing volume
# MAGIC >
# MAGIC > The next cell copies the files under `data/raw` into
# MAGIC > `/Volumes/rideshare_dev/landing/source_files` and prints a check for each
# MAGIC > file.
# MAGIC >
# MAGIC > Run this notebook from the course **Git folder** so the next cell can
# MAGIC > locate `data/raw`.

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
volume_root = Path("/Volumes/rideshare_dev/landing/source_files")

file_map = {
    "data/raw/csv/trip.csv": "trip/trip.csv",
    "data/raw/csv/bad_trip_data.csv": "trip/bad_trip_data.csv",
    "data/raw/parquet/trip_time.parquet": "trip_time/trip_time.parquet",
    "data/raw/json/zone_lookup.json": "zone_lookup/zone_lookup.json",
    "data/raw/avro/payment.avro": "payment/payment.avro",
    "data/raw/csv/bad_payment_data.csv": "payment/bad_payment_data.csv",
    "data/raw/xml/drivers.xml": "drivers/drivers.xml",
}

for src_rel, dst_rel in file_map.items():
    src = repo_root / src_rel
    dst = volume_root / dst_rel
    shutil.copy2(src, dst)
    print(f"✓ {src_rel} → {dst_rel}")

print("\n--- Verification ---")
for dst_rel in file_map.values():
    dst = volume_root / dst_rel
    print(f"{dst_rel}: exists={dst.exists()}, size={dst.stat().st_size} bytes")

# COMMAND ----------

# MAGIC %md
# MAGIC > #### 7. Create the processed output area
# MAGIC >
# MAGIC > The next cells create schema `rideshare_dev.processed` and external
# MAGIC > volume `rideshare_dev.processed.output_files` at `{abfss_root}/processed`.
# MAGIC >
# MAGIC > The volume may still be empty. That is expected.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS rideshare_dev.processed
# MAGIC COMMENT 'Processed file outputs for the rideshare project';

# COMMAND ----------

spark.sql(f"""
CREATE EXTERNAL VOLUME IF NOT EXISTS rideshare_dev.processed.output_files
LOCATION '{abfss_root}/processed'
COMMENT 'Destination volume for processed rideshare files'
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE VOLUME rideshare_dev.processed.output_files;

# COMMAND ----------

# Confirm the processed volume exists (may be empty — that is expected)
output_root = "/Volumes/rideshare_dev/processed/output_files"

try:
    display(dbutils.fs.ls(output_root))
except Exception as e:
    print(f"Processed volume is empty or not listable yet (OK): {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Setup complete
# MAGIC
# MAGIC | Object | Name | Purpose |
# MAGIC |--------|------|--------|
# MAGIC | External Location | `el_rideshare_dev` | Governs access to the rideshare ADLS path using a storage credential |
# MAGIC | Catalog | `rideshare_dev` | Top-level Unity Catalog namespace for rideshare objects |
# MAGIC | Schema | `rideshare_dev.landing` | Organizes Unity Catalog objects related to incoming source data |
# MAGIC | Schema | `rideshare_dev.processed` | Organizes Unity Catalog objects related to processed outputs |
# MAGIC | Volume | `landing.source_files` | External volume for source files in ADLS |
# MAGIC | Volume | `processed.output_files` | External volume for processed file outputs in ADLS |
# MAGIC
# MAGIC | ADLS path | Unity Catalog object | Databricks path |
# MAGIC |---|---|---|
# MAGIC | `rideshare/landing` | `rideshare_dev.landing.source_files` | `/Volumes/rideshare_dev/landing/source_files` |
# MAGIC | `rideshare/processed` | `rideshare_dev.processed.output_files` | `/Volumes/rideshare_dev/processed/output_files` |
# MAGIC
# MAGIC **Next:** `02 - Reading CSV`
# MAGIC
# MAGIC In the next notebook, we will read the landed CSV data from
# MAGIC `/Volumes/rideshare_dev/landing/source_files`.
