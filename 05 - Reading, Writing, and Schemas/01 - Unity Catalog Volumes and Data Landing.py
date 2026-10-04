# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Unity Catalog Volumes and Data Landing
# MAGIC
# MAGIC This notebook prepares the storage layout used by the upcoming
# MAGIC file-reading and file-writing labs.
# MAGIC
# MAGIC You will create a project folder in Azure Data Lake Storage (ADLS). Then
# MAGIC you will register that path with Unity Catalog, organize the project
# MAGIC objects, and copy the course sample files into a landing area. Later
# MAGIC notebooks will read and write those files through `/Volumes/...` paths.
# MAGIC
# MAGIC By the end of this lab you will have:
# MAGIC
# MAGIC - the project storage area in ADLS
# MAGIC - a Unity Catalog External Location for that path
# MAGIC - the `rideshare_dev` catalog
# MAGIC - `landing` and `processed` schemas
# MAGIC - external volumes for source files and processed outputs
# MAGIC - the course source files copied into the landing volume
# MAGIC
# MAGIC The Storage Credential named in the lab configuration is assumed to
# MAGIC already exist. You do not create it in this notebook.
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
# MAGIC > ADLS is where the project files physically live. In the ADLS container
# MAGIC > configured for this lab, create a project folder named `rideshare`.
# MAGIC >
# MAGIC > The landing, processed, and managed-storage areas will later exist under
# MAGIC > this folder. This step creates only that physical starting folder in
# MAGIC > Azure storage.
# MAGIC >
# MAGIC > Create this structure:
# MAGIC >
# MAGIC > ```text
# MAGIC > {container}/
# MAGIC > └── {adls_folder}/
# MAGIC > ```

# COMMAND ----------

# MAGIC %md
# MAGIC > #### 2. Create a Unity Catalog External Location for the ADLS project path
# MAGIC >
# MAGIC > The `rideshare` folder now exists in ADLS. Unity Catalog still needs a
# MAGIC > governed way to access that cloud-storage path.
# MAGIC >
# MAGIC > The Storage Credential provides the authentication Unity Catalog uses to
# MAGIC > reach the storage. An External Location associates the ADLS path with
# MAGIC > that Storage Credential so Unity Catalog can govern access to the path.
# MAGIC >
# MAGIC > The next cell creates External Location `el_rideshare_dev` for the
# MAGIC > `rideshare` project path. The cell after that describes the object so you
# MAGIC > can confirm it was created.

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
# MAGIC > #### 3. Test the external location
# MAGIC >
# MAGIC > Before we build Unity Catalog objects that use this storage area, verify
# MAGIC > that Databricks can access the configured ADLS path successfully.
# MAGIC >
# MAGIC > 1. Open **Catalog Explorer** → **External Locations** → `el_rideshare_dev`
# MAGIC > 2. Click **Test connection** (top-right)
# MAGIC > 3. All checks should show green: Read, List, Write, Delete, Path Exists,
# MAGIC >    Hierarchical Namespace Enabled, **File Events Read**
# MAGIC >
# MAGIC > File Events can be enabled for new external locations. They support
# MAGIC > features such as Auto Loader and file-arrival triggers. They are not
# MAGIC > required for the basic volume and file read/write work in this lab.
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
# MAGIC > #### 4. Create the `rideshare_dev` catalog with a dedicated managed storage path
# MAGIC >
# MAGIC > The ADLS path is prepared and verified. Next we create the Unity Catalog
# MAGIC > namespace for the project. This is separate from the External Location:
# MAGIC > the catalog does not sit under the External Location.
# MAGIC >
# MAGIC > `rideshare_dev` is the top-level catalog for the rideshare project. The
# MAGIC > next cells create it with managed storage at `{abfss_root}/uc-managed`,
# MAGIC > select it, then create the `landing` schema.
# MAGIC >
# MAGIC > `{abfss_root}/uc-managed` is reserved for managed Unity Catalog objects
# MAGIC > created under this catalog when a more specific managed location is not
# MAGIC > configured. The external volumes created later use their own ADLS paths.
# MAGIC > They do not store files in `/uc-managed`.
# MAGIC >
# MAGIC > The `landing` schema organizes Unity Catalog objects related to incoming
# MAGIC > source data. It does not physically store those files.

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
# MAGIC > #### 5. Create an external volume for the landing area, then create five dataset folders inside it
# MAGIC >
# MAGIC > The `landing` schema organizes objects used for incoming source data. We
# MAGIC > now create External Volume `rideshare_dev.landing.source_files`. That
# MAGIC > volume uses the ADLS path `{abfss_root}/landing`.
# MAGIC >
# MAGIC > The files still physically live in ADLS. The volume gives Databricks a
# MAGIC > governed file path:
# MAGIC > `/Volumes/rideshare_dev/landing/source_files`.
# MAGIC >
# MAGIC > Later notebooks can use that `/Volumes/...` path instead of repeating the
# MAGIC > raw `abfss://...` storage URL. The volume does not turn these files into
# MAGIC > tables.
# MAGIC >
# MAGIC > After the volume is created, the next cells create one folder for each
# MAGIC > dataset: `trip`, `trip_time`, `zone_lookup`, `payment`, and `drivers`.
# MAGIC > Then they list the folders and describe the volume.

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
# MAGIC > The course sample files currently live in the Git repository under
# MAGIC > `data/raw`. This step copies them into the landing volume so later
# MAGIC > reading lessons can access them through the Volume path.
# MAGIC >
# MAGIC > This Git-to-volume copy only prepares the course environment. It is not
# MAGIC > a production ingestion design. In a real system, landing data would
# MAGIC > usually arrive from applications, APIs, pipelines, scheduled transfers,
# MAGIC > or partners.
# MAGIC >
# MAGIC > The course source data includes CSV, Parquet, JSON, Avro, and XML files.
# MAGIC > Intentionally invalid test CSV files are included for later data-quality
# MAGIC > exercises.
# MAGIC >
# MAGIC > Run this notebook from the course **Git folder** so the next cell can
# MAGIC > locate the `data/raw` directory.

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
# MAGIC > #### 7. Create a separate processed schema and destination external volume
# MAGIC >
# MAGIC > `landing` is used for incoming source files. `processed` is used for
# MAGIC > files produced after Spark processing. Keeping them separate makes the
# MAGIC > storage layout easier to understand and manage.
# MAGIC >
# MAGIC > Source files → landing → Spark processing → processed outputs
# MAGIC >
# MAGIC > The next cells create the `processed` schema, then External Volume
# MAGIC > `rideshare_dev.processed.output_files`. That volume uses the ADLS path
# MAGIC > `{abfss_root}/processed`. Later writing labs will save file outputs
# MAGIC > there.
# MAGIC >
# MAGIC > The `processed` schema organizes those Unity Catalog objects. It does not
# MAGIC > physically store the files. The volume may still be empty. That is
# MAGIC > expected.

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
# MAGIC You built the storage layout used by the rest of this module. The table
# MAGIC lists the Unity Catalog objects. The diagrams show two views of the same
# MAGIC setup.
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
# MAGIC Physical ADLS layout:
# MAGIC
# MAGIC ```text
# MAGIC rideshare/
# MAGIC ├── uc-managed/
# MAGIC ├── landing/
# MAGIC └── processed/
# MAGIC ```
# MAGIC
# MAGIC Unity Catalog organization:
# MAGIC
# MAGIC ```text
# MAGIC rideshare_dev
# MAGIC ├── landing
# MAGIC │   └── source_files
# MAGIC └── processed
# MAGIC     └── output_files
# MAGIC ```
# MAGIC
# MAGIC ADLS shows where the files physically live. Unity Catalog shows how the
# MAGIC storage areas are organized and governed for use in Databricks.
# MAGIC
# MAGIC Folders such as `practice/` and `curated/` are created by later writing
# MAGIC lessons. This notebook does not create them.
# MAGIC
# MAGIC The next lessons will read and write these files through `/Volumes/...`
# MAGIC paths.
# MAGIC
# MAGIC **Next:** `02 - Reading CSV`
# MAGIC
# MAGIC In the next notebook, we will read the landed CSV data through the Unity
# MAGIC Catalog Volume path.
