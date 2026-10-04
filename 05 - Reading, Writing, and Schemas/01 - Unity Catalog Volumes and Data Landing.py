# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Unity Catalog Volumes and Data Landing
# MAGIC
# MAGIC This lab prepares the storage layout used by the reading and writing
# MAGIC lessons.
# MAGIC
# MAGIC Files will live in an Azure Data Lake Storage (ADLS) project folder. Unity
# MAGIC Catalog will govern access to that path and organize the project objects.
# MAGIC Later notebooks will read and write through `/Volumes/...` paths.
# MAGIC
# MAGIC By the end of this lab you will have:
# MAGIC
# MAGIC - a project folder in ADLS
# MAGIC - a Unity Catalog External Location
# MAGIC - the `rideshare_dev` catalog
# MAGIC - `landing` and `processed` schemas
# MAGIC - external volumes for source files and processed outputs
# MAGIC - the course source files placed in the landing volume
# MAGIC
# MAGIC This lab assumes that the Storage Credential referenced in the
# MAGIC configuration cell has already been created for the course ADLS
# MAGIC environment.
# MAGIC
# MAGIC The next cell stores **your** Azure values. Overwrite the examples, then
# MAGIC run the remaining cells in order.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Set the lab configuration and create `rideshare_dev` landing and
# MAGIC   processed volumes
# MAGIC - Copy canonical + controlled-bad sources into landing and verify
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
# MAGIC > ADLS is where the files physically live. Create one project-level folder
# MAGIC > named `rideshare` in **your** storage account and container (from the
# MAGIC > config cell).
# MAGIC >
# MAGIC > Later landing, processed, and managed-storage folders will sit under this
# MAGIC > project folder. This step only creates that physical starting point.
# MAGIC >
# MAGIC > ```text
# MAGIC > {container}/
# MAGIC > └── {adls_folder}/
# MAGIC > ```

# COMMAND ----------

# MAGIC %md
# MAGIC > #### 2. Create a Unity Catalog External Location pointing to that ADLS folder
# MAGIC >
# MAGIC > The `rideshare` folder now exists in ADLS. Unity Catalog still needs a
# MAGIC > governed way to use that path.
# MAGIC >
# MAGIC > A Storage Credential is the authentication Unity Catalog uses to reach
# MAGIC > the storage. An External Location pairs the cloud-storage path with that
# MAGIC > credential so Unity Catalog can govern access to the path.
# MAGIC >
# MAGIC > The next cell creates External Location `el_rideshare_dev` for the
# MAGIC > project-level `rideshare` folder. The cell after that describes the
# MAGIC > object so you can confirm it was created.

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
# MAGIC > Before we create project objects on this storage area, confirm that
# MAGIC > Databricks can reach the configured path using the identity behind the
# MAGIC > Storage Credential.
# MAGIC >
# MAGIC > 1. Open **Catalog Explorer** → **External Locations** → `el_rideshare_dev`
# MAGIC > 2. Click **Test connection** (top-right)
# MAGIC > 3. All checks should show green: Read, List, Write, Delete, Path Exists,
# MAGIC >    Hierarchical Namespace Enabled, **File Events Read**
# MAGIC >
# MAGIC > New external locations can have file events enabled by default. File
# MAGIC > events let features such as Auto Loader and file-arrival triggers detect
# MAGIC > new or changed files. They are not required for the basic volume setup
# MAGIC > and file read/write work in this lab.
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
# MAGIC > Cloud-storage access is in place. Next we create the Unity Catalog
# MAGIC > namespace that organizes project objects.
# MAGIC >
# MAGIC > `rideshare_dev` is the top-level Unity Catalog namespace for this
# MAGIC > project. The next cells create it with managed storage at
# MAGIC > `{abfss_root}/uc-managed`, select it, then create the `landing` schema.
# MAGIC >
# MAGIC > `{abfss_root}/uc-managed` is reserved for managed Unity Catalog objects
# MAGIC > that may be created under this catalog later. It is not the path used by
# MAGIC > the external volumes in the next steps.
# MAGIC >
# MAGIC > The `landing` schema logically organizes Unity Catalog objects related to
# MAGIC > incoming source data. It does not physically store the source files.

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
# MAGIC > The `landing` schema organizes objects for incoming source data. We now
# MAGIC > register the ADLS `landing` folder as an External Volume named
# MAGIC > `rideshare_dev.landing.source_files`.
# MAGIC >
# MAGIC > That volume points to `{abfss_root}/landing`. The files stay in ADLS. The
# MAGIC > volume gives this lab a governed path:
# MAGIC > `/Volumes/rideshare_dev/landing/source_files`.
# MAGIC >
# MAGIC > Later Spark notebooks use that `/Volumes/...` path instead of repeating
# MAGIC > the raw `abfss://...` URL.
# MAGIC >
# MAGIC > After the volume is created, the notebook makes one folder per dataset:
# MAGIC > `trip`, `trip_time`, `zone_lookup`, `payment`, and `drivers`. Then it
# MAGIC > lists the folders and describes the volume.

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
# MAGIC > #### 6. Copy source files from the Git repository to the landing volume
# MAGIC >
# MAGIC > This is course setup, not a production ingestion pattern. The sample
# MAGIC > files currently live in the course Git repository under `data/raw`.
# MAGIC >
# MAGIC > The next cell copies them into the landing volume so later reading
# MAGIC > lessons can use them from ADLS through Unity Catalog. In a real system,
# MAGIC > landing data would usually arrive from applications, APIs, pipelines,
# MAGIC > scheduled transfers, or partners.
# MAGIC >
# MAGIC > The landing area includes CSV, Parquet, JSON, Avro, and XML files used in
# MAGIC > later lessons, plus controlled-bad CSV files for later data-quality work.
# MAGIC >
# MAGIC > Open this notebook from the course **Git folder** so the copy cell can
# MAGIC > find `data/raw`.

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
# MAGIC > `landing` is for incoming source files. `processed` is for file outputs
# MAGIC > created after Spark processing. Keeping them separate organizes source
# MAGIC > files and generated outputs.
# MAGIC >
# MAGIC > Source files → landing → Spark processing → processed outputs
# MAGIC >
# MAGIC > The next cells create the `processed` schema, then External Volume
# MAGIC > `rideshare_dev.processed.output_files` pointing to
# MAGIC > `{abfss_root}/processed`. Later writing lessons place outputs under this
# MAGIC > volume. The schema organizes those objects; it does not store the files.
# MAGIC >
# MAGIC > The processed volume may still be empty. That is expected.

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
# MAGIC You now have two views of the same setup. ADLS is where data is physically
# MAGIC stored. Unity Catalog is how the project objects are organized and
# MAGIC governed.
# MAGIC
# MAGIC | Object | Name | Purpose |
# MAGIC |--------|------|--------|
# MAGIC | External Location | `el_rideshare_dev` | Governs access to the rideshare ADLS path using a storage credential |
# MAGIC | Catalog | `rideshare_dev` | Top-level Unity Catalog namespace for rideshare objects |
# MAGIC | Schema | `rideshare_dev.landing` | Organizes landing objects for incoming source data |
# MAGIC | Schema | `rideshare_dev.processed` | Organizes processed-data objects and output locations |
# MAGIC | Volume | `landing.source_files` | External volume for source files in ADLS |
# MAGIC | Volume | `processed.output_files` | External volume for processed file outputs in ADLS |
# MAGIC
# MAGIC ```text
# MAGIC ADLS
# MAGIC rideshare/
# MAGIC ├── uc-managed/
# MAGIC ├── landing/
# MAGIC └── processed/
# MAGIC
# MAGIC Unity Catalog
# MAGIC rideshare_dev
# MAGIC ├── landing
# MAGIC │   └── source_files
# MAGIC └── processed
# MAGIC     └── output_files
# MAGIC ```
# MAGIC
# MAGIC `practice/` and `curated/` are created by later processing/write lessons —
# MAGIC this notebook does not create those folders.
# MAGIC
# MAGIC **Next:** `02 - Reading CSV` starts reading the landed CSV data through
# MAGIC the Volume path.