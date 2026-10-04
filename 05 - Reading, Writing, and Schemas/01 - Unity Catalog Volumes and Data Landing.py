# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Unity Catalog Volumes and Data Landing
# MAGIC
# MAGIC This notebook prepares the storage layout used by the upcoming
# MAGIC file-reading and file-writing labs.
# MAGIC
# MAGIC You will create a project folder in Azure Data Lake Storage (ADLS). Then
# MAGIC you will register that path with Unity Catalog, create the catalog,
# MAGIC schemas, and external volumes, and copy the course sample files into
# MAGIC `/Volumes/rideshare_dev/landing/source_files`. Later notebooks will read
# MAGIC and write files through `/Volumes/...` paths.
# MAGIC
# MAGIC By the end of this lab you will have:
# MAGIC
# MAGIC - the `rideshare` project folder in ADLS
# MAGIC - External Location `el_rideshare_dev`
# MAGIC - the `rideshare_dev` catalog
# MAGIC - `landing` and `processed` schemas
# MAGIC - external volumes for source files and processed outputs
# MAGIC - the course source files copied into the landing volume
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
# MAGIC ## How Databricks gets access to ADLS
# MAGIC
# MAGIC Databricks does not access ADLS as "you" by default. Azure grants
# MAGIC permission to a **Managed Identity**. Unity Catalog uses that identity
# MAGIC when accessing ADLS locations configured through the Storage Credential.
# MAGIC
# MAGIC ### Azure side
# MAGIC
# MAGIC `ac_dev_dbx_eus2` is an Azure Databricks **Access Connector**. That
# MAGIC Access Connector has a **system-assigned Managed Identity**. The
# MAGIC Managed Identity is the Azure identity that accesses storage. Azure
# MAGIC **RBAC role assignments** are given to that Managed Identity, and those
# MAGIC assignments allow it to access resources such as the storage account
# MAGIC `sadevdbxeus2`.
# MAGIC
# MAGIC ```text
# MAGIC Access Connector
# MAGIC `ac_dev_dbx_eus2`
# MAGIC         ↓
# MAGIC System-assigned Managed Identity
# MAGIC         ↓
# MAGIC Azure RBAC role assignments
# MAGIC         ↓
# MAGIC Storage Account / ADLS
# MAGIC `sadevdbxeus2`
# MAGIC ```
# MAGIC
# MAGIC ### Unity Catalog side
# MAGIC
# MAGIC A **Storage Credential** is a Unity Catalog object. It uses the Azure
# MAGIC identity associated with the Access Connector for storage
# MAGIC authentication. An **External Location** then combines that Storage
# MAGIC Credential with a specific ADLS path.
# MAGIC
# MAGIC ```text
# MAGIC Storage Credential
# MAGIC `ac_dev_dbx_eus2`
# MAGIC         +
# MAGIC ADLS path
# MAGIC `.../rideshare`
# MAGIC         ↓
# MAGIC External Location
# MAGIC `el_rideshare_dev`
# MAGIC ```
# MAGIC
# MAGIC The Access Connector and Storage Credential use the same name in this
# MAGIC lab, `ac_dev_dbx_eus2`, but they are different objects.
# MAGIC
# MAGIC - Access Connector = Azure resource
# MAGIC - Managed Identity = Azure identity associated with that Access Connector
# MAGIC - Azure RBAC roles = permissions assigned to that Managed Identity
# MAGIC - Storage Credential = Unity Catalog object that uses that Azure identity
# MAGIC - External Location = Unity Catalog object that associates the Storage Credential with a specific ADLS path
# MAGIC
# MAGIC With this setup already in place, the lab can use the existing Storage
# MAGIC Credential to create the External Location for the `rideshare` ADLS path.

# COMMAND ----------

# MAGIC %md
# MAGIC > #### 1. Create the rideshare project folder manually in the Azure Portal
# MAGIC >
# MAGIC > ADLS is where the project files physically live. Using the `container`
# MAGIC > and `adls_folder` values defined in the lab configuration, create the
# MAGIC > project folder in Azure storage. For the default lab values, that
# MAGIC > project folder is `rideshare`.
# MAGIC >
# MAGIC > Later steps will use subfolders under this project path.
# MAGIC >
# MAGIC > Create this structure:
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
# MAGIC > The ADLS project path is ready. Now we create the Unity Catalog objects
# MAGIC > used to organize this project.
# MAGIC >
# MAGIC > First, we create the catalog:
# MAGIC >
# MAGIC > `rideshare_dev`
# MAGIC >
# MAGIC > Its managed storage path is:
# MAGIC >
# MAGIC > `{abfss_root}/uc-managed`
# MAGIC >
# MAGIC > Next, we create:
# MAGIC >
# MAGIC > `rideshare_dev.landing`
# MAGIC >
# MAGIC > The `landing` schema organizes Unity Catalog objects related to incoming
# MAGIC > source data.
# MAGIC >
# MAGIC > The external landing volume created in the next step uses a separate
# MAGIC > ADLS path:
# MAGIC >
# MAGIC > `{abfss_root}/landing`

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
# MAGIC > We create:
# MAGIC >
# MAGIC > `rideshare_dev.landing.source_files`
# MAGIC >
# MAGIC > It maps to:
# MAGIC >
# MAGIC > `{abfss_root}/landing`
# MAGIC >
# MAGIC > Databricks can then access that same location through:
# MAGIC >
# MAGIC > `/Volumes/rideshare_dev/landing/source_files`
# MAGIC >
# MAGIC > The files remain physically stored in ADLS. The external volume gives
# MAGIC > Databricks a Unity Catalog path for accessing that folder.
# MAGIC >
# MAGIC > The next cells create these dataset folders:
# MAGIC >
# MAGIC > - `trip`
# MAGIC > - `trip_time`
# MAGIC > - `zone_lookup`
# MAGIC > - `payment`
# MAGIC > - `drivers`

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
# MAGIC > The course sample files currently live under:
# MAGIC >
# MAGIC > `data/raw`
# MAGIC >
# MAGIC > The next cell copies them into:
# MAGIC >
# MAGIC > `/Volumes/rideshare_dev/landing/source_files`
# MAGIC >
# MAGIC > This copy is only used to prepare the course environment. Later reading
# MAGIC > notebooks will use the files from the landing volume.
# MAGIC >
# MAGIC > The source data includes CSV, Parquet, JSON, Avro, and XML files.
# MAGIC > Intentionally invalid CSV files are included for later data-quality
# MAGIC > exercises.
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
# MAGIC > Source files:
# MAGIC >
# MAGIC > `{abfss_root}/landing`
# MAGIC >
# MAGIC > ↓ Spark processing
# MAGIC >
# MAGIC > Processed outputs:
# MAGIC >
# MAGIC > `{abfss_root}/processed`
# MAGIC >
# MAGIC > The next cells create:
# MAGIC >
# MAGIC > `rideshare_dev.processed`
# MAGIC >
# MAGIC > and:
# MAGIC >
# MAGIC > `rideshare_dev.processed.output_files`
# MAGIC >
# MAGIC > The external volume maps to `{abfss_root}/processed`. Later notebooks can
# MAGIC > use `/Volumes/rideshare_dev/processed/output_files`.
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
# MAGIC | ADLS path | Unity Catalog object | Databricks path |
# MAGIC |---|---|---|
# MAGIC | `rideshare/landing` | `rideshare_dev.landing.source_files` | `/Volumes/rideshare_dev/landing/source_files` |
# MAGIC | `rideshare/processed` | `rideshare_dev.processed.output_files` | `/Volumes/rideshare_dev/processed/output_files` |
# MAGIC
# MAGIC `rideshare/uc-managed` is the catalog managed-storage path. It is not one
# MAGIC of the external volumes.
# MAGIC
# MAGIC ADLS is where the files physically live. The external volumes give those
# MAGIC ADLS folders Unity Catalog names and `/Volumes/...` paths that later
# MAGIC notebooks can use.
# MAGIC
# MAGIC Folders such as `practice/` and `curated/` are created by later writing
# MAGIC lessons. This notebook does not create them.
# MAGIC
# MAGIC **Next:** `02 - Reading CSV`
# MAGIC
# MAGIC In the next notebook, we will read the landed CSV data from
# MAGIC `/Volumes/rideshare_dev/landing/source_files`.
