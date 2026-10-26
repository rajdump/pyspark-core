# Module 10 — Delta Lake Foundations

## Purpose

Understand what a Delta table is, how it tracks versions, how managed and
external tables differ, and how historical states can be queried and restored.

## Learning objectives

By the end of this module, you'll be able to:

- Show why a one-row fare correction is a full Parquet rewrite, and apply the
  same correction as a Delta `UPDATE` that records the change in `_delta_log`
- Walk `_delta_log` commit by commit (`protocol` / `metaData` / `commitInfo` /
  `add` / `remove`), reconstruct the current snapshot, and read
  `DESCRIBE HISTORY`
- Contrast managed and external Unity Catalog tables on who chooses the
  storage location, what `DROP TABLE` does to the data, and how an external
  table is registered again from its existing files
- Query a past snapshot (`VERSION AS OF`, one PySpark `versionAsOf` read)
  and `RESTORE` it; recognize `TIMESTAMP AS OF` syntax; explain that
  historical access is bounded by retention and that `VACUUM` removes
  eligible files

This module does not teach ACID internals, concurrency, schema evolution,
deletion vectors, `MERGE`, or `VACUUM` behavior — those are Module 11.
`OPTIMIZE` and file layout are Module 18. Grants, `SHOW TABLES DROPPED`,
`UNDROP TABLE`, and `RETAIN DROPPED` are Module 12.

## Prerequisites

Complete Module 9 notebooks **`01`–`06`**. You need the Module 5 platform
(not the teaching pipeline tables):

| Asset | Notes | Source |
|---|---|---|
| Catalog `rideshare_dev`; schema `processed` | Course catalog | Module 5 `01 - Unity Catalog Volumes and Data Landing.py` |
| External location `el_rideshare_dev` | 03 table `LOCATION` only | Module 5 `01 - Unity Catalog Volumes and Data Landing.py` |
| Volume `rideshare_dev.processed.output_files` | 01–02 practice files | Module 5 `01 - Unity Catalog Volumes and Data Landing.py` |

Recall Module 5 `07 - Write Patterns and Table Preview.py`: Parquet and a
Delta **folder** under `practice/`, plus managed `saveAsTable`. This module
is the first **row change**.

Does **not** read or mutate `trip_enriched`, `trip_driver_assignment`, KPI
tables, or `curated/`. Notebooks **03** and **04** are self-contained (they
do not require 01 folders, `fare_log_delta/`, or each other's tables).

## Dataset

Four-row handmade extract (`trip_id` **1001–1004**), not the 100-row source
files. Columns from `trip.service_type` and `payment` (no
`driver_payout_amount`). `service_type` uppercase; `payment_method`
lowercase.

```text
trip_id bigint
service_type string
payment_method string
base_fare_amount decimal(10,2)
tip_amount decimal(10,2)
```

| trip_id | service_type | payment_method | base_fare_amount | tip_amount | Lab use |
|---|---|---|---:|---:|---|
| 1001 | STANDARD | card | 20.00 | 3.00 | — |
| 1002 | SHARED | cash | 15.00 | 0.00 | 02 and 04: deleted |
| 1003 | PREMIUM | card | 40.00 | 6.00 | Worked `UPDATE` in 01, 02, and 04: tip → **10.00** |
| 1004 | STANDARD | wallet | 25.00 | 2.50 | 02 and 04: second write |

First Delta writes in **01–02**: deletion vectors **off**. Ignore `.crc`
files in listings.

Object locations:
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md)
(Module 10 — Delta Lake Foundations). `{url}` is the `url` column from
`DESCRIBE EXTERNAL LOCATION el_rideshare_dev` (strip a trailing slash).

No `saveAsTable` in **01–02**. 01 and 02 use path DML on `` delta.`<path>` ``.
02 starts with an empty DataFrameWriter `.save` at the Volume path. 03–04
use SQL `CREATE` and fully qualified names. Bound paths and `LOCATION` use
`spark.sql`; `%sql` only for fixed names.

**Cleanup:** Module 5 `99 - Rideshare Project Cleanup and Reset.py` Level 1
clears `practice/` files (01 folders and `fare_log_delta/`). Notebook 02
setup `rm`s `fare_log_delta/`. Notebook 03 setup `DROP`s both 03 tables and
`rm`s only `external-tables/fare_external_lab` (not the external-location
root). Notebook 04 setup `DROP TABLE IF EXISTS fare_timetravel_lab`.
Level 4 `DROP CATALOG CASCADE` drops lab
**names**; it does **not** by itself delete 03's ADLS files.

## Notebook 01 — Parquet Rewrite vs Delta UPDATE

### Context

Isolated folders: why a one-row fare correction is a full Parquet rewrite,
then the same correction as a Delta `UPDATE`.

### Learning objectives

- Show why a one-row fare correction is a full Parquet rewrite
- Apply the same correction as a Delta `UPDATE` that records the change in
  `_delta_log`

### Lesson flow

Isolated `fare_correction_parquet/` vs `fare_correction_delta/` (do not
touch `fare_log_delta/`). Write 4 Parquet rows (1003 tip **6.00**, no
`_delta_log`) → business need (1003 → **10.00**, keep **4** rows) → Parquet
read/`when`/overwrite → Parquet limits (no transactional `UPDATE`; failed
writes can leave a bad folder) → same original rows as Delta (DV off) → path
`UPDATE` → verify → `ls` leftover files + `_delta_log` (do **not** open JSON;
do **not** name `add`/`remove`). Note: Volume folders so `ls` works; managed
tables such as `trip_enriched` are also Delta under `abfss://`.

### Expected state

- Output: `fare_correction_parquet/`, `fare_correction_delta/`
- Expected rows: **4** after the worked `UPDATE` (1003 tip **10.00**)

### Boundaries

No ACID, time travel, `DESCRIBE HISTORY`, `DELETE`, `MERGE`, `VACUUM`, DV
teaching.

### Next

`02 - Understanding the Delta Transaction Log`

## Notebook 02 — Understanding the Delta Transaction Log

### Context

Walk `_delta_log` commit by commit on a Volume folder — no catalog table.

### Learning objectives

- Walk `_delta_log` commit by commit (`protocol` / `metaData` /
  `commitInfo` / `add` / `remove`), reconstruct the current snapshot, and
  read `DESCRIBE HISTORY`

### Lesson flow

Create Volume folder `fare_log_delta/` (empty DataFrameWriter `.save`, empty
v0). Walk commits: v0 empty (`protocol`/`metaData`/`commitInfo`, typically no
data `.parquet`, Delta read **0**) → v1 `add` **1001–1003** from
`trips_extract` (**3**) → v2 `add` **1004** (**4**) → v3 `UPDATE` 1003
`remove`+`add` (**4**, leftover file may remain) → v4 `DELETE` **1002**
`remove`+`add` (**3**). Replay add/remove vs `ls` (snapshot ≠ leftover
files). `DESCRIBE HISTORY` on the path. Stop before time travel.

### Expected state

- Output: `fare_log_delta/`
- Expected rows: v0 **0**; v1 **3**; v2 **4**; v3 **4**; v4 **3**

### Boundaries

No `VERSION AS OF` / `TIMESTAMP AS OF` / `RESTORE` / `OPTIMIZE` / `VACUUM` /
checkpoints / DV teaching; no managed-vs-external proof; **no catalog
table**.

### Next

`03 - Managed vs External Delta Tables`

## Notebook 03 — Managed vs External Delta Tables

### Context

Self-contained managed vs external CREATE / DROP / re-register.

### Learning objectives

- Identify who chooses the storage location for a managed Delta table and
  for an external Delta table
- Show what happens to each table's data when you run `DROP TABLE`
- Register an external Delta table again using the files that remain

### Lesson flow

Self-contained original four rows (1003 stays **6.00**; 1001 stays **3.00**).
Setup prepares those trips, `fare_managed_lab`, `fare_external_lab`, and
`{url}/external-tables/fare_external_lab`, then resets the lab. Empty managed
`CREATE` (no `LOCATION`; Unity Catalog selects the storage location) + empty
external `CREATE … LOCATION` at that path → `INSERT` the same four trips into
both → compare `table_type` and `storage_path` in
`rideshare_dev.information_schema.tables` → `LIST` the external folder,
`DROP TABLE` both, `LIST` again (managed: active registration removed and
data marked for deletion; external: registration removed, files preserved) →
`CREATE TABLE … USING DELTA LOCATION` registers that existing folder again
(**4**) → summary of storage-location ownership and `DROP TABLE` behavior.

### Expected state

- Output: `rideshare_dev.processed.fare_managed_lab` is absent after `DROP`;
  `rideshare_dev.processed.fare_external_lab` is registered again at
  `{url}/external-tables/fare_external_lab`
- Expected rows: empty CREATE **0**; after INSERT **4**; after external
  re-register **4**

### Boundaries

No `UPDATE`, `DESCRIBE HISTORY`, `OPTIMIZE`, `VACUUM`, `VERSION AS OF` /
`RESTORE`; no `GRANT`, `SHOW TABLES DROPPED`, `UNDROP TABLE`, or
`RETAIN DROPPED` (Module 12); no Volume `LOCATION`.

### Next

`04 - Delta Time Travel and Restore`

## Notebook 04 — Delta Time Travel and Restore

### Context

Self-contained managed table: query a past snapshot and `RESTORE`.

### Learning objectives

- Query a past snapshot (`VERSION AS OF`, one PySpark `versionAsOf` read)
  and `RESTORE` it
- Recognize `TIMESTAMP AS OF` syntax; explain that historical access is
  bounded by retention and that `VACUUM` removes eligible files

### Lesson flow

Self-contained managed `fare_timetravel_lab` (no `LOCATION`). Build five
versions: CREATE → INSERT 1001–1003 → INSERT 1004 → UPDATE 1003 tip **10.00**
→ DELETE 1002. `%sql` HISTORY (`version`, `timestamp`, `operation`) on the
fixed table name. Time travel: `VERSION AS OF 2` vs current unchanged.
`TIMESTAMP AS OF` syntax only (`'<timestamp>'`; at-or-before). One PySpark
`versionAsOf` **2**. `RESTORE TO VERSION AS OF 3` (1002 back, tip **10.00**;
HISTORY shows `RESTORE` as a new version). Timestamp `RESTORE` syntax only.
Retention: 30-day history vs 7-day `VACUUM` eligibility; files stay until
`VACUUM`; `VERSION AS OF` can fail after those files are gone; do not run
`VACUUM`.

### Expected state

- Output: `rideshare_dev.processed.fare_timetravel_lab`
- Important values: after RESTORE TO VERSION AS OF 3, 1002 is back and 1003
  tip is **10.00**

### Boundaries

No executable `TIMESTAMP AS OF`, `CLONE`, CDF, JSON, `@v`, teaching-table
time travel, retention `ALTER`, PySpark `timestampAsOf` / `restoreToVersion`,
`VERSION AS OF 3` demo, leftover-file inventory, DV/`REORG` teaching. Do not
run `VACUUM`.

### Next

Module 11 `00 - Copy Fare DV Lab File`, then
`01 - Deletion Vectors, REORG TABLE, and VACUUM` (cleanup of obsolete data
and its effect on historical access — do not teach how cleanup works).

## Minimum privileges required

- Unity Catalog (no catalog / external-location / volume **CREATE** /
  **DROP** here — Module 5 already created those objects). **`MANAGE`** on
  the catalog or schema is not required:
  - **`USE CATALOG`** on **`rideshare_dev`**
  - **`USE SCHEMA`** on **`rideshare_dev.processed`**
  - **`READ VOLUME`** / **`WRITE VOLUME`** on
    **`rideshare_dev.processed.output_files`**
  - **`CREATE TABLE`** on **`rideshare_dev.processed`** (03–04)
  - **`CREATE EXTERNAL TABLE`**, **`READ FILES`**, and **`WRITE FILES`** on
    **`el_rideshare_dev`** (03 only)
  - Table owner **`SELECT`** / **`MODIFY`** on the lab tables this module
    creates (`RESTORE` needs **`MODIFY`**)
  - Session temp views for 03 inserts are allowed; that is not schema DDL
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
