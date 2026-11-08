# Module 10 — Delta Lake Foundations

## Purpose

Understand what a Delta table is, how it tracks versions, how managed and
external tables differ, how historical states can be queried and restored,
and why that restore fails after the historical data files are removed.

## Learning objectives

By the end of this module, you'll be able to:

- Show why a one-row fare correction is a full Parquet rewrite, and apply the
  same correction as a Delta `UPDATE` that records the change in `_delta_log`
- Explore `_delta_log` commit by commit, identify its actions (`protocol` /
  `metaData` / `commitInfo` / `add` / `remove`), reconstruct the current
  snapshot from `add` / `remove`, and read `DESCRIBE HISTORY` (`version`,
  `timestamp`, `operation`, `operationMetrics`)
- Contrast managed and external Unity Catalog tables on who chooses the
  storage location, what `DROP TABLE` does to the data, and how an external
  table is registered again from its existing files
- Query a past snapshot by version (`VERSION AS OF`, one PySpark
  `versionAsOf` read) or by timestamp (`TIMESTAMP AS OF`), and `RESTORE`
  it
- Restore an earlier version while its data file still exists, see why a
  short `VACUUM` is blocked, and explain why that version cannot be
  restored after `VACUUM` deletes its data file

This module does not teach deletion vectors, `REORG TABLE`, or `MERGE` —
those are Module 11. A first `OPTIMIZE` that compacts
small files is also Module 11. Auto compaction, `ZORDER`, liquid
clustering, and Predictive Optimization stay in Module 18. Grants,
`SHOW TABLES DROPPED`, `UNDROP TABLE`, and `RETAIN DROPPED` are Module 12.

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
tables, or `curated/`. Notebooks **03**, **04**, and **05** are
self-contained (they do not require 01 folders, `fare_log_delta/`, or each
other's tables).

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
| 1002 | SHARED | cash | 15.00 | 0.00 | 02, 04, and 05: deleted |
| 1003 | PREMIUM | card | 40.00 | 6.00 | Worked `UPDATE` in 01, 02, and 04: tip → **10.00** |
| 1004 | STANDARD | wallet | 25.00 | 2.50 | 02 and 04: second write |

First Delta writes in **01–02**: deletion vectors **off**. Ignore `.crc`
files in listings.

Object locations:
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md)
(Module 10 — Delta Lake Foundations). `{url}` is the `url` column from
`DESCRIBE EXTERNAL LOCATION el_rideshare_dev` (strip a trailing slash).

No `saveAsTable` in **01–02**. 01 and 02 use path DML on `` delta.`<path>` ``.
02 starts with an empty DataFrameWriter `.save` at the Volume path. 03–05
use SQL `CREATE` and fully qualified names. Bound paths and `LOCATION` use
`spark.sql`; `%sql` only for fixed names.

**Cleanup:** Module 5 `99 - Rideshare Project Cleanup and Reset.py` Level 1
clears `practice/` files (01 folders and `fare_log_delta/`). Notebook 02
setup removes `fare_log_delta/`. Notebook 03 setup drops both 03 tables and
removes only `external-tables/fare_external_lab`, leaving the
external-location root in place. Notebook 04 setup runs `DROP TABLE IF
EXISTS fare_timetravel_lab`. Notebook 05 setup runs `DROP TABLE IF EXISTS
fare_retention_lab`. Level 4 `DROP CATALOG CASCADE` drops the lab names
and leaves notebook 03's ADLS files in place.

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
read/`when`/overwrite (not transactional; a failed write can leave a bad
folder) → `UPDATE` on the Parquet path fails → same original rows as Delta
(DV off) → path `UPDATE` → verify → `ls` leftover files + `_delta_log`
(do **not** open JSON; do **not** name `add`/`remove`). Note: Volume
folders so `ls` works; managed tables such as `trip_enriched` are also
Delta, but Unity Catalog manages their storage locations.

### Expected state

- Output: `fare_correction_parquet/`, `fare_correction_delta/`
- Expected rows: **4** after the worked `UPDATE` (1003 tip **10.00**)
- Expected failure: `UPDATE` on the Parquet path (Parquet has no row-level
  `UPDATE`)

### Boundaries

No ACID, time travel, `DESCRIBE HISTORY`, `DELETE`, `MERGE`, `VACUUM`, DV
teaching.

### Next

`02 - Understanding the Delta Transaction Log`

## Notebook 02 — Understanding the Delta Transaction Log

### Context

Walk `_delta_log` commit by commit on a Volume folder — no catalog table.

### Learning objectives

- Explore the `_delta_log` folder and its numbered JSON log files
- Identify the actions in a log file: `protocol`, `metaData`, `commitInfo`,
  `add`, and `remove`
- Reconstruct the current snapshot by replaying `add` / `remove` and compare
  it with the files in the folder
- Use `DESCRIBE HISTORY` to inspect `version`, `timestamp`, `operation`, and
  `operationMetrics`

### Lesson flow

Create Volume folder `fare_log_delta/` (empty DataFrameWriter `.save`, empty
v0; deletion vectors off, optimized writes on). Read each commit's JSON with
`spark.read.json`. Walk commits: v0 empty (`protocol` / `metaData` /
`commitInfo`, typically no data `.parquet`, Delta read **0**) → v1 `add`
**1001–1003** from `trips_extract` (**3**) → v2 `add` **1004** (**4**) →
v3 `UPDATE` 1003 `remove`+`add` (**4**, leftover file may remain) → v4
`DELETE` **1002** `remove`+`add` (**3**). Replay add/remove vs `ls`
(snapshot ≠ leftover files). `DESCRIBE HISTORY` on the path. Stop before
time travel.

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

- Create a managed table and an external table, and compare where their
  data is stored
- Explain what `DROP TABLE` does to each type of table
- Re-register an external table over its existing data files
- Compare `DESCRIBE TABLE`, `DESCRIBE EXTENDED`, and `DESCRIBE DETAIL` on
  that external table

### Lesson flow

Self-contained original four rows (1003 stays **6.00**; 1001 stays **3.00**).
Setup prepares those trips, `fare_managed_lab`, `fare_external_lab`, and
`{url}/external-tables/fare_external_lab`, then resets the lab. Empty managed
`CREATE` (no `LOCATION`; Unity Catalog selects the storage location) + empty
external `CREATE … LOCATION` at that path → `INSERT` the same four trips into
both → compare `table_type` and `storage_path` in
`rideshare_dev.information_schema.tables` → `LIST` the external folder →
`DROP TABLE` both → query `information_schema` again (neither name is
registered; managed data is marked for deletion; external files remain) →
`LIST` the external folder again →
`CREATE TABLE … USING DELTA LOCATION` registers that existing folder again
(**4**) → `DESCRIBE TABLE`, `DESCRIBE EXTENDED`, and `DESCRIBE DETAIL` on
`fare_external_lab` → summary of storage-location ownership and
`DROP TABLE` behavior.

### Expected state

- Output: `rideshare_dev.processed.fare_managed_lab` is absent after `DROP`;
  `rideshare_dev.processed.fare_external_lab` is registered again at
  `{url}/external-tables/fare_external_lab`
- Expected rows: after INSERT **4**; after external
  re-register **4**

### Boundaries

No `UPDATE`, `DESCRIBE HISTORY`, `OPTIMIZE`, `VACUUM`, `VERSION AS OF` /
`RESTORE`; no `GRANT`, `SHOW TABLES DROPPED`, `UNDROP TABLE`, or
`RETAIN DROPPED` (Module 12); no Volume `LOCATION`.

### Next

`04 - Delta Time Travel and Restore`

## Notebook 04 — Delta Time Travel and Restore

### Context

Self-contained managed table: inspect its history, read an earlier version,
and restore that version.

### Learning objectives

- Inspect the version history of a Delta table
- Query an earlier version by version number or by timestamp
- Restore the table to an earlier version

### Lesson flow

Self-contained managed `fare_timetravel_lab` (no `LOCATION`). `%sql` drops
and creates the table, so history starts at version 0. The next four
operations are versions 1–4: INSERT 1001–1003 → INSERT 1004 → UPDATE 1003
tip **10.00** → DELETE 1002. `%sql` `DESCRIBE HISTORY` returns `version`,
`timestamp`, and `operation` on the fixed table name. `VERSION AS OF 2`
(before the tip update; **4** rows, tip **6.00**) compared with the current
table, which stays on version 4. `TIMESTAMP AS OF` version 3's commit time
(after the tip update, before the delete; **4** rows, tip **10.00**). One
PySpark `versionAsOf` **2**. `RESTORE TO VERSION AS OF 3` (1002 back, tip
**10.00**). `DESCRIBE HISTORY` shows `RESTORE` as a new version. Timestamp
`RESTORE` is syntax only.

### Expected state

- Output: `rideshare_dev.processed.fare_timetravel_lab`
- Important values: `VERSION AS OF 2` has **4** rows and 1003 tip **6.00**;
  `TIMESTAMP AS OF` version 3 has **4** rows and 1003 tip **10.00**; after
  `RESTORE TO VERSION AS OF 3`, 1002 is back and 1003 tip is **10.00**

### Boundaries

No `CLONE`, CDF, JSON, `@v`, teaching-table time travel, retention `ALTER`,
a retention lesson, PySpark `timestampAsOf` / `restoreToVersion`, a
`VERSION AS OF 3` read, leftover-file inventory, or DV/`REORG` teaching.
Timestamp `RESTORE` is syntax only. Do not run `VACUUM`.

### Next

`05 - Delta Retention and VACUUM`

## Notebook 05 — Delta Retention and VACUUM

### Context

Self-contained managed table: restore a version while its data file exists,
then remove that file with a lab-only `VACUUM` and show the same restore
fails.

### Learning objectives

- Restore an earlier version while its data file still exists
- See why `VACUUM` with a short retention is blocked by default
- Explain why a version can't be restored after `VACUUM` deletes its data
  file

### Lesson flow

Self-contained managed `fare_retention_lab` (no `LOCATION`). Deletion
vectors off and optimized writes on, so the four trips land in one file.
`%sql` drops and creates the table (version 0) and inserts trips 1001–1004
(version 1). `DELETE` 1002 (version 2). `RESTORE TO VERSION AS OF 1`
succeeds and commits version 3 (1002 back). `VACUUM ... RETAIN 0 HOURS`
fails while `spark.databricks.delta.retentionDurationCheck.enabled` is
true. `SET` that conf to `false`. `DELETE` 1002 again (version 4), so the
version 1 file is no longer in use. `VACUUM ... RETAIN 0 HOURS` removes
that file (`VACUUM START` and `VACUUM END` in history; version 1 stays in
the log). `RESTORE TO VERSION AS OF 1` fails because the data file is gone.
`SET` the conf back to `true`.

### Expected state

- Output: `rideshare_dev.processed.fare_retention_lab`
- Important values: after the first `RESTORE`, **4** rows including 1002;
  after the second `DELETE`, **3** rows
- Expected failure: `VACUUM ... RETAIN 0 HOURS` while the retention check
  is enabled ("Are you sure you would like to vacuum files with such a low
  retention period?"); `RESTORE TO VERSION AS OF 1` after the second
  `VACUUM` ("Tried to Restore the table to a previous state where files
  have been deleted manually or by VACUUM")

### Boundaries

No `REORG`, deletion-vector maintenance, `OPTIMIZE`, `MERGE`, or changes
to `delta.logRetentionDuration` / `delta.deletedFileRetentionDuration`.
No `spark.sql.files.ignoreMissingFiles`. `RETAIN 0 HOURS` is lab-only.

### Next

Module 11 `00 - Copy Fare DV Lab File`, then
`01 - Deletion Vectors, REORG TABLE, and VACUUM`.

## Minimum privileges required

- Unity Catalog (no catalog / external-location / volume **CREATE** /
  **DROP** here — Module 5 already created those objects). **`MANAGE`** on
  the catalog or schema is not required:
  - **`USE CATALOG`** on **`rideshare_dev`**
  - **`USE SCHEMA`** on **`rideshare_dev.processed`**
  - **`READ VOLUME`** / **`WRITE VOLUME`** on
    **`rideshare_dev.processed.output_files`**
  - **`CREATE TABLE`** on **`rideshare_dev.processed`** (03–05)
  - **`CREATE EXTERNAL TABLE`**, **`READ FILES`**, and **`WRITE FILES`** on
    **`el_rideshare_dev`** (03 only)
  - Table owner **`SELECT`** / **`MODIFY`** on the lab tables this module
    creates (`RESTORE` needs **`MODIFY`**)
  - Session temp views for 03 inserts are allowed; that is not schema DDL
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
