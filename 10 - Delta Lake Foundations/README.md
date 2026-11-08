# Module 10 — Delta Lake Foundations

## Purpose

Learn what a Delta table is and how it records changes. Compare managed and
external tables, query and restore earlier versions, and see why a restore
fails once `VACUUM` has deleted the old data files.

## Learning objectives

By the end of this module, you'll be able to:

- Explain how Delta records a row change compared with rewriting Parquet
- Read the transaction log and table history
- Compare managed and external tables on storage and `DROP TABLE`
- Query and restore earlier versions of a table
- Explain how `VACUUM` limits what can be restored

Deletion vectors, `OPTIMIZE`, and schema changes are Module 11. Dropped-table
recovery and grants are Module 12.

## Prerequisites

Module 9 — Spark SQL and DataFrame Interoperability. This module uses the
Module 5 catalog `rideshare_dev`, schema `processed`, volume
`processed.output_files`, and external location `el_rideshare_dev`.

## Dataset

A four-row handmade extract, not the source files. Object locations:
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md)
(Module 10).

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
| 1002 | SHARED | cash | 15.00 | 0.00 | 02, 04, 05: deleted |
| 1003 | PREMIUM | card | 40.00 | 6.00 | 01, 02, 04: tip → **10.00** |
| 1004 | STANDARD | wallet | 25.00 | 2.50 | 02, 04: second write |

Each notebook resets its own folder or table at the start, so it can be
rerun.

## Notebook 01 — Parquet Rewrite vs Delta UPDATE

### Context

Correct one fare in Parquet and in Delta, and compare the two.

### Learning objectives

- Show why a one-row correction is a full Parquet rewrite
- Apply the same correction as a Delta `UPDATE` recorded in `_delta_log`

### Lesson flow

Parquet write → read, modify, overwrite → `UPDATE` on Parquet fails → same
rows as Delta → Delta `UPDATE` → list the folder and `_delta_log`.

### Expected state

- Output: Volume folders `fare_correction_parquet/` and
  `fare_correction_delta/`
- Expected rows: **4**; trip 1003 tip **10.00**
- Expected failure: `UPDATE` on the Parquet path

### Next

`02 - Understanding the Delta Transaction Log`

## Notebook 02 — Understanding the Delta Transaction Log

### Context

Walk the transaction log one commit at a time.

### Learning objectives

- Identify the actions in a log file: `protocol`, `metaData`, `commitInfo`,
  `add`, and `remove`
- Reconstruct the current snapshot from `add` / `remove` and compare it with
  the folder
- Read `DESCRIBE HISTORY`

### Lesson flow

Empty table → insert → insert → `UPDATE` → `DELETE`, reading each commit's
JSON → replay `add` / `remove` → `DESCRIBE HISTORY`.

### Expected state

- Output: Volume folder `fare_log_delta/`
- Expected rows: v0 **0**; v1 **3**; v2 **4**; v3 **4**; v4 **3**

### Next

`03 - Managed vs External Delta Tables`

## Notebook 03 — Managed vs External Delta Tables

### Context

Compare where managed and external tables store data and what `DROP TABLE`
removes.

### Learning objectives

- Create a managed and an external table and compare their storage
- Explain what `DROP TABLE` does to each
- Register an external table again over its existing files

### Lesson flow

Create both tables → insert → compare storage → `DROP TABLE` both → list the
external folder → register it again → `DESCRIBE TABLE` / `EXTENDED` /
`DETAIL`.

### Expected state

- Output: `fare_managed_lab` is gone after `DROP`; `fare_external_lab` is
  registered again over its folder
- Expected rows: **4** after `INSERT`; **4** after registering again

### Next

`04 - Delta Time Travel and Restore`

## Notebook 04 — Delta Time Travel and Restore

### Context

Read and restore earlier versions of a managed table.

### Learning objectives

- Inspect a table's version history
- Query an earlier version by version number or timestamp
- Restore a table to an earlier version

### Lesson flow

Four writes → `DESCRIBE HISTORY` → `VERSION AS OF` → `TIMESTAMP AS OF` →
`RESTORE` → history shows the restore.

### Expected state

- Output: `rideshare_dev.processed.fare_timetravel_lab`
- Important values: version 2 has trip 1003 tip **6.00**; version 3 has
  **10.00**; after `RESTORE TO VERSION AS OF 3`, trip 1002 is back

### Next

`05 - Delta Retention and VACUUM`

## Notebook 05 — Delta Retention and VACUUM

### Context

Restore a version, remove its data file with `VACUUM`, and see the same
restore fail.

### Learning objectives

- Restore an earlier version while its data file still exists
- See why `VACUUM` with a short retention is blocked by default
- Explain why a version can't be restored after `VACUUM` deletes its file

### Lesson flow

Insert → delete → restore → `VACUUM` blocked → turn the check off → delete
again → `VACUUM` → restore fails → turn the check back on.

### Expected state

- Output: `rideshare_dev.processed.fare_retention_lab`
- Expected rows: **4** after the first `RESTORE`; **3** after the second
  `DELETE`
- Expected failure: `VACUUM ... RETAIN 0 HOURS` while the retention check is
  on; `RESTORE TO VERSION AS OF 1` after `VACUUM`

### Boundaries

`RETAIN 0 HOURS` is for this lab only.

### Next

Module 11 `00 - Copy Fare DV Lab File`, then
`01 - Deletion Vectors, REORG TABLE, and VACUUM`.

## Minimum privileges required

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** and
  **`CREATE TABLE`** on `rideshare_dev.processed`; **`READ VOLUME`** /
  **`WRITE VOLUME`** on `rideshare_dev.processed.output_files` (01–02);
  **`CREATE EXTERNAL TABLE`**, **`READ FILES`**, and **`WRITE FILES`** on
  `el_rideshare_dev` (03 only)
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
