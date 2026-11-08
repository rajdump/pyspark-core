# Module 11 — Delta Lake Transactions, Schema, and Maintenance

## Purpose

Maintain Delta tables after Module 10: clean up deletion vectors, compact
small files, and control how a table's schema accepts or changes with new
writes.

## Learning objectives

By the end of this module, you'll be able to:

- Explain how deletion vectors change `UPDATE` and `DELETE`, and remove old
  row data with `REORG TABLE ... APPLY (PURGE)` and `VACUUM`
- Compact small files with `OPTIMIZE`
- Predict which writes Delta schema enforcement accepts or rejects
- Evolve a schema with `mergeSchema`, type widening, and `overwriteSchema`

Auto compaction, target file size, `ZORDER`, liquid clustering, and
Predictive Optimization stay in Module 18. Production `MERGE` is Module 15.

## Prerequisites

Module 10 — Delta Lake Foundations. You need catalog `rideshare_dev`, schema
`processed`, and external location `el_rideshare_dev` from Module 5.

## Dataset

Lab Parquet and object locations:
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md)
(Module 11). `{url}` is the `url` of `el_rideshare_dev`.

- Notebooks **00–02**: `fare_dv_lab` from `data/lab/fare_dv_lab.parquet`;
  DML uses only `row_id` and `passenger_fare`.
- Notebook **03**: `fare_schema_lab` (`row_id bigint`, `business string`,
  `passenger_fare double`).
- Notebook **04**: `fare_evolution_lab` (same columns; starts with rows
  **1**, **2**, **3**, **5**, **6**, as notebook **03** ended) and
  `fare_widening_lab` (`trip_count int`, `business string`).
- Notebook **05**: the four-row extract (`trip_id` **1001–1004**) from the
  Module 10 README Dataset.

Cleanup: each notebook except **02** drops or replaces its table at the
start; `DROP TABLE` does not delete external-table files.

## Notebook 00 — Copy Fare DV Lab File

### Context

Setup for notebook **01**: copy the lab Parquet and convert it to Delta.

### Learning objectives

- Convert a Parquet folder to Delta

### Lesson flow

Drop leftovers → copy `fare_dv_lab.parquet` → `LIST` → `CONVERT TO DELTA` →
`LIST`. Open from the course Git folder; no `CREATE TABLE`.

### Expected state

- Input: `data/lab/fare_dv_lab.parquet`
- Output: `{url}/external-tables/fare_dv_lab` as a Delta folder

### Next

`01 - Deletion Vectors, REORG TABLE, and VACUUM`

## Notebook 01 — Deletion Vectors, REORG TABLE, and VACUUM

### Context

See how deletion vectors change `UPDATE` and `DELETE`, then remove the old
row data for good.

### Learning objectives

- Compare an `UPDATE` with deletion vectors off and on
- See how a `DELETE` with deletion vectors marks a row instead of rewriting
  a file
- Remove old row data with `REORG TABLE ... APPLY (PURGE)` and `VACUUM`

### Lesson flow

Register table (DV and auto compaction off) → `UPDATE` with DV off →
`UPDATE` with DV on → `DELETE` → `VACUUM` → `REORG ... APPLY (PURGE)` →
`VACUUM` again. First cell: title, DV context, learning objectives only —
no Reads / Writes / Prerequisites.

### Expected state

- Input: `{url}/external-tables/fare_dv_lab` from notebook **00**
- Output: `rideshare_dev.processed.fare_dv_lab`
- Important values (in this lab): the DV-off `UPDATE` rewrites the whole
  file; the DV-on `UPDATE` adds a one-row file and a `.bin`; the first
  `VACUUM` keeps the file with the DV; after `REORG` and the second
  `VACUUM`, no `.bin` remains

### Boundaries

Do not `rm` notebook **00**'s folder; notebook **02** continues on it.

### Next

`02 - Compacting Small Files with OPTIMIZE`

## Notebook 02 — Compacting Small Files with OPTIMIZE

### Context

Compact the small files left on notebook **01**'s table, then remove the
replaced files.

### Learning objectives

- Merge small files into larger files with `OPTIMIZE`
- See that each `INSERT` in this lab creates a new small file
- See that `OPTIMIZE` doesn't always merge every file

### Lesson flow

`OPTIMIZE` → `VACUUM` → two `INSERT`s → `OPTIMIZE` again → `VACUUM` again.

### Expected state

- Input: `rideshare_dev.processed.fare_dv_lab` after notebook **01**
- Output: the same table with **4** new rows
- Important values (in this lab): the second `OPTIMIZE` merges only the two
  new small files

### Next

`03 - Schema Enforcement`

## Notebook 03 — Schema Enforcement

### Context

Append five DataFrames to a small table and see which writes Delta accepts.

### Learning objectives

- See which writes Delta accepts and which it rejects
- Check that a rejected write leaves the table unchanged

### Lesson flow

Same schema → extra column → missing column → different column order →
wrong type → history and schema check.

### Expected state

- Output: `rideshare_dev.processed.fare_schema_lab`
- Expected failure: step **2** (extra column) and step **5** (text
  `passenger_fare`); neither adds a history version

### Next

`04 - Schema Evolution`

## Notebook 04 — Schema Evolution

### Context

Rerun schema changes with `mergeSchema`, type widening, and
`overwriteSchema`. Scenario **3** needs Databricks Runtime 15.4 LTS or
above.

### Learning objectives

- Add a column during a write with `mergeSchema`
- Widen a column type with type widening
- Replace the schema and data with `overwriteSchema`

### Lesson flow

Extra column → renamed column → type widening → incompatible type →
`overwriteSchema`.

### Expected state

- Output: `rideshare_dev.processed.fare_evolution_lab` and
  `rideshare_dev.processed.fare_widening_lab`
- Expected failure: step **1** and step **2** before `mergeSchema`; step
  **3** before type widening is on; step **4** even with `mergeSchema`;
  step **5** without `overwriteSchema`

### Next

`05 - Introductory MERGE`

## Notebook 05 — Introductory MERGE

### Context

Update a matched row and insert a new one with `MERGE`. Notebook not yet
written.

### Learning objectives

- Apply an introductory `MERGE` (matched update and not-matched insert)

### Lesson flow

Create table with trips **1001–1003** → `MERGE` (update 1003, insert 1004) →
check.

### Expected state

- Output: `rideshare_dev.processed.fare_maint_lab` at
  `{url}/external-tables/fare_maint_lab`

### Next

Module 12 — Unity Catalog and Data Governance.

## Minimum privileges required

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** and
  **`CREATE TABLE`** on `rideshare_dev.processed`; **`CREATE EXTERNAL
  TABLE`**, **`READ FILES`**, and **`WRITE FILES`** on `el_rideshare_dev`;
  owner **`SELECT`** / **`MODIFY`** on the lab tables this module creates
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
