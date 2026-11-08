# Module 11 — Delta Lake Transactions, Schema, and Maintenance

## Purpose

Apply deletion-vector maintenance, compaction of small files with
`OPTIMIZE`, schema change, and introductory `MERGE` after the foundations
module.

## Learning objectives

By the end of this module, you'll be able to:

- Compare `UPDATE` with and without **deletion vectors**, then physically
  remove old row bytes with `REORG TABLE ... APPLY (PURGE)` and `VACUUM`
- Compact small files with `OPTIMIZE`, then remove the replaced files with
  `VACUUM`
- See which writes Delta accepts and which it rejects, and check that a
  rejected write leaves the table unchanged
- Evolve a schema with `mergeSchema`, type widening, and `overwriteSchema`
- Apply an introductory `MERGE` (matched update and not-matched insert)

This module's `OPTIMIZE` only compacts small files on the deletion-vector
lab table. Auto compaction, target file size, `ZORDER`, liquid clustering,
and Predictive Optimization stay in Module 18. Production incremental
`MERGE` is Module 15. Grants are Module 12.

## Prerequisites

Complete Module 10 notebooks **`01`–`05`**. You need the Module 5 platform
(not the teaching pipeline tables):

| Asset | Notes | Source |
|---|---|---|
| Catalog `rideshare_dev`; schema `processed` | Course catalog | Module 5 `01 - Unity Catalog Volumes and Data Landing.py` |
| External location `el_rideshare_dev` | Table `LOCATION` | Module 5 `01 - Unity Catalog Volumes and Data Landing.py` |

Module 10 `05 - Delta Retention and VACUUM` removes one historical file
with `VACUUM`, and that `RESTORE` then fails. Notebook **01** is the first
cleanup on an external table so `LIST` works.

Does **not** read or mutate `trip_enriched`, `trip_driver_assignment`, KPI
tables, or `curated/`.

## Dataset

Notebooks **00–02** use the lab Parquet in
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md)
(Module 11) so a one-row rewrite is visible on `LIST` / `DESCRIBE HISTORY`
— not the handmade extract and not the 100-row source files.

Notebook **01** DML uses `row_id` and `passenger_fare` from that file.
Notebook **02** continues on that same table: `OPTIMIZE`, `VACUUM`, two
inserts of two new rows each (only `row_id` and `passenger_fare` set),
`OPTIMIZE` again, then `VACUUM`. Do not invent extra columns. New IDs and
fare values live in the notebook, not here.

Notebook **03** creates its own managed table. It does not use notebooks
**00–02** or the handmade extract. Columns:

```text
row_id bigint
business string
passenger_fare double
```

Notebook **04** creates its own managed tables. It does not use notebook
**03**'s table. `fare_evolution_lab` starts with the same three columns and
the rows notebook **03** ended with (`row_id` **1**, **2**, **3**, **5**,
**6**). `fare_widening_lab` is a separate two-column table (`trip_count
int`, `business string`).

Notebook **05** uses the same handmade extract as Module 10
(`trip_id` **1001–1004**). Columns from `trip.service_type` and `payment`
(no `driver_payout_amount` on first write). `service_type` uppercase;
`payment_method` lowercase.

```text
trip_id bigint
service_type string
payment_method string
base_fare_amount decimal(10,2)
tip_amount decimal(10,2)
```

| trip_id | service_type | payment_method | base_fare_amount | tip_amount | Lab use |
|---|---|---|---:|---:|---|
| 1001 | STANDARD | card | 20.00 | 3.00 | 05 present |
| 1002 | SHARED | cash | 15.00 | 0.00 | 05 present |
| 1003 | PREMIUM | card | 40.00 | 6.00 | 05 `MERGE` → **10.00** |
| 1004 | STANDARD | wallet | 25.00 | 2.50 | 05 `MERGE` insert |

First write in **05**: deletion vectors **off**.
Notebook **01**
sets deletion vectors and auto compaction **off** after registering
notebook **00**'s table, then turns deletion vectors on in Step 2 (auto
compaction off is lab control, not taught). Ignore `.crc` files
in listings.

Object locations:
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md)
(Module 11 — Delta Lake Transactions, Schema, and Maintenance). `{url}` is
the `url` column from `DESCRIBE EXTERNAL LOCATION el_rideshare_dev` (strip
a trailing slash).

| Notebook | Object |
|---|---|
| 00 | `data/lab/fare_dv_lab.parquet` → `{url}/external-tables/fare_dv_lab`, then `CONVERT TO DELTA` |
| 01–02 | `rideshare_dev.processed.fare_dv_lab` at `{url}/external-tables/fare_dv_lab` |
| 03 | `rideshare_dev.processed.fare_schema_lab` (managed; no `LOCATION`) |
| 04 | `fare_evolution_lab` and `fare_widening_lab` (managed; no `LOCATION`) |
| 05 | `rideshare_dev.processed.fare_maint_lab` at `{url}/external-tables/fare_maint_lab` |

External table (not a Volume path). Bound `LOCATION` uses `spark.sql`;
`%sql` only for fixed names. Do not `CREATE TABLE` at a Volume path.

**Cleanup:** **00** `DROP`s leftover `fare_dv_lab` and `rm`s its folder
before copy. **01** and **02** must not `rm` that folder. **03** starts
with `DROP TABLE IF EXISTS` on `fare_schema_lab`. **04** uses
`CREATE OR REPLACE` on `fare_evolution_lab` and `fare_widening_lab`. **05**
setup `DROP`s `fare_maint_lab` and `rm`s its folder.
`DROP TABLE` does not delete external-table files.
Module 5 `99` Level 1 does not clear `external-tables/` (same as Module 10
notebook 03).

## Notebook 00 — Copy Fare DV Lab File

### Context

Setup for notebook **01**. Open from the course Git folder.

### Learning objectives

- Convert a Parquet folder to Delta

### Lesson flow

`DROP TABLE IF EXISTS fare_dv_lab`; `rm` the destination folder; copy
`fare_dv_lab.parquet`; `LIST`; `CONVERT TO DELTA`; `LIST`. Do not
`CREATE TABLE`.

### Expected state

- Input: `data/lab/fare_dv_lab.parquet`
- Output: `{url}/external-tables/fare_dv_lab` converted to Delta. See
  Dataset.

### Boundaries

No DV teaching, `UPDATE`, `VACUUM`, `OPTIMIZE`.

### Next

`01 - Deletion Vectors, REORG TABLE, and VACUUM`

## Notebook 01 — Deletion Vectors, REORG TABLE, and VACUUM

### Context

First cleanup of obsolete physical data on **00**'s large external table,
after Module 10 `05 - Delta Retention and VACUUM`.

### Learning objectives

- Compare an `UPDATE` with deletion vectors off and on
- See how a `DELETE` with deletion vectors marks a row instead of rewriting
  a file
- Use `REORG TABLE ... APPLY (PURGE)` to rewrite files that have deletion
  vectors
- Use `VACUUM` to delete files the table no longer uses

### Lesson flow

Works on **00**'s large external `fare_dv_lab` (not `fare_maint_lab` /
`fare_timetravel_lab`; do not `rm` **00**'s folder). Two tracked rows (IDs
in the notebook). **0** Register **00**'s folder; deletion vectors and auto
compaction **off** (control, not taught). **1** `UPDATE` with DV off.
**2** DV on; `UPDATE` the same row. **3** `DELETE` the other row.
**4** `VACUUM RETAIN 0 HOURS` with the retention check off. **5** `REORG
TABLE ... APPLY (PURGE)`. **6** `VACUUM` again. Steps **1**–**6** each end with
`LIST` and `DESCRIBE HISTORY` (`operationMetrics`). Clean up turns the retention
check back on. First cell: title, DV context, learning objectives only —
no Reads / Writes / Prerequisites.

### Expected state

- Input: **00**'s folder `{url}/external-tables/fare_dv_lab`
- Output: `rideshare_dev.processed.fare_dv_lab` at that location. DML uses
  `row_id` and `passenger_fare` from the lab file only.
- Important values (in this lab): the DV-off `UPDATE` rewrites the whole
  file; the DV-on `UPDATE` adds a one-row file and a `.bin`; the `DELETE`
  adds no data file; the first `VACUUM` keeps the file with the DV; after
  `REORG` and the second `VACUUM`, no `.bin` remains

### Boundaries

No `OPTIMIZE`, auto-compact teaching, `VERSION AS OF` / `RESTORE`, `MERGE`,
other `REORG` `APPLY` clauses, or partition `WHERE`. Do not `rm` **00**'s
folder.

### Next

`02 - Compacting Small Files with OPTIMIZE`

## Notebook 02 — Compacting Small Files with OPTIMIZE

### Context

Compact the small files left on notebook **01**'s table.

### Learning objectives

- Merge small files into larger files with `OPTIMIZE`
- See that each `INSERT` in this lab creates a new small file
- See that `OPTIMIZE` doesn't always merge every file
- Remove the replaced files with `VACUUM`

### Lesson flow

Same table and folder as notebook **01**. Do not `DROP` the table and do
not `rm` the folder. `LIST` (note file sizes). **1** `OPTIMIZE`; `LIST`
still shows the replaced files; history shows files removed and added.
**2** `VACUUM RETAIN 0 HOURS` with the retention safety check off. **3** Two
`INSERT`s of two rows each (`row_id`, `passenger_fare` only); in this lab
each adds a small file. **4** `OPTIMIZE` again; in this lab it merges only
the two new small files. **5** `VACUUM` again; `LIST` shows only files the
table still uses. After each `OPTIMIZE` and `VACUUM`, read the latest
history row (`removed_files`, `deletedFiles`, `added_files`). Clean up
turns the check back on.

### Expected state

- Input: `rideshare_dev.processed.fare_dv_lab` after notebook **01**
- Output: the same table at `{url}/external-tables/fare_dv_lab`. The
  inserts add **4** rows. `VACUUM` removes the files `OPTIMIZE` replaced.

### Boundaries

No optimized writes, auto compaction, target file size, `ZORDER`, liquid
clustering, Predictive Optimization, `REORG`, or `rm` of the folder.

### Next

`03 - Schema Enforcement`

## Notebook 03 — Schema Enforcement

### Context

This notebook creates its own small table. It doesn't need notebooks
**00–02**.

### Learning objectives

- See which writes Delta accepts and which it rejects
- Check that a rejected write leaves the table unchanged

### Lesson flow

**0** `DROP TABLE IF EXISTS`, then `CREATE` `row_id`, `business`, and
`passenger_fare`. `DESCRIBE TABLE`. Each append runs through a `try_append`
helper (`saveAsTable` append, no options) that prints the error type and
first line instead of stopping the notebook. **1** Append rows whose columns and
types match the table. **2** Append a row that adds `tip_amount`. A
rejected write doesn't add a version. **3** Append a row without
`passenger_fare`. **4** Append the same columns in a different order.
**5** Append a row where `passenger_fare` is text. Then `SELECT`, the
full history, and `DESCRIBE TABLE`. The summary is written from the run.

### Expected state

- Output: `rideshare_dev.processed.fare_schema_lab` (managed; no
  `LOCATION`)
- Expected failure: the extra-column append in step **2** and the text
  `passenger_fare` append in step **5** are rejected and do not add a
  history version

### Boundaries

No `ADD COLUMN`, `mergeSchema`, `NOT NULL`, `CHECK`, column mapping,
`DROP COLUMN`, `MERGE`, DV, or `OPTIMIZE`.

### Next

`04 - Schema Evolution`

## Notebook 04 — Schema Evolution

### Context

This notebook creates its own tables. It doesn't need notebook **03**.
Scenario **3** needs Databricks Runtime 15.4 LTS or above.

### Learning objectives

- Add a new column during a write with `mergeSchema`
- See what `mergeSchema` does with a renamed column
- Widen a column type with type widening
- See that `mergeSchema` doesn't fix an incompatible type
- Replace the schema and the data with `overwriteSchema`

### Lesson flow

**Setup** `CREATE OR REPLACE` `fare_evolution_lab` with `row_id`,
`business`, `passenger_fare` and insert the five rows notebook **03**
ended with. Run cell by cell: failing writes are not caught. Scenarios
**1**, **2**, **4**, and **5** reset that table the same way. **1** Append
notebook **03**'s extra-column `tip_amount` row without `mergeSchema`,
then with it. **2** Reset; append a renamed `fare` column without
`mergeSchema`, then with it. **3** On `fare_widening_lab` (`trip_count
INT`), append a `BIGINT` too large for `INT` with `mergeSchema`, enable
type widening, then append again. **4** Reset; append notebook **03**'s
text `passenger_fare` row with `mergeSchema`. **5** Reset; overwrite with
`DECIMAL(10,2)` `passenger_fare` without `overwriteSchema`, then with it.
The summary is written from the run.

### Expected state

- Output: `rideshare_dev.processed.fare_evolution_lab` and
  `rideshare_dev.processed.fare_widening_lab` (managed; no `LOCATION`)
- Expected failure: the extra-column append in step **1** before
  `mergeSchema`; the renamed-column append in step **2** before
  `mergeSchema`; the first type-widening append in step **3** before the
  table property is on; the incompatible-type append in step **4**; the
  overwrite without `overwriteSchema` in step **5**

### Boundaries

No `ALTER TABLE ADD COLUMN`, column mapping, `DROP COLUMN`,
identity/generated columns, `MERGE`, DV, or `OPTIMIZE`.

### Next

`05 - Introductory MERGE`

## Notebook 05 — Introductory MERGE

### Context

Matched update and not-matched insert — not production incremental `MERGE`.

### Learning objectives

- Apply an introductory `MERGE` (matched update and not-matched insert)

### Lesson flow

DV off. **0** `CREATE` + `INSERT` **1001–1003** only (**3** rows; 1003 tip
**6.00**; **1004** absent). **1** `MERGE` from a source with 1003 tip
**10.00** and extract row **1004**: `WHEN MATCHED` update tip; `WHEN NOT
MATCHED` insert. **2** `SELECT` **4** rows; 1003 is **10.00**; 1004 present.

### Expected state

- Output: `rideshare_dev.processed.fare_maint_lab`
- Expected rows: after setup **3**; after `MERGE` **4** (1003 tip **10.00**;
  1004 present)

### Boundaries

No production incremental `MERGE` (Module 15), CDF, `REPLACE WHERE`, or
optimistic-concurrency labs.

### Next

Module 12 — Unity Catalog and Data Governance.

## Minimum privileges required

- Unity Catalog (no catalog / external-location / volume **CREATE** /
  **DROP** here — Module 5 already created those objects):
  - **`USE CATALOG`** on **`rideshare_dev`**
  - **`USE SCHEMA`** on **`rideshare_dev.processed`**
  - **`CREATE TABLE`** on **`rideshare_dev.processed`**
  - **`CREATE EXTERNAL TABLE`**, **`READ FILES`**, and **`WRITE FILES`**
    on **`el_rideshare_dev`**
  - Table owner **`SELECT`** / **`MODIFY`** on
    **`rideshare_dev.processed.fare_dv_lab`**,
    **`rideshare_dev.processed.fare_schema_lab`**,
    **`rideshare_dev.processed.fare_evolution_lab`**,
    **`rideshare_dev.processed.fare_widening_lab`**, and
    **`rideshare_dev.processed.fare_maint_lab`**
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
