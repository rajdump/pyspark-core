# Module 11 — Delta Lake Transactions, Schema, and Maintenance

## Purpose

Maintain Delta tables after Module 10: clean up deletion vectors, compact
small files, and control how a table's schema accepts or changes with new
writes.

Auto compaction, target file size, `ZORDER`, liquid clustering, and
Predictive Optimization are Module 18. Production `MERGE` is Module 15.

## What you'll learn

- Explain how deletion vectors change `UPDATE` and `DELETE`, and remove old
  row data with `REORG TABLE ... APPLY (PURGE)` and `VACUUM`
- Compact small files with `OPTIMIZE`
- Predict which writes Delta schema enforcement accepts or rejects
- Evolve a schema with `mergeSchema`, type widening, and `overwriteSchema`

## Before you start

Finish Module 10 — Delta Lake Foundations. You need catalog `rideshare_dev`,
schema `processed`, and external location `el_rideshare_dev` from Module 5.
Notebooks **00–02** use the lab Parquet named in
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).

## Notebooks

1. `00 - Copy Fare DV Lab File.py` — copy the lab Parquet and convert it to Delta
2. `01 - Deletion Vectors, REORG TABLE, and VACUUM.py` — deletion vectors, `REORG TABLE`, and `VACUUM`
3. `02 - Compacting Small Files with OPTIMIZE.py` — compact small files with `OPTIMIZE`
4. `03 - Schema Enforcement.py` — which writes schema enforcement accepts or rejects
5. `04 - Schema Evolution.py` — `mergeSchema`, type widening, and `overwriteSchema`

## What you'll have at the end

In `rideshare_dev.processed`:

- `fare_dv_lab`
- `fare_schema_lab`
- `fare_evolution_lab`
- `fare_widening_lab`

Locations are in
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).

## Privileges

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** and
  **`CREATE TABLE`** on `rideshare_dev.processed`; **`CREATE EXTERNAL
  TABLE`**, **`READ FILES`**, and **`WRITE FILES`** on `el_rideshare_dev`;
  owner **`SELECT`** / **`MODIFY`** on the lab tables this module creates
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
