# Module 10 — Delta Lake Foundations

## Purpose

Learn what a Delta table is and how it records changes. Compare managed and
external tables, query and restore earlier versions, and see why a restore
fails once `VACUUM` has deleted the old data files.

Deletion vectors, `OPTIMIZE`, and schema changes are Module 11.

## What you'll learn

- Explain how Delta records a row change compared with rewriting Parquet
- Read the transaction log and table history
- Compare managed and external tables on storage and `DROP TABLE`
- Query and restore earlier versions of a table
- Explain how `VACUUM` limits what can be restored

## Before you start

Finish Module 9 — Spark SQL and DataFrame Interoperability. This module uses
catalog `rideshare_dev`, schema `processed`, volume `processed.output_files`,
and external location `el_rideshare_dev` from Module 5. It does not read the
pipeline tables. The rows are a handmade extract built in the notebooks.

## Notebooks

1. `01 - Parquet Rewrite vs Delta UPDATE.py` — a Parquet rewrite compared with a Delta `UPDATE`
2. `02 - Understanding the Delta Transaction Log.py` — `_delta_log` and table history
3. `03 - Managed vs External Delta Tables.py` — who chooses the storage location, and what `DROP TABLE` does
4. `04 - Delta Time Travel and Restore.py` — query and restore an earlier version
5. `05 - Delta Retention and VACUUM.py` — why a version cannot be restored after `VACUUM`

## What you'll have at the end

Under `rideshare_dev.processed.output_files/practice/`:

- `fare_correction_parquet/`
- `fare_correction_delta/`
- `fare_log_delta/`

In `rideshare_dev.processed`:

- `fare_external_lab`
- `fare_timetravel_lab`
- `fare_retention_lab`

Locations are in
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).

## Privileges

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** and
  **`CREATE TABLE`** on `rideshare_dev.processed`; **`READ VOLUME`** /
  **`WRITE VOLUME`** on `rideshare_dev.processed.output_files` (notebooks
  **01–02**); **`CREATE EXTERNAL TABLE`**, **`READ FILES`**, and
  **`WRITE FILES`** on `el_rideshare_dev` (notebook **03** only)
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
