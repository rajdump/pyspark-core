# Module 12 — MERGE and Slowly Changing Dimensions

## Purpose

Apply `MERGE` to the daily driver extracts sent by RideEase's fleet system.
Each run takes one `batch_id`: notebook `00` ingests it and applies it to the
SCD Type 1, Type 3, and Type 2 tables, so you can compare them side by side.
Running the 14 batches in order replays two weeks of driver changes.

## What you'll learn

- Ingest one daily extract per batch into a staging Delta table, with a
  `batch_id` widget
- Apply SCD Type 1 with one `MERGE` per batch: update and insert
- Keep the current and previous home zone with SCD Type 3
- Close the current row and insert a new current row with SCD Type 2 when a
  driver changes
- Rerun a batch without changing the results, and run the whole flow from one
  notebook

## Before you start

- Finish Module 11 — Delta Lake Transactions, Schema, and Maintenance.
- Run the notebooks from the course **Git folder**. Notebook `01` copies the
  driver files from `data/raw/rideease_fleet/drivers/incremental/`.
- The `rideshare_dev.landing.source_files` Volume from Module 5 notebook `01`
  must exist.

## Notebooks

- `00 - Run Daily Driver Batch.py` — run one batch through notebooks `01`–`04`
  and compare the SCD tables
- `01 - Ingest Driver Incremental Extracts.py` — land one nightly driver
  extract and load it into `stg_fleet_drivers`
- `02 - MERGE and SCD Type 1.py` — one `MERGE` per batch with update and
  insert; rerun check
- `03 - SCD Type 3.py` — keep the current and previous home zone; rerun check
- `04 - SCD Type 2.py` — close the current row and insert the new current row;
  read one day's version; rerun check
- `99 - Reset Module 12 Tables.py` — drop the module's tables and landed files
  to start over

## What you'll have at the end

In `rideshare_dev.processed`:

- `stg_fleet_drivers`
- `dim_driver_scd1`
- `dim_driver_scd3`
- `dim_driver_scd2`

Feeds, events, and expected row counts are in
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).

## Privileges

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** on
  `rideshare_dev.landing` and `rideshare_dev.processed`; **`READ VOLUME`** and
  **`WRITE VOLUME`** on `rideshare_dev.landing.source_files`; **`CREATE TABLE`**
  on `rideshare_dev.processed`; owner **`SELECT`** / **`MODIFY`** on the lab
  tables this module creates
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
