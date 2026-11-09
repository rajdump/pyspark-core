# Module 12 — MERGE and Slowly Changing Dimensions

## Purpose

Apply `MERGE` to the daily driver changes sent by RideEase's fleet system.
Each lesson loads the same 14 days of changes into its own table, so you can
compare SCD Type 1, Type 3, and Type 2 side by side, then rerun Type 2 without
creating a second current row.

## What you'll learn

- Apply SCD Type 1 with one `MERGE` per day: update, insert, and delete
  departed drivers
- Keep the current and previous home zone with SCD Type 3
- Close the current row and insert a new current row with SCD Type 2
- Update corrected values in every Type 2 version without a new version
- Rerun the Type 2 `MERGE` without opening a second current row

## Before you start

- Finish Module 11 — Delta Lake Transactions, Schema, and Maintenance.
- Run the notebooks from the course **Git folder**. Notebook `00` copies the
  driver files from `data/raw/rideease_fleet/drivers/incremental/`.
- The `rideshare_dev.landing.source_files` Volume from Module 5 notebook `01`
  must exist.

## Notebooks

1. `00 - Ingest Driver Incremental Extracts.py` — land the nightly driver
   extracts and load `stg_fleet_drivers`
2. `01 - MERGE and SCD Type 1.py` — one daily `MERGE` with update, insert, and
   delete of departed drivers
3. `02 - SCD Type 3.py` — keep the current and previous home zone
4. `03 - SCD Type 2.py` — close the current row and insert the new current row
5. `04 - Rerunning SCD Type 2.py` — rerun Type 2 without a second current row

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
