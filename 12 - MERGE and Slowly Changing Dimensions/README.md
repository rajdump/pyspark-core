# Module 12 — MERGE and Slowly Changing Dimensions

## Purpose

Apply `MERGE` to a driver lab built from curated `drivers_flat`. The lessons
cover SCD Type 1, Type 3, and Type 2, then a Type 2 rerun that leaves the
current rows unchanged.

## What you'll learn

- Apply SCD Type 1 with a matched update and a not-matched insert
- Delete a row with a matched `MERGE` delete
- Keep one previous vehicle model with SCD Type 3
- Close the current row and insert a new current row with SCD Type 2
- Rerun the Type 2 `MERGE` without opening a second current row

## Before you start

- Finish Module 11 — Delta Lake Transactions, Schema, and Maintenance.
- This module reads `curated/drivers_flat/`, written by Module 6 notebook
  `02`.
- If that folder is missing (for example after the Module 5 cleanup
  notebook), re-run Module 6 notebook `02`. If that notebook can't find the
  drivers file, re-run Module 5 notebook `01` first.

## Notebooks

1. `00 - Prepare Driver Data.py` — build `driver_base` and `driver_change_batch`
2. `01 - MERGE and SCD Type 1.py` — matched update, not-matched insert, and
   matched delete
3. `02 - SCD Type 3.py` — keep the previous vehicle model
4. `03 - SCD Type 2.py` — close the current row and insert the new current row
5. `04 - Rerunning SCD Type 2.py` — rerun Type 2 without a second current row

## What you'll have at the end

In `rideshare_dev.processed`:

- `driver_base`
- `driver_change_batch`
- `driver_scd1`
- `driver_scd3`
- `driver_scd2`

Locations are in
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).

## Privileges

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** and
  **`CREATE TABLE`** on `rideshare_dev.processed`; **`READ VOLUME`** on
  `rideshare_dev.processed.output_files`; owner **`SELECT`** / **`MODIFY`**
  on the lab tables this module creates
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
