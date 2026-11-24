# Module 13 — Production Scenarios and Best Practices for SCD Type 1 and 2

## Purpose

Show how the SCD Type 1 `MERGE` and the SCD Type 2 `MERGE` followed by
`INSERT` from Module 12 behave when a daily driver batch is messier than the
course files. Each course batch has one change per driver. These cases are
illustrations. The course files do not contain them.

## What you'll learn

- Close and insert Type 2 versions in one `MERGE`, skipping unchanged rows
- Detect multiple changes, duplicates, and same-timestamp conflicts in one
  driver batch before SCD Type 1 and Type 2 writes
- Resolve same-timestamp conflicts with a source `event_sequence`
- Quarantine conflicting drivers, missing required values, and late-arriving
  rows, then continue SCD for the rest of the batch

## Before you start

- Finish Module 12 — MERGE and Slowly Changing Dimensions.
- These notebooks create their own `_m13` lab tables. They do not change the
  Module 12 tables.

## Notebooks

- `01 - SCD Type 2 with a Single MERGE.py` — close and insert Type 2 versions
  in one `MERGE`, skipping unchanged home zones
- `02 - Multiple Changes for an Existing Driver in One Batch.py` — two
  or more changes for one existing driver in a single batch, on the Type 1
  `MERGE` and the Type 2 `MERGE` then `INSERT`
- `03 - Duplicate Records in One Batch.py` — two identical rows for one
  driver in a single batch, on the Type 1 `MERGE` and the Type 2 `MERGE`
  then `INSERT`
- `04 - Conflicting Timestamps Without Event Sequence.py` — two D006 rows with
  the same `updated_at` and different `home_zone_id` values; detect the
  conflict and reject the batch before any SCD write
- `05 - Resolving Timestamp Conflicts with Event Sequence.py` — same conflict
  with a source `event_sequence`; apply Type 1 latest state and preserve
  every sequenced Type 2 version
- `06 - Quarantine Conflicting Records and Continue Processing.py` — quarantine
  all incoming rows for conflicting drivers and continue SCD for the rest
- `07 - Missing Required Source Values.py` — quarantine missing or blank
  `driver_id` rows and drivers with a missing `updated_at`, then continue
  with Notebook 06's conflict check and SCD processing
- `08 - Detect and Quarantine Late-Arriving Records.py` — quarantine incoming
  rows older than the current Type 2 version, then continue SCD for the rest
- `09 - SCD Type 2 with a Single MERGE.py` — extend the Type 2 pipeline with
  `vehicle_model`, no-change skipping, and one atomic close/insert `MERGE`

## What you'll have at the end

In `rideshare_dev.processed`:

- `dim_driver_scd1_m13`
- `dim_driver_scd2_m13`
- `driver_quarantine_m13`

## Privileges

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** and
  **`CREATE TABLE`** on `rideshare_dev.processed`; owner **`SELECT`** /
  **`MODIFY`** on the lab tables this module creates
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used
  here
