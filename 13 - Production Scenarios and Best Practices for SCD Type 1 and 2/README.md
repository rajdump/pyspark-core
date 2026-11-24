# Module 13 — Production Scenarios and Best Practices for SCD Type 1 and 2

## Purpose

Show how the SCD Type 1 `MERGE` and the SCD Type 2 `MERGE` followed by
`INSERT` from Module 12 behave when a daily driver batch is messier than the
course files. Each course batch has one change per driver. These cases are
illustrations. The course files do not contain them.

## What you'll learn

- What the Type 1 `MERGE` does when one batch has more than one row for a
  driver, including duplicates and conflicting values at the same `updated_at`
- What the Type 2 `MERGE` then `INSERT` does for those batches, including
  several rows for a new driver and two versions on the same date
- What a blank `driver_id` or `updated_at`, a correction that does not move
  `updated_at`, and a late-arriving change do to those tables
- What a concurrent run, a resent batch, a rerun, and a failed run require
  before that batch is complete
- What a changed CSV column order or an unreadable value does when the
  extract is read

## Before you start

- Finish Module 12 — MERGE and Slowly Changing Dimensions.
- `stg_fleet_drivers`, `dim_driver_scd1`, and `dim_driver_scd2`

## Notebooks

- `01 - Multiple Changes for an Existing Driver in One Batch.py` — two
  or more changes for one existing driver in a single batch, on the Type 1
  `MERGE` and the Type 2 `MERGE` then `INSERT`
- `02 - Duplicate Records in One Batch.py` — two identical rows for one
  driver in a single batch, on the Type 1 `MERGE` and the Type 2 `MERGE`
  then `INSERT`
- `03 - Conflicting Timestamps Without Event Sequence.py` — two D006 rows with
  the same `updated_at` and different `home_zone_id` values; detect the
  conflict and reject the batch before any SCD write
- `04 - Resolving Timestamp Conflicts with Event Sequence.py` — same conflict
  with a source `event_sequence`; apply Type 1 latest state and preserve
  every sequenced Type 2 version
- `05 - Quarantine Conflicting Records and Continue Processing.py` — quarantine
  all incoming rows for conflicting drivers and continue SCD for the rest
- `06 - Missing Required Source Values.py` — quarantine missing or blank
  `driver_id` rows and drivers with a missing `updated_at`, then continue
  with Notebook 05's conflict check and SCD processing
- `07 - Detect and Quarantine Late-Arriving Records.py` — quarantine incoming
  rows older than the current Type 2 version, then continue SCD for the rest
- `08 - SCD Type 2 with a Single MERGE.py` — extend the Type 2 pipeline with
  `vehicle_model`, no-change skipping, and one atomic close/insert `MERGE`

## Privileges

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** on
  `rideshare_dev.processed`; **`SELECT`** on `stg_fleet_drivers`,
  `dim_driver_scd1`, and `dim_driver_scd2`
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used
  here
