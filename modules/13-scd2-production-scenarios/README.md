# Module 13 — Production Scenarios and Best Practices for SCD Type 2

## Purpose

Show how SCD Type 2 behaves when a daily driver batch is messier than the
course files. Each course batch has one change per driver. These cases are
illustrations. The course files do not contain them.

## What you'll learn

- Close and insert Type 2 versions in one `MERGE`, skipping unchanged rows
- Deduplicate and apply multiple changes for one driver in a single batch
- Quarantine missing required values, late-arriving rows, and same-timestamp
  conflicts, then continue SCD Type 2 for valid records
- Resolve same-timestamp conflicts with a source `event_sequence`

## Before you start

- Finish Module 12 — MERGE and Slowly Changing Dimensions.
- These notebooks create their own `_m13` lab tables. They do not change the
  Module 12 tables.

## Notebooks

- `01-scd-type-2-with-a-single-merge.py` — close and insert Type 2 versions
  in one `MERGE`, skipping unchanged home zones
- `02-multiple-records-for-the-same-driver-in-one-batch.py` — remove exact
  duplicates and preserve Type 2 versions for multiple changes in one batch
- `03-handling-data-quality-issues-with-quarantine.py` — validate required
  fields, quarantine late and conflicting records, then continue Type 2 for
  valid rows
- `04-resolving-timestamp-conflicts-with-event-sequence.py` — same-timestamp
  conflict with a source `event_sequence` (rewrite pending)

Superseded notebooks from earlier drafts are under `archive/` until Module 13
is locked.

## What you'll have at the end

In `rideshare_dev.processed`:

- `dim_driver_scd2_m13`
- `driver_quarantine_m13`

## Privileges

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** and
  **`CREATE TABLE`** on `rideshare_dev.processed`; owner **`SELECT`** /
  **`MODIFY`** on the lab tables this module creates
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used
  here
