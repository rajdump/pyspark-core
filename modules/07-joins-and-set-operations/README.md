# Module 7 — Joins and Set Operations

## Purpose

Join and combine rideshare tables with predictable row counts and clear keys,
then write the two managed tables Module 8 uses.

## What you'll learn

- Write joins and choose the join type for matched and unmatched keys
- Explain join row counts from grain, cardinality, and `NULL` keys
- Choose between Sort-Merge and Broadcast Hash joins
- Combine DataFrames with semi and anti joins and with set operations
- Build `trip_enriched` and `trip_driver_assignment`

## Before you start

Finish Module 6 — Built-in Functions, Complex Types, and UDF Alternatives.
This module reads curated `trip`, `payment`, and `drivers_flat`, plus landing
`trip_time` and `zone_lookup`.

## Notebooks

1. `01 - Introduction to PySpark Joins.py` — join types for matched and unmatched keys
2. `02 - Join Cardinality, NULL Keys, and Cross Joins.py` — grain, cardinality, and NULL keys
3. `03 - Sort-Merge Join vs Broadcast Hash Join.py` — Sort-Merge vs Broadcast Hash
4. `04 - Semi Joins and Anti Joins.py` — semi and anti joins
5. `05 - Union and unionByName.py` — `union` and `unionByName`
6. `06 - Intersect, subtract, and exceptAll.py` — `intersect`, `subtract`, and `exceptAll`
7. `07 - Build Unified Curated Tables.py` — write the two managed tables

## What you'll have at the end

Two managed tables in `rideshare_dev.processed`:

- `trip_enriched`
- `trip_driver_assignment`

Grain, row counts, and column mappings are in
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md) and this
module's `requirements/` folder.

## Privileges

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** on
  `rideshare_dev.landing` and `rideshare_dev.processed`; **`READ VOLUME`** on
  `rideshare_dev.landing.source_files` and
  `rideshare_dev.processed.output_files`; **`CREATE TABLE`** on
  `rideshare_dev.processed` (`07 - Build Unified Curated Tables.py` only)
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
