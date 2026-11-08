# Module 7 — Joins and Set Operations

## Purpose

Join and combine rideshare tables with predictable row counts and clear keys,
then write the two managed tables Module 8 uses.

## Learning objectives

By the end of this module, you'll be able to:

- Write joins and choose the join type for matched and unmatched keys
- Explain join row counts from grain, cardinality, and `NULL` keys
- Choose between Sort-Merge and Broadcast Hash joins
- Combine DataFrames with semi/anti joins and set operations
- Build `trip_enriched` and `trip_driver_assignment`

## Prerequisites

Module 6 — Built-in Functions, Complex Types, and UDF Alternatives. This
module reads curated `trip`, `payment`, and `drivers_flat`, plus landing
`trip_time` and `zone_lookup`.

## Dataset

Schemas, join keys, and output table grain:
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).
Business rules and column mappings:
[`requirements/BRD.md`](requirements/BRD.md),
[`requirements/trip_enriched_mapping.md`](requirements/trip_enriched_mapping.md),
[`requirements/trip_driver_assignment_mapping.md`](requirements/trip_driver_assignment_mapping.md).

## Notebook 01 — Introduction to PySpark Joins

### Context

Learn join syntax and join types on two small constructed DataFrames.

### Learning objectives

- Write a join with `df1.join(df2, on, how)`
- Write the join condition as a string, a list, or a Boolean expression
- Compare inner, left, right, and full joins when keys are unmatched

### Lesson flow

Single-column join → multi-column join → inner / left / right / full.

### Expected state

- Input: constructed DataFrames
- Output: none
- Expected rows: inner / left / right / full **1** / **2** / **2** / **3**

### Next

`02 - Join Cardinality, NULL Keys, and Cross Joins`

## Notebook 02 — Join Cardinality, NULL Keys, and Cross Joins

### Context

Explain why a join returns the number of rows it does.

### Learning objectives

- Identify 1:1, 1:M, M:1, and M:M joins and their row counts
- Profile keys for repeats and `NULL`s; match `NULL` keys with `eqNullSafe()`
- Explain how a cross join pairs every row with every row

### Lesson flow

Grain and cardinality → key profiling → `NULL` keys and `eqNullSafe` →
`crossJoin`.

### Expected state

- Input: constructed DataFrames
- Output: none
- Expected rows: `==` join **5**, `eqNullSafe` join **6**; cross join **6**

### Next

`03 - Sort-Merge Join vs Broadcast Hash Join`

## Notebook 03 — Sort-Merge Join vs Broadcast Hash Join

### Context

Compare two join strategies on the pickup zone lookup.

### Learning objectives

- Explain how broadcast joins work and when to use them
- Force a broadcast with `F.broadcast` when automatic broadcasting is off
- Verify that both strategies return the same rows

### Lesson flow

Automatic broadcast off → Sort-Merge join → `F.broadcast` join → reset
settings.

### Expected state

- Input: curated `trip` (106), `zone_lookup` (22)
- Output: none

### Next

`04 - Semi Joins and Anti Joins`

## Notebook 04 — Semi Joins and Anti Joins

### Context

Find trips with and without a payment record.

### Learning objectives

- Keep matched left rows with `left_semi`
- Find unmatched left rows with `left_anti`
- Compare `left_anti` with `subtract()`

### Lesson flow

`left_semi` → inner join comparison → `left_anti` → semi + anti total →
`subtract()`.

### Expected state

- Input: curated `trip` (106), curated `payment` (105)
- Output: none
- Expected rows: `left_semi` **105**; `left_anti` **1** (trip 106)

### Next

`05 - Union and unionByName`

## Notebook 05 — Union and unionByName

### Context

Stack DataFrames by column position or by column name.

### Learning objectives

- Combine DataFrames with `union()` and `unionByName()`
- Avoid the column-order trap with `unionByName()`
- Handle missing columns with `allowMissingColumns=True`

### Lesson flow

`union` → column-order trap → `unionByName` → missing columns → duplicates
and `distinct()`.

### Expected state

- Input: constructed DataFrames
- Output: none
- Expected failure: `unionByName` with a missing column and no
  `allowMissingColumns` (`AnalysisException`; caught in the notebook)

### Next

`06 - Intersect, subtract, and exceptAll`

## Notebook 06 — Intersect, subtract, and exceptAll

### Context

Compare complete rows in two DataFrames.

### Learning objectives

- Use `intersect` and `intersectAll`
- Use `subtract` and `exceptAll`
- Explain how each keeps or removes duplicate rows

### Lesson flow

`intersect` vs `intersectAll` → `subtract` vs `exceptAll`.

### Expected state

- Input: constructed DataFrames
- Output: none

### Next

`07 - Build Unified Curated Tables`

## Notebook 07 — Build Unified Curated Tables

### Context

Combine the curated and landing data into the two tables Module 8 reads.

### Learning objectives

- Build `trip_enriched` from trip, time, payment, and zone data
- Build `trip_driver_assignment` from `drivers_flat` and trip
- Write both with `saveAsTable` overwrite

### Lesson flow

Load sources → left joins on `trip_id` → broadcast zone lookups → write
`trip_enriched` → write `trip_driver_assignment`.

### Expected state

- Input: curated `trip`, `payment`, `drivers_flat`; landing `trip_time`,
  `zone_lookup`
- Output: `trip_enriched` and `trip_driver_assignment` in
  `rideshare_dev.processed`
- Expected rows: **106** / **100** (expected, not checked in the notebook)

### Next

Module 8 — Aggregations and Window Functions.

## Minimum privileges required

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** on
  `rideshare_dev.landing` and `rideshare_dev.processed`; **`READ VOLUME`** on
  `rideshare_dev.landing.source_files` and
  `rideshare_dev.processed.output_files`; **`CREATE TABLE`** on
  `rideshare_dev.processed` (`07 - Build Unified Curated Tables.py` only)
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
