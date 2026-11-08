# Module 6 — Built-in Functions, Complex Types, and UDF Alternatives

## Purpose

Transform landing data with Spark built-in functions, flatten nested types,
and write cleaned curated outputs for Module 7. Python UDFs appear only as a
contrast in the last notebook.

## Learning objectives

By the end of this module, you'll be able to:

- Apply string, numeric, date, and conditional built-in functions
- Work with struct and array columns and flatten them with `explode`
- Clean controlled-bad CSVs and write curated Parquet outputs
- Decide when a Python UDF is the right choice instead of a built-in

## Prerequisites

Module 5 — Reading, Writing, and Schemas. This module reads the landing volume
(including `bad_trip_data.csv` and `bad_payment_data.csv`) and
`rideshare_dev.processed.trip_time_preview`.

## Dataset

Schemas, paths, and the curated output contract (grain and row counts):
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md)
(Module 6). Curated outputs are Parquet under
`/Volumes/rideshare_dev/processed/output_files/curated/{output_name}/`.

## Notebook 01 — Column Transforms with Built-in Functions

### Context

Apply the same built-in transforms after loading from a Volume path and from a
managed table.

### Learning objectives

- Apply string, numeric, date, and conditional built-in functions
- Load the same dataset from a Volume path and a managed table, then apply the
  same transforms

### Lesson flow

Volume path vs managed table → date parts → reusable Column expressions →
string, numeric, and conditional transforms → decimal calculations.

### Expected state

- Input: landing `trip_time`, `trip`, and `payment`;
  `rideshare_dev.processed.trip_time_preview`
- Output: none

### Next

`02 - Complex Types, Structs, Arrays, and explode`

## Notebook 02 — Complex Types, Structs, Arrays, and explode

### Context

Flatten nested `drivers` XML into one row per driver and trip.

### Learning objectives

- Access struct fields and count array elements with `F.size()`
- Flatten an array with `explode` and compare it with `explode_outer`
- Write a flattened dataset as Parquet

### Lesson flow

Read XML → struct fields → arrays and `F.size` → `explode` →
`explode` vs `explode_outer` → write `drivers_flat`.

### Expected state

- Input: landing `drivers`
- Output: `curated/drivers_flat/` — one row per `driver_id` + `trip_id`

### Next

`03 - Cleaning and Curated Outputs`

## Notebook 03 — Cleaning and Curated Outputs

### Context

Clean the controlled-bad trip and payment CSVs and write them as curated
Parquet.

### Learning objectives

- Read CSVs with all-string schemas and convert columns with `try_cast`
- Remove records without a `trip_id` and duplicate trip records
- Standardize labels, validate values, and write curated outputs

### Lesson flow

All-string read → `try_cast` → reject missing keys → `dropDuplicates` →
standardize labels → validate values → derive columns → write and read back.

### Expected state

- Input: landing `bad_trip_data.csv` (108 rows), `bad_payment_data.csv`
  (106 rows)
- Output: `curated/trip/` (**106** rows) and `curated/payment/` (**105** rows)

### Next

`04 - Built-ins First, When (Not) to Use UDFs`

## Notebook 04 — Built-ins First, When (Not) to Use UDFs

### Context

Write the same labelling rule with a built-in function and with a Python UDF.

### Learning objectives

- Write a labelling rule with `F.when` and as a Python UDF
- Handle `NULL` values in both versions
- Decide when a Python UDF is the right choice

### Lesson flow

`tip_band` with `F.when` → same rule as a Python UDF → NULL handling →
how Spark runs each → when to use a UDF.

### Expected state

- Input: `curated/payment/` (105 rows)
- Output: none

### Boundaries

Read-only: do not overwrite curated `trip/`, `payment/`, or `drivers_flat/`.

### Next

Module 7 — Joins and Set Operations.

## Minimum privileges required

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** on
  `rideshare_dev.landing` and `rideshare_dev.processed`; **`READ VOLUME`** on
  `rideshare_dev.landing.source_files`; **`READ VOLUME`** and
  **`WRITE VOLUME`** on `rideshare_dev.processed.output_files`; **`SELECT`**
  on `rideshare_dev.processed.trip_time_preview` (notebook 01 only)
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
