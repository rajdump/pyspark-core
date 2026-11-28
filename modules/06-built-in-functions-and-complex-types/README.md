# Module 6 — Built-in Functions, Complex Types, and UDF Alternatives

## Purpose

Transform landing data with Spark built-in functions, flatten nested types,
and write cleaned curated outputs for Module 7. Python UDFs appear only as a
contrast in the last notebook.

## What you'll learn

- Apply string, numeric, date, and conditional built-in functions
- Work with struct and array columns and flatten them with `explode`
- Clean controlled-bad CSVs and write curated Parquet outputs
- Decide when a Python UDF is the right choice instead of a built-in

## Before you start

Finish Module 5 — Reading, Writing, and Schemas. This module reads the
landing volume, including `bad_trip_data.csv` and `bad_payment_data.csv`,
and `rideshare_dev.processed.trip_time_preview`.

## Notebooks

1. `01 - Column Transforms with Built-in Functions.py` — string, numeric, date, and conditional functions
2. `02 - Complex Types, Structs, Arrays, and explode.py` — nested types, and a flat drivers file
3. `03 - Cleaning and Curated Outputs.py` — clean the controlled-bad CSVs and write curated Parquet
4. `04 - Built-ins First, When (Not) to Use UDFs.py` — when a Python UDF is the right choice

## What you'll have at the end

Curated Parquet in the `curated/` folder of volume
`rideshare_dev.processed.output_files`:

- `drivers_flat/`
- `trip/`
- `payment/`

Grain and row counts are in
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).

## Privileges

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** on
  `rideshare_dev.landing` and `rideshare_dev.processed`; **`READ VOLUME`** on
  `rideshare_dev.landing.source_files`; **`READ VOLUME`** and
  **`WRITE VOLUME`** on `rideshare_dev.processed.output_files`; **`SELECT`**
  on `rideshare_dev.processed.trip_time_preview` (notebook **01** only)
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
