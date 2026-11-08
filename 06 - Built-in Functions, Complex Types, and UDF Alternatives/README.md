# Module 6 — Built-in Functions, Complex Types, and UDF Alternatives

## Purpose

Transform landing data with Spark built-ins, work with nested types, and write
curated outputs — prefer built-ins over UDFs.

Python UDFs appear only in the final notebook as a contrast for logic that
cannot be expressed with built-ins. Pandas/Arrow UDFs are mentioned briefly as
an advanced fallback; this course does not teach them further.

## Learning objectives

By the end of this module, you'll be able to:

- Apply string, numeric, date/time, and conditional transforms with
  **`pyspark.sql.functions`** (`F.*`) on DataFrames loaded from Volume paths
- Load the same logical dataset from a **Volume path** and a **managed Unity
  Catalog table**, then apply identical transform chains after load
- Access **struct** fields, work with **array** columns, and flatten nested
  data with **`explode`** / **`explode_outer`**
- Review Module 3 cleaning patterns (NULL-safe predicates, normalization,
  safe casts) on full-size controlled-bad CSV variants and carry those same
  cleaned DataFrames into **curated** outputs
- Explain when to prefer built-ins over **Python UDFs** (and when Pandas/Arrow
  UDFs exist as an advanced fallback outside this course)

## Prerequisites

Complete Module 5 content notebooks **`01`–`07`**. You need:

| Asset | Notes |
|---|---|
| Landing volume | `/Volumes/rideshare_dev/landing/source_files/{dataset}/` populated |
| Controlled-bad CSVs | `/Volumes/rideshare_dev/landing/source_files/trip/bad_trip_data.csv` and `/Volumes/rideshare_dev/landing/source_files/payment/bad_payment_data.csv` from Module 5 `01 - Unity Catalog Volumes and Data Landing.py` |
| Managed table | **`rideshare_dev.processed.trip_time_preview`** from Module 5 `07 - Write Patterns and Table Preview.py` |
| Write model | Comfort with transformations vs actions (Module 4); **`DataFrame.write`** executes on **`.save()`** / **`.parquet()`** / **`.saveAsTable()`** (Module 5) |

Recall Module 3 (`01 - NULL Semantics and Predicate Correctness.py`–
`03 - Safe Type Casting.py`): NULL-aware filters, normalize-before-drop,
`F.coalesce`, `try_cast`.

Notebooks **01**–**03** read the **landing volume**; `01 - Column
Transforms with Built-in Functions.py` also reads one **managed table**.
`04 - Built-ins First, When (Not) to Use UDFs.py` reads the curated
**`payment`** output from **03**. No notebook reads
`/Volumes/rideshare_dev/processed/output_files/practice/`.

Optional hygiene: Module 5 `99 - Rideshare Project Cleanup and Reset.py`
Level 1 clears `/Volumes/rideshare_dev/processed/output_files/practice/`
before start. Use Level 2 to wipe
`/Volumes/rideshare_dev/processed/output_files/curated/` only when rerunning
from a clean curated state.

## Dataset

Schemas, column names, join keys, and Volume path rules:
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).

| Role | Path |
|---|---|
| Reads | `/Volumes/rideshare_dev/landing/source_files/{dataset}/` |
| Module 6 writes | `/Volumes/rideshare_dev/processed/output_files/curated/{output_name}/` |

| Output | Path | Grain / contract |
|---|---|---|
| Flattened drivers | `/Volumes/rideshare_dev/processed/output_files/curated/drivers_flat/` | One row per **`driver_id`** + **`trip_id`** after **`explode`** on **`trips_assigned.trip_id`**; trips **1–100** |
| Cleaned trip | `/Volumes/rideshare_dev/processed/output_files/curated/trip/` | One row per **`trip_id`** from **`bad_trip_data.csv`** after missing-key rejection and **`dropDuplicates`**; 106 rows; preserve location join keys |
| Cleaned payment | `/Volumes/rideshare_dev/processed/output_files/curated/payment/` | One row per **`trip_id`** from **`bad_payment_data.csv`** after missing-key rejection; 105 rows |

Write curated outputs as **Parquet** under each folder with
**`.mode("overwrite")`** unless a notebook states otherwise. Module 7 reads
these curated folders plus **landing** datasets such as **`trip_time`** and
**`zone_lookup`** where joins require them.

The `curated/` tier is created on first write. Schema names `landing` /
`processed` are not medallion Bronze/Silver/Gold (Modules 12–13).

**Cleanup:** reuse Module 5 `99 - Rideshare Project Cleanup and Reset.py`
(Level 2 clears Module 6 curated outputs). This module has no dedicated
cleanup notebook.

## Notebook 01 — Column Transforms with Built-in Functions

### Context

Same transforms after load from a Volume path vs a managed table — no curated
write.

### Learning objectives

- Apply string, numeric, date/time, and conditional `F.*` transforms
- Load the same logical dataset from a Volume path and a managed table, then
  apply identical chains after load

### Lesson flow

Volume vs managed table on **`trip_time`**: landing
**`/Volumes/rideshare_dev/landing/source_files/trip_time/trip_time.parquet`**
vs **`rideshare_dev.processed.trip_time_preview`** — same transforms after
load (date parts and **`day_part`**; inline, then a reusable list of Column
expressions passed with `*`); **`trip`** CSV: string (**`trim`**,
**`upper`**, **`concat_ws`**), numeric (arithmetic, **`round`**, **`abs`**),
conditional (**`ride_duration_band`**); **`payment`** Avro decimals
(**`charge_before_tip`**, **`tip_percent_of_base`**); no curated write —
**`03`** re-reads landing.

### Expected state

- Input: landing **`trip_time`** Parquet and
  **`rideshare_dev.processed.trip_time_preview`**; also landing **`trip`**
  CSV and **`payment`** Avro
- Output: none (no curated write)

### Next

`02 - Complex Types, Structs, Arrays, and explode`

## Notebook 02 — Complex Types, Structs, Arrays, and explode

### Context

Flatten nested **`drivers`** XML and write curated `drivers_flat`.

### Learning objectives

- Access struct fields and count array elements with **`F.size`**
- Flatten an array with **`explode`** and compare it with **`explode_outer`**
- Write a flattened dataset as Parquet

### Lesson flow

Landing **`drivers`** XML with **`rowTag`** (same as Module 5
`05 - Reading XML.py` — do not read
`/Volumes/rideshare_dev/processed/output_files/practice/`); struct fields
(**`vehicle.*`**); **`trips_assigned.trip_id`** array and **`F.size`**;
**`explode`** on **`trips_assigned.trip_id`**; **`explode`** vs
**`explode_outer`** on a demo where `D001`'s array is set to `NULL`; write
**`/Volumes/rideshare_dev/processed/output_files/curated/drivers_flat/`**
(`driver_id`, `driver_name`, `license_number`, `vehicle_make`,
`vehicle_model`, `vehicle_year`, `vehicle_body_type`, `trip_id`).

### Expected state

- Input: landing **`drivers`**
- Output: `/Volumes/rideshare_dev/processed/output_files/curated/drivers_flat/`
  — one row per **`driver_id`** + **`trip_id`**; trips **1–100**. See Dataset.

### Next

`03 - Cleaning and Curated Outputs`

## Notebook 03 — Cleaning and Curated Outputs

### Context

Full-size controlled-bad CSVs → curated **`trip`** and **`payment`**.

### Learning objectives

- Read CSV files with all-string schemas and convert columns with
  **`try_cast`**
- Remove records without a `trip_id` and duplicate trip records
- Standardize labels and validate numeric values
- Write cleaned DataFrames as Parquet and check them after reading back

### Lesson flow

Full-size **`bad_trip_data.csv`** (108 source rows) and
**`bad_payment_data.csv`** (106 source rows), read with all-string schemas;
one forward chain per file. Trip: **`try_cast`** → reject missing
`trip_id` → **`dropDuplicates`** on `trip_id` → `service_type`
trim/lower, empty / `"n/a"` / `NULL` → `"unknown"` → invalid distance and
minutes → `NULL` (rows kept) → uppercase `service_type` (`UNKNOWN`) and
derive `service_label`, `trip_distance_km`,
`request_to_driver_arrival_mins`, `diff_ride_duration_wait_mins`,
`ride_duration_band`. Payment: **`try_cast`** amounts to `decimal(10,2)` →
reject missing `trip_id` → `payment_method` trim/lower, empty / `NULL` →
`"unknown"` → negative amounts → `NULL` → derive `charge_before_tip` and
`tip_percent_of_base`. Persist enrichment/cleaning columns only here. Write
**`/Volumes/rideshare_dev/processed/output_files/curated/trip/`** and
**`/Volumes/rideshare_dev/processed/output_files/curated/payment/`**
(overwrite), then read both back and check schemas and counts.

### Expected state

- Input: landing **`bad_trip_data.csv`** (108 source rows) and
  **`bad_payment_data.csv`** (106 source rows)
- Output: curated **`trip/`** (106 rows) and **`payment/`** (105 rows). See
  Dataset.
- Expected rows: trip 108 → 107 (missing key) → 106 (duplicate trip 101);
  payment 106 → 105 (missing key; no duplicates)

### Next

`04 - Built-ins First, When (Not) to Use UDFs`

## Notebook 04 — Built-ins First, When (Not) to Use UDFs

### Context

Same `tip_band` rule on curated **`payment`** twice: built-in **`F.when`**
and a Python UDF. Read-only.

### Learning objectives

- Write a labelling rule with **`F.when`**
- Write the same rule as a Python UDF with **`F.udf`**
- Handle `NULL` values in built-in expressions and Python UDFs
- Explain how Spark runs built-in functions and Python UDFs differently
- Decide when a Python UDF is the right choice

### Lesson flow

Read curated **`payment`** (105 rows); five demo trips, one per label
(`demo_trip_ids` 1, 2, 3, 102, 103); `tip_band` rule on
`tip_percent_of_base` (`unknown` / `none` / `low` / `medium` / `high`);
**`F.when`** version (`isNull` first); Python UDF with **`F.udf`** and
`StringType()` (handle `None` first); same values; executor JVM vs Python
worker and Catalyst; use a UDF only when built-ins can't express the rule;
short Pandas UDF / Arrow note (not taught further).

### Expected state

- Input: `/Volumes/rideshare_dev/processed/output_files/curated/payment/`
  (105 rows)
- Output: none — do not overwrite curated outputs

### Boundaries

Do not overwrite curated **`trip/`**, **`payment/`**, or **`drivers_flat/`**.

### Next

Module 7 `01 - Introduction to PySpark Joins`.

## Minimum privileges required

- Unity Catalog (objects from Module 5 — no **`CREATE CATALOG`**, external
  location, or volume DDL here):
  - **`USE CATALOG`** on **`rideshare_dev`**
  - **`USE SCHEMA`** on **`rideshare_dev.landing`** and
    **`rideshare_dev.processed`**
  - **`READ VOLUME`** on **`rideshare_dev.landing.source_files`**
  - **`READ VOLUME`** and **`WRITE VOLUME`** on
    **`rideshare_dev.processed.output_files`** (`04 - Built-ins First, When
    (Not) to Use UDFs.py` reads curated **`payment`**)
  - **`SELECT`** on **`rideshare_dev.processed.trip_time_preview`**
    (`01 - Column Transforms with Built-in Functions.py` only)
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
