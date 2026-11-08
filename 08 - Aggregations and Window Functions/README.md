# Module 8 — Aggregations and Window Functions

## Purpose

Summarize the Module 7 tables with grouped and window calculations, then write
three KPI tables for Module 9.

## Learning objectives

By the end of this module, you'll be able to:

- Decide the output grain of a grouped or windowed result and verify it
- Aggregate correctly when keys and values contain NULLs
- Reshape grouped results with collections and `pivot`
- Rank, compare, and total rows with window functions
- Write managed `kpi_*` tables from the module's patterns

## Prerequisites

Module 7 — Joins and Set Operations. This module reads
`rideshare_dev.processed.trip_enriched` and
`rideshare_dev.processed.trip_driver_assignment`.

## Dataset

Schemas, inherited NULLs, and KPI table grain:
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).

## Shared paths and assets

KPI column formulas, written by notebook **11** and reused by Module 9.

### `kpi_daily_trip_summary`

| Column | Formula |
|---|---|
| `trip_date` | key (NULL dates dropped) |
| `trip_count` | `count("*")` |
| `total_base_fare` | `sum(base_fare_amount)` |
| `total_tip` | `sum(tip_amount)` |
| `total_driver_payout` | `sum(driver_payout_amount)` |
| `total_distance_miles` | `sum(trip_distance_miles)` |
| `avg_distance_miles` | `round(avg(trip_distance_miles), 2)` |
| `avg_ride_duration_mins` | `round(avg(ride_duration_mins), 2)` |

### `kpi_zone_performance`

| Column | Formula |
|---|---|
| `pickup_borough`, `pickup_zone` | key |
| `pickup_location_id` | `max(pickup_location_id)` |
| `trip_count` | `count("*")` |
| `total_base_fare` | `sum(base_fare_amount)` |
| `total_tip` | `sum(tip_amount)` |
| `tip_percent_of_base` | `round(100 * sum(tip) / sum(base), 1)` when `sum(base) > 0`, else NULL — ratio of the sums, not the average of row percents |
| `avg_distance_miles` | `round(avg(trip_distance_miles), 2)` |
| `avg_ride_duration_mins` | `round(avg(ride_duration_mins), 2)` |

### `kpi_driver_productivity`

| Column | Formula |
|---|---|
| `driver_id` | key |
| `driver_name` | `max(driver_name)` |
| `trip_count` | `count("*")` |
| `total_distance_miles` | `sum(trip_distance_miles)` |
| `avg_ride_duration_mins` | `round(avg(ride_duration_mins), 2)` |
| `unique_service_types` | `sort_array(collect_set(service_type))` |
| `distance_dense_rank` | `dense_rank()` by `total_distance_miles` desc, after aggregation |

## Notebook 01 — GroupBy and Basic Aggregations

### Context

Turn trip rows into one summary row per service type.

### Learning objectives

- Predict and confirm the number of groups
- Name multiple aggregates with `agg()` and `alias()`
- Tell `count("*")` from `countDistinct()`

### Lesson flow

Output grain → `groupBy().agg()` → aliases → `count` vs `countDistinct`.

### Expected state

- Input: `trip_enriched`
- Output: none

### Next

`02 - NULL Handling in Aggregations`

## Notebook 02 — NULL Handling in Aggregations

### Context

See how NULL keys and NULL values change aggregate results.

### Learning objectives

- Compare `count("*")`, `count(column)`, and `countDistinct(column)`
- Explain why `groupBy()` keeps a NULL group but `countDistinct()` ignores NULL
- Decide when to replace NULL with zero before aggregating

### Lesson flow

Three counts → NULL group key → aggregates skip NULLs → `F.coalesce` to zero →
all-NULL group returns NULL.

### Expected state

- Input: `trip_enriched`
- Output: none

### Next

`03 - Filter Placement with WHERE and HAVING`

## Notebook 03 — Filter Placement with WHERE and HAVING

### Context

Filter rows before aggregation or groups after it.

### Learning objectives

- Filter rows before `agg()` (SQL `WHERE`)
- Filter groups after `agg()` (SQL `HAVING`)
- Decide where a condition belongs

### Lesson flow

Filter before aggregation → filter after aggregation → compare.

### Expected state

- Input: `trip_enriched`
- Output: none

### Next

`04 - Collections and Distinct Counts`

## Notebook 04 — Collections and Distinct Counts

### Context

Build a driver profile with collected values and distinct counts.

### Learning objectives

- Collect values with `collect_list()` and `collect_set()`
- Sort collected arrays with `sort_array()`
- Count distinct combinations across columns

### Lesson flow

`collect_list` → `collect_set` → `sort_array` → two-column `countDistinct`.

### Expected state

- Input: `trip_driver_assignment`
- Output: none
- Important values: **91** distinct routes across 100 assignments

### Next

`05 - Pivot`

## Notebook 05 — Pivot

### Context

Turn borough × service type counts into one column per service type.

### Learning objectives

- Turn column values into columns with `pivot()`
- Choose a column that is suitable to pivot

### Lesson flow

Two-key `groupBy` → `pivot` with explicit values → NULL cells → choosing a
pivot column.

### Expected state

- Input: `trip_enriched`
- Output: none
- Expected rows: **18** borough × service type combinations

### Next

`06 - Window Functions Fundamentals`

## Notebook 06 — Window Functions Fundamentals

### Context

Add aggregates and ranks to each row without collapsing rows.

### Learning objectives

- Compare `groupBy().agg()` with window aggregates
- Rank rows with `row_number()`, `rank()`, and `dense_rank()`
- Keep the top rows per group

### Lesson flow

`groupBy` vs `Window` → ranking functions → filter by rank.

### Expected state

- Input: `trip_driver_assignment`
- Output: none

### Next

`07 - Running Totals and Window Frames`

## Notebook 07 — Running Totals and Window Frames

### Context

Calculate running totals and first/last values with ordered window frames.

### Learning objectives

- Calculate a running total with `rowsBetween`
- Explain why the default frame gives tied rows the same total
- Read first and last values with `first_value()` and `last_value()`

### Lesson flow

Partition total → running total → default `RANGE` vs `ROWS` → first and last
values.

### Expected state

- Input: `trip_enriched`
- Output: none

### Next

`08 - Lag and Lead`

## Notebook 08 — Lag and Lead

### Context

Compare each day with the day before and after.

### Learning objectives

- Read previous and next rows with `lag()` and `lead()`
- Explain how `orderBy()` decides which rows they read
- Handle the NULL on the first and last row

### Lesson flow

Daily totals → `lag` / `lead` → day-over-day change → boundary NULLs.

### Expected state

- Input: `trip_enriched`
- Output: none

### Next

`09 - Top-N per Group and NULL Ordering`

## Notebook 09 — Top-N per Group and NULL Ordering

### Context

Pick the top rows per group, handle ties, and place NULLs when sorting.

### Learning objectives

- Choose `row_number()` or `rank()` when ties matter
- Control NULL placement with `asc_nulls_last()` and `desc_nulls_first()`

### Lesson flow

Top-N per group → tie at the cutoff → tie-breaker → NULL sort placement.

### Expected state

- Input: `trip_enriched`
- Output: none

### Next

`10 - Sampling`

## Notebook 10 — Sampling

### Context

Draw repeatable random subsets of rows.

### Learning objectives

- Sample rows with `sample()` and per group with `sampleBy()`
- Split a DataFrame with `randomSplit()`
- Use a `seed` to repeat a sample

### Lesson flow

`sample` → `sampleBy` → `randomSplit`.

### Expected state

- Input: `trip_enriched`
- Output: none

### Next

`11 - Build KPI Tables`

## Notebook 11 — Build KPI Tables

### Context

Write the three KPI tables for Module 9.

### Learning objectives

- Build each KPI table from the module's patterns
- Write and check a managed table with `saveAsTable`

### Lesson flow

Daily summary → zone summary → driver summary; for each: aggregate → preview →
write → read back.

### Expected state

- Input: `trip_enriched`, `trip_driver_assignment`
- Output: `kpi_daily_trip_summary`, `kpi_zone_performance`,
  `kpi_driver_productivity` in `rideshare_dev.processed`
- Expected rows: **14** / **20** / **12**

### Next

Module 9 — Spark SQL and DataFrame Interoperability.

## Minimum privileges required

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** on
  `rideshare_dev.processed`; **`SELECT`** on `trip_enriched` and
  `trip_driver_assignment`; **`CREATE TABLE`** on `rideshare_dev.processed`
  (`11 - Build KPI Tables.py` only)
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
