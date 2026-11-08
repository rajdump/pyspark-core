# Module 8 — Aggregations and Window Functions

## Purpose

Produce analytics-ready summaries and KPI tables from the Module 7 managed
tables.

## Learning objectives

By the end of this module, you'll be able to:

- Name and verify the **output grain** of grouped and windowed calculations
- Build aliased aggregates with single or composite keys, and reason about
  NULL keys, NULL values, and count semantics
- Choose whether to filter input rows (`WHERE`) or aggregated groups (`HAVING`)
- Use advanced aggregates and pivoting to summarize and reshape data
- Build windows for ranking, running calculations, and row-to-row comparisons
- Control NULL sort placement with **`asc_nulls_last` / `desc_nulls_first` /
  `desc_nulls_last`**
- Select **Top-N per group** (including tie-selection policy) and draw
  reproducible samples with **`sample`** / **`sampleBy`** / **`randomSplit`**
- Apply the module patterns in `11 - Build KPI Tables.py` to write three
  managed `kpi_*` tables for Module 9

## Prerequisites

Complete Module 7 notebooks **`01`–`07`**. You need:

| Asset | Rows / notes | Source |
|---|---|---|
| `rideshare_dev.processed.trip_enriched` | 106 — one per `trip_id`; 16 columns | Module 7 `07 - Build Unified Curated Tables.py` |
| `rideshare_dev.processed.trip_driver_assignment` | 100 — one per (`driver_id`, `trip_id`); 12 drivers, trips 1–100; 13 columns | Module 7 `07 - Build Unified Curated Tables.py` |

`trip_enriched` is the primary source for Notebooks **01–10**.
`trip_driver_assignment` appears where a **1:M** grain (many trips per driver)
makes a point that trip grain cannot. `01 - GroupBy and Basic Aggregations.py`
loads `trip_enriched` and summarizes it by `service_type`.
`02 - NULL Handling in Aggregations.py` teaches how inherited NULLs affect
aggregates; later notebooks name only the NULLs their example needs.

Also recall: Module 3 NULL / `F.coalesce`; Module 4 wide/`Exchange` stages;
Module 7 `02 - Join Cardinality, NULL Keys, and Cross Joins.py` (grain and key
profiling). `Window` + `row_number` ranking and Top-N filtering are
introduced in **06**; **09** adds tie handling and NULL placement.

Does **not** read `/Volumes/rideshare_dev/processed/output_files/practice/`
or Module 6 `/Volumes/rideshare_dev/processed/output_files/curated/` — the
managed tables already carry what this module needs.

## Dataset

Schemas, inherited NULLs, and group-key values:
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).
KPI column formulas: see Shared paths and assets below.

`11 - Build KPI Tables.py` writes Unity Catalog managed Delta tables with
`.mode("overwrite").saveAsTable(...)`. Module 9
`04 - SQL Windows and QUALIFY.py` reads the daily and zone tables. Module 9
`06 - End-to-End SQL Pipeline.py` calculates the same three KPIs in Spark
SQL from the source tables. It only runs the queries.

| Table | Grain / rows | Source |
|---|---|---|
| `rideshare_dev.processed.kpi_daily_trip_summary` | One row per **`trip_date`** — **14**. Explicitly drops NULL-`trip_date` trips **101–106** (that filter also removes all measure-NULL rows; remaining trips 1–100 are fully populated) | `trip_enriched` |
| `rideshare_dev.processed.kpi_zone_performance` | One row per (**`pickup_borough`**, **`pickup_zone`**) — **20**. All 106 rows; primary NULL-aggregate surface | `trip_enriched` |
| `rideshare_dev.processed.kpi_driver_productivity` | One row per **`driver_id`** — **12**. Includes fleet-wide `distance_dense_rank` after aggregate | `trip_driver_assignment` |

**Cleanup:** Module 5 `99 - Rideshare Project Cleanup and Reset.py` Level 4
(catalog teardown) drops these managed tables with the rest of
`rideshare_dev` — same as Module 7. Level 2 clears Module 6
`/Volumes/rideshare_dev/processed/output_files/curated/` Parquet only and
does **not** remove KPI tables.

## Shared paths and assets

Module-wide reused KPI formulas (consumed by notebook **11** and by Module 9).

### `kpi_daily_trip_summary` columns

| Column | Formula |
|---|---|
| `trip_date` | key |
| `trip_count` | `count("*")` |
| `total_base_fare` | `sum(base_fare_amount)` |
| `total_tip` | `sum(tip_amount)` |
| `total_driver_payout` | `sum(driver_payout_amount)` |
| `total_distance_miles` | `sum(trip_distance_miles)` — Module 9 running-total candidate |
| `avg_distance_miles` | `round(avg(trip_distance_miles), 2)` |
| `avg_ride_duration_mins` | `round(avg(ride_duration_mins), 2)` |

### `kpi_zone_performance` columns

| Column | Formula |
|---|---|
| `pickup_borough`, `pickup_zone` | composite key |
| `pickup_location_id` | `max(pickup_location_id)` — deterministic per zone |
| `trip_count` | `count("*")` |
| `total_base_fare`, `total_tip` | sums (NULL-skipping) |
| `tip_percent_of_base` | `when(sum(base_fare_amount) > 0, round(100 * sum(tip) / sum(base), 1)).otherwise(NULL)` — not avg of row percents |
| `avg_distance_miles`, `avg_ride_duration_mins` | rounded avgs |

NULL-affected pickup zones (contract): Financial District (104 base), Harlem
(106 base/tip/distance — densest), Astoria (103 tip/distance), Williamsburg
(105 distance only).

### `kpi_driver_productivity` columns

| Column | Formula |
|---|---|
| `driver_id` | key |
| `driver_name` | `max(driver_name)` |
| `trip_count` | `count("*")` |
| `total_distance_miles` | `sum(trip_distance_miles)` |
| `avg_ride_duration_mins` | `round(avg(ride_duration_mins), 2)` |
| `unique_service_types` | `sort_array(collect_set(service_type))` |
| `distance_dense_rank` | after agg: `dense_rank` over fleet by `total_distance_miles` desc |

## Notebook 01 — GroupBy and Basic Aggregations

### Context

Basic `groupBy()` syntax and aggregate functions on one key — no write.

### Learning objectives

- Explain how `groupBy()` turns individual rows into grouped summaries
- Calculate multiple aggregates with `agg()` and give each a clear name
- Tell the difference between counting rows and counting distinct values

### Lesson flow

Output grain by `service_type` (`distinct().count()` predicts,
`groupBy().count()` confirms); `groupBy().agg()` without and with `alias`
(`count`, `sum`, rounded `avg`, `min` / `max`); `count("*")` vs
`countDistinct("pickup_zone")` per service type. Equivalent SQL shown in
markdown. Grouped results hold only grouping keys and aggregates, not
non-grouped columns such as `trip_id` (key takeaway, no failing cell).

### Expected state

- Input: `trip_enriched`
- Output: none (no write)

### Next

`02 - NULL Handling in Aggregations`

## Notebook 02 — NULL Handling in Aggregations

### Context

How NULL values and NULL keys change aggregate results — no write.

### Learning objectives

- Compare `count("*")`, `count(column)`, and `countDistinct(column)` when
  NULL values are present
- Explain why `groupBy()` treats NULL as its own group, while
  `countDistinct()` ignores NULL
- Explain why `sum()`, `avg()`, `min()`, and `max()` skip NULLs, and why
  they return NULL when every value in a group is NULL
- Identify when to replace NULL with zero before aggregation, and how that
  changes the average

### Lesson flow

Three counts (`count("*")`, `count(column)`, `countDistinct`) across
columns, then per `service_type`; NULL key group vs `countDistinct` on
`payment_method` (6 groups vs 5; `unknown` ≠ `NULL`); `sum` / `avg` skip
NULL tips (`avg` vs `sum / count("*")`); `F.coalesce` to zero; small
handmade DataFrame where both `cash` fares are NULL → `sum` / `avg` /
`min` / `max` return NULL.

### Expected state

- Input: `trip_enriched`
- Output: none (no write)

### Next

`03 - Filter Placement with WHERE and HAVING`

## Notebook 03 — Filter Placement with WHERE and HAVING

### Context

Filter rows before aggregation or groups after it — no write.

### Learning objectives

- Filter individual rows before aggregation using `.filter()`, equivalent to
  SQL `WHERE`
- Filter aggregated groups using `.filter()` after `agg()`, equivalent to SQL
  `HAVING`
- Decide whether a condition belongs before or after aggregation

### Lesson flow

Filter before aggregation (`WHERE`) on borough tips over $5; filter after
aggregation (`HAVING`) on borough total tips over $90; `WHERE` vs `HAVING`
comparison; `.where()` is an alias for `.filter()`.

### Expected state

- Input: `trip_enriched`
- Output: none (no write)

### Next

`04 - Collections and Distinct Counts`

## Notebook 04 — Collections and Distinct Counts

### Context

Collection aggregates and multi-column distinct counts, using a single driver
profile story — no write.

### Learning objectives

- Collect grouped values into an array, keeping duplicates, with
  `collect_list()`
- Collect distinct grouped values into an array with `collect_set()`
- Sort a collected array with `sort_array()`
- Count distinct combinations of values across columns with `countDistinct()`

### Lesson flow

Drivers **D001** and **D002**: `collect_list` on service types (repeats
kept); `collect_set` (each type once; neither guarantees order);
`sort_array` on both; two-column `countDistinct` on pickup/drop-off
location IDs across all assignments.

### Expected state

- Input: `trip_driver_assignment`
- Output: none (no write)
- Important values: 100 assignments, **91** distinct routes

### Next

`05 - Pivot`

## Notebook 05 — Pivot

### Context

Reshape borough × service type trip counts with `pivot` — no write.

### Learning objectives

- Turn the values of a column into separate columns with `pivot()`
- Choose a column that is suitable to pivot
- Understand when pivoting is useful and when it should be avoided

### Lesson flow

`groupBy("pickup_borough", "service_type")` count; `groupBy` borough +
`pivot("service_type", service_types)` with an explicit value list
(equivalent SQL `PIVOT` in markdown); `NULL` cell = combination
absent, not 0; distinct count of `service_type` vs `trip_id` to show which
column is suitable to pivot.

### Expected state

- Input: `trip_enriched`
- Output: none (no write)
- Expected rows: **18** borough × service type combinations

### Next

`06 - Window Functions Fundamentals`

## Notebook 06 — Window Functions Fundamentals

### Context

Windows preserve input rows — contrast with `groupBy`. Drivers **D001** and
**D010** only (17 assignments).

### Learning objectives

- Compare `groupBy().agg()` with window aggregations
- Rank rows within each group with `row_number()`, `rank()`, and
  `dense_rank()`
- Filter ranked rows to select the top rows from each group

### Lesson flow

Per-driver trip count, total distance, and average distance with
`groupBy().agg()` vs `Window.partitionBy("driver_id")` (equivalent SQL in
markdown); rank trips by `trip_distance_miles` desc with `row_number` /
`rank` / `dense_rank`; keep the four longest trips per driver by filtering
each rank column `<= 4` (ties at the cutoff → **09**).

### Expected state

- Input: `trip_driver_assignment`
- Output: none (no write)

### Next

`07 - Running Totals and Window Frames`

## Notebook 07 — Running Totals and Window Frames

### Context

Ordered frames: running totals and `first_value` / `last_value` on a
9-row sample — **Brooklyn** and **Manhattan** trips on `2026-03-01` and
`2026-03-02` (2 Brooklyn, 7 Manhattan).

### Learning objectives

- Calculate a running total with
  `rowsBetween(Window.unboundedPreceding, Window.currentRow)`
- Explain why an `orderBy()` window without `rowsBetween()` gives tied rows
  the same total
- Read the first and last fare with `first_value()`, `last_value()`, and
  `Window.unboundedFollowing`

### Lesson flow

Partition-only borough total fare; running `base_fare_amount` ordered by
`trip_date`, `hour_of_day`, `trip_id` (default frame and explicit `ROWS` give
the same result because the order is unique); order by `trip_date` only →
default `RANGE` frame gives tied dates the same total; `ROWS` with
date-only order vs unique order (tied rows have no fixed order);
`first_value` / `last_value` with a frame ending at `currentRow` vs
`unboundedFollowing`.

### Expected state

- Input: `trip_enriched`
- Output: none (no write)
- Important values: with the default `RANGE` frame, all Manhattan trips on
  `2026-03-01` show **95.20**

### Next

`08 - Lag and Lead`

## Notebook 08 — Lag and Lead

### Context

Row-to-row comparisons across an ordered window using `lag()` and `lead()`.

### Learning objectives

- Compare adjacent rows using `lag()` and `lead()`
- Explain how `orderBy()` determines which rows `lag()` and `lead()` access
- Handle the `NULL` returned for the first row (`lag()`) and the last row
  (`lead()`)

### Lesson flow

Drop NULL-`trip_date` trips **101–106**, then daily `trip_count` and
`daily_base_fare` (14 days); `lag()` / `lead()` over
`Window.orderBy("trip_date")`;
`daily_change_in_revenue` = current − previous; `NULL` on the first row
(`lag`) and last row (`lead`); offsets are row positions.

### Expected state

- Input: `trip_enriched`
- Output: none (no write)

### Next

`09 - Top-N per Group and NULL Ordering`

## Notebook 09 — Top-N per Group and NULL Ordering

### Context

Top-N per group and NULL sort placement.

### Learning objectives

- Select Top-N per group (including tie-selection policy)
- Control NULL sort placement with `asc_nulls_last()`, `desc_nulls_first()`,
  and `desc_nulls_last()`

### Lesson flow

Top-2 longest trips per `service_type` (`row_number` + filter); `SHARED`
trips **20** and **96** tie at **8.87** miles — Top-1 with
`row_number() <= 1` vs `rank() <= 1`, then `trip_id` tie-breaker; NULL
placement on `STANDARD` (NULL distance: trips **103**, **105**, **106**)
with `asc()`, `asc_nulls_last()`, `desc_nulls_last()`, and
`desc_nulls_first()`.

### Expected state

- Input: `trip_enriched`
- Output: none (no write)

### Next

`10 - Sampling`

## Notebook 10 — Sampling

### Context

Draw reproducible subsets of rows with `sample`, `sampleBy`, and `randomSplit` — no write.

### Learning objectives

- Select a random portion of rows with `sample()`
- Select a different portion from each group with `sampleBy()`; groups you
  don't list are left out
- Divide a DataFrame into non-overlapping parts with `randomSplit()`
- Use a `seed` to get the same random rows on rerun

### Lesson flow

`sample` (`fraction=0.1`, `seed=42`; same input and seed give the same rows
in this lab);
`sampleBy` by `service_type` (`STANDARD` 0.2, `SHARED` 0.3, `PREMIUM` 0.3,
`XL` 0.5; omitted `UNKNOWN` gets fraction 0); `randomSplit([0.7, 0.3],
seed=42)`. Counts are approximate.

### Expected state

- Input: `trip_enriched`
- Output: none (no write)

### Next

`11 - Build KPI Tables`

## Notebook 11 — Build KPI Tables

### Context

Write three managed `kpi_*` Delta tables for Module 9.

### Learning objectives

- Apply the module patterns to write three managed `kpi_*` tables

### Lesson flow

Check source counts (106 / 100); for each table: prepare (drop NULL
`trip_date` for daily) → aggregate → preview → `.mode("overwrite")
.saveAsTable(...)` → read back and check the row count (14 / 20 / 12).
Driver rank uses an unpartitioned window (warning expected; 12 rows).
Formulas: see Shared paths and assets.

### Expected state

- Input: both managed tables (`trip_enriched`, `trip_driver_assignment`)
- Output: the three `kpi_*` tables at the Dataset grain/row counts.
  Formulas: Shared paths and assets.

### Next

Module 9 — Spark SQL and DataFrame Interoperability
(`01 - Dual API Foundations and When to Choose`).

## Minimum privileges required

- Unity Catalog (no catalog / external-location / volume DDL):
  - **`USE CATALOG`** on **`rideshare_dev`**
  - **`USE SCHEMA`** on **`rideshare_dev.processed`**
  - **`SELECT`** on **`rideshare_dev.processed.trip_enriched`** and
    **`rideshare_dev.processed.trip_driver_assignment`**
  - **`CREATE TABLE`** on **`rideshare_dev.processed`**
    (`11 - Build KPI Tables.py` only)
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
