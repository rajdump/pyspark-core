# Module 9 — Spark SQL and DataFrame Interoperability

## Purpose

Re-express DataFrame-based rideshare analytics in Spark SQL and choose
deliberate SQL–DataFrame interoperability patterns.

## Learning objectives

By the end of this module, you'll be able to:

- Choose among direct `%sql`, `spark.table`, `spark.sql`→DataFrame, and
  DF→`createOrReplaceTempView` for a given task
- Write SQL joins with qualified aliases, `CASE WHEN`, `COALESCE`,
  `GROUP BY`, `HAVING`, and `NOT EXISTS`
- Reshape with SQL `PIVOT` / `UNPIVOT` and contrast SQL `TABLESAMPLE` with
  seeded DataFrame sampling
- Rank and filter with window `OVER` + `QUALIFY`, and compute running
  totals / `LAG` on daily KPI grain
- Compose multi-step logic with CTEs and named `:params` passed through
  `args` (not pasted into the query text)
- Rebuild the three Module 8 KPI calculations in Spark SQL

## Prerequisites

Complete Module 8 notebooks **`01`–`11`**. You need:

| Asset | Rows / notes | Source |
|---|---|---|
| `rideshare_dev.processed.trip_enriched` | 106 — one per `trip_id`; 16 columns | Module 7 `07 - Build Unified Curated Tables.py` |
| `rideshare_dev.processed.trip_driver_assignment` | 100 — one per (`driver_id`, `trip_id`); trips 1–100; trips **101–106** have no driver | Module 7 `07 - Build Unified Curated Tables.py` |
| `rideshare_dev.processed.kpi_daily_trip_summary` | 14 — one per `trip_date` | Module 8 `11 - Build KPI Tables.py` |
| `rideshare_dev.processed.kpi_zone_performance` | 20 — one per (`pickup_borough`, `pickup_zone`) | Module 8 `11 - Build KPI Tables.py` |

Also recall: Module 2 `06 - Querying DataFrames with SQL.py` (temp views /
`%sql` / `spark.sql`); Module 7 join patterns; Module 8 aggregates, pivot,
windows, and KPI formulas — this module **re-expresses**, it does not
re-teach.

Does **not** write managed tables or touch
`/Volumes/rideshare_dev/processed/output_files/practice/` /
`/Volumes/rideshare_dev/processed/output_files/curated/`.

## Dataset

Schemas, join keys, and KPI contracts:
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md) and
Module 8 [`README.md`](../08%20-%20Aggregations%20and%20Window%20Functions/README.md#shared-paths-and-assets)
(Shared paths and assets).

| Role | Location |
|---|---|
| Reads | Unity Catalog managed tables listed above |
| Writes | **None** to managed tables — session temp views only (below) |

Session temp views: `01 - Dual API Foundations and When to Choose.py` and
`03 - SQL Pivot, Unpivot, and Sampling.py`.

`06 - End-to-End SQL Pipeline.py` calculates the same three Module 8 KPIs
in Spark SQL from `trip_enriched` and `trip_driver_assignment`. It only
runs the queries; it does not write `kpi_daily_trip_summary`,
`kpi_zone_performance`, or `kpi_driver_productivity`.

**Cleanup:** Module 5 `99 - Rideshare Project Cleanup and Reset.py` Level 4
drops these managed tables with the rest of `rideshare_dev`. This module
creates nothing durable to tear down.

## Notebook 01 — Dual API Foundations and When to Choose

### Context

Choose among `%sql`, `spark.table`, `spark.sql`→DataFrame, and DF→temp view.
No `GROUP BY`.

### Learning objectives

- Choose among direct `%sql`, `spark.table`, `spark.sql`→DataFrame, and
  DF→`createOrReplaceTempView` for a given task

### Lesson flow

`%sql` on the UC table (`LIMIT 5`, `SHOW TABLES`, `DESCRIBE TABLE`); same
query with `spark.table` + `select` / `limit`; `spark.sql`→DF keeping
non-NULL tips (**104**); `%sql` `CASE WHEN` → `tip_amount_band` (≠ Module 6
percent `tip_band`); same column with `F.when`, then
`createOrReplaceTempView("trip_tip_band")` and `%sql`; when-to-choose
table. **No `GROUP BY`.**

### Expected state

- Input: `trip_enriched`
- Output: session temp view `trip_tip_band` only
- Expected rows: non-NULL tips **104**

### Next

`02 - SQL Joins, Aggregations, and Filtering`

## Notebook 02 — SQL Joins, Aggregations, and Filtering

### Context

Build one SQL query step by step: projection through `HAVING`, including a
deliberate ambiguous reference, then `NOT EXISTS`.

### Learning objectives

- Add calculated columns with `CASE WHEN` and `COALESCE`
- Join two tables and qualify column names with table aliases
- Summarize rows with `GROUP BY` and filter groups with `HAVING`
- Find rows with no match using `NOT EXISTS`

### Lesson flow

Projection → service `tier` `CASE` (`PREMIUM` high; `STANDARD` / `XL`
standard; else other) → `COALESCE(tip_amount, 0)` as `safe_tip` →
`INNER JOIN` `trip_driver_assignment` (deliberate `AMBIGUOUS_REFERENCE` on
`service_type`, then fix with `t.` aliases) → `GROUP BY tier` →
`HAVING total_base_fare > 500` → `NOT EXISTS` trips with no driver
(`LEFT ANTI JOIN` mentioned).

### Expected state

- Input: `trip_enriched`, `trip_driver_assignment`
- Output: none to managed tables
- Expected rows: projection **106**; after JOIN **100**; `GROUP BY` **3**;
  after `HAVING` **2**; no driver **6** (trips 101–106)
- Important values: tier trip counts high 15 / standard 64 / other 21;
  `other` (308.68) is removed by `HAVING`
- Expected failure: unqualified `service_type` after the join
  (`AMBIGUOUS_REFERENCE`)

### Next

`03 - SQL Pivot, Unpivot, and Sampling`

## Notebook 03 — SQL Pivot, Unpivot, and Sampling

### Context

SQL `PIVOT` / `UNPIVOT` and a brief `TABLESAMPLE` contrast.

### Learning objectives

- Reshape with SQL `PIVOT` / `UNPIVOT` and contrast SQL `TABLESAMPLE` with
  seeded DataFrame sampling

### Lesson flow

Borough×service counts (**18**) → `PIVOT` five listed service types (**5**
borough rows; missing combination = `NULL`) → `COALESCE` zeros in SQL
`CREATE OR REPLACE TEMP VIEW borough_service_wide` → `UNPIVOT` back to rows
(**25**; zeros kept, `NULL`s would be excluded by default) →
`TABLESAMPLE (25 PERCENT)` without a seed; `REPEATABLE (seed)` and PySpark
`.sample(seed=...)` / `.fillna` / `.unpivot` contrasts in Key Takeaways.

### Expected state

- Input: `trip_enriched`
- Output: session temp view `borough_service_wide` only (not a
  managed-table write)
- Expected rows: borough×service counts **18**; `PIVOT` **5**; `UNPIVOT`
  **25**

### Next

`04 - SQL Windows and QUALIFY`

## Notebook 04 — SQL Windows and QUALIFY

### Context

Window `OVER` + `QUALIFY`, and running totals / `LAG` on daily KPI grain.

### Learning objectives

- Rank and filter with window `OVER` + `QUALIFY`
- Compute running totals / `LAG` on daily KPI grain

### Lesson flow

Part 1: `ROW_NUMBER` zones by `total_tip` within each borough → `QUALIFY`
Top-2 (Staten Island has one zone) → subquery + `WHERE` equivalent. Part 2
on daily grain: running `total_distance_miles` with `ROWS BETWEEN UNBOUNDED
PRECEDING AND CURRENT ROW` → `LAG` and `distance_change` → direction
`CASE` (`n/a` on the first day, then up / down / flat).

### Expected state

- Input: `kpi_zone_performance`, `kpi_daily_trip_summary`
- Output: none to managed tables
- Expected rows: ranked zones **20**; Top-2 by tip **9** (subquery
  version: same **9**); daily rows **14**
- Important values: final `running_distance` **793.20**

### Next

`05 - CTEs and Parameterized SQL`

## Notebook 05 — CTEs and Parameterized SQL

### Context

CTEs and named `:params` — values passed as parameters, not pasted into the
query text.

### Learning objectives

- Name a query step with a CTE (`WITH ... AS`)
- Combine several CTEs in one query
- Pass values into SQL with named parameters such as `:borough`
- Use CTEs and named parameters together

### Lesson flow

Single CTE `borough_tips` (**5** boroughs) → two CTEs (`borough_tips`,
`fleet_total`) for each borough's tip share (**5**) → same query with
nested subqueries → nested-subquery version with `:borough` via
`spark.sql(..., args=...)`, run for Manhattan and Queens → CTE version
with the same parameter.

### Expected state

- Input: `trip_enriched`
- Output: none to managed tables
- Expected rows: **5** per borough query; parameter runs **1** each
- Important values: tip share Manhattan **43.7%**, Queens **11.2%**

### Next

`06 - End-to-End SQL Pipeline`

## Notebook 06 — End-to-End SQL Pipeline

### Context

Calculate the three Module 8 KPIs in Spark SQL, with the same formulas.
Queries only.

### Learning objectives

- Rebuild the three Module 8 KPI calculations in Spark SQL

### Lesson flow

Check source counts (106 / 100). Daily summary: drop NULL `trip_date`
(**100** rows), then `GROUP BY trip_date` (**14**). Zone summary: group by
pickup zone with counts and sums, then add `tip_percent_of_base` `CASE` and
averages (**20**, all **106** trips). Driver summary: CTE `driver_agg`
(**12**), then `DENSE_RANK` by total distance. Does not write
the Module 8 `kpi_*` tables. Formulas: Module 8 Shared paths and assets.

### Expected state

- Input: `trip_enriched`, `trip_driver_assignment`
- Output: none — does not write `kpi_daily_trip_summary`,
  `kpi_zone_performance`, or `kpi_driver_productivity`
- Expected rows: dated trips **100**; daily **14**; zones **20**; drivers
  **12**

### Next

Module 10 — Delta Lake Foundations (`01 - Parquet Rewrite vs Delta UPDATE`).

## Minimum privileges required

- Unity Catalog (no catalog/schema/table DDL, no managed-table writes):
  - **`USE CATALOG`** on **`rideshare_dev`**
  - **`USE SCHEMA`** on **`rideshare_dev.processed`**
  - **`SELECT`** on:
    - `rideshare_dev.processed.trip_enriched`
    - `rideshare_dev.processed.trip_driver_assignment`
    - `rideshare_dev.processed.kpi_daily_trip_summary`
    - `rideshare_dev.processed.kpi_zone_performance`
  - Session temp views are allowed
    (`01 - Dual API Foundations and When to Choose.py`,
    `03 - SQL Pivot, Unpivot, and Sampling.py`); that is not schema/table
    DDL on `rideshare_dev.processed`
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
