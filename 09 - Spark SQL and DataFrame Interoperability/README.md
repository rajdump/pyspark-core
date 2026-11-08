# Module 9 — Spark SQL and DataFrame Interoperability

## Purpose

Rewrite the Module 8 rideshare analytics in Spark SQL, and choose when to use
SQL, the DataFrame API, or both together. Nothing new is written to tables.

## Learning objectives

By the end of this module, you'll be able to:

- Move between SQL and DataFrames with `%sql`, `spark.table`, `spark.sql`,
  and temp views
- Write SQL joins, aggregations, and filters that match DataFrame results
- Reshape and rank in SQL with `PIVOT` / `UNPIVOT`, windows, and `QUALIFY`
- Organize SQL with CTEs and pass values with named parameters
- Rebuild the Module 8 KPI calculations in Spark SQL

## Prerequisites

Module 8 — Aggregations and Window Functions. This module reads
`rideshare_dev.processed.trip_enriched`,
`rideshare_dev.processed.trip_driver_assignment`,
`rideshare_dev.processed.kpi_daily_trip_summary`, and
`rideshare_dev.processed.kpi_zone_performance`.

## Dataset

Schemas and table grain:
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md). KPI
formulas: Module 8
[Shared paths and assets](../08%20-%20Aggregations%20and%20Window%20Functions/README.md#shared-paths-and-assets).

## Notebook 01 — Dual API Foundations and When to Choose

### Context

Query the same table with SQL and with the DataFrame API.

### Learning objectives

- Query a table with `%sql`, `spark.table()`, and `spark.sql()`
- Query a DataFrame with SQL through `createOrReplaceTempView()`

### Lesson flow

`%sql` → `spark.table` → `spark.sql` → `CASE WHEN` band → temp view →
when to choose each.

### Expected state

- Input: `trip_enriched`
- Output: session temp view `trip_tip_band` only
- Expected rows: non-NULL tips **104**

### Next

`02 - SQL Joins, Aggregations, and Filtering`

## Notebook 02 — SQL Joins, Aggregations, and Filtering

### Context

Build one SQL query step by step, from projection to `HAVING`.

### Learning objectives

- Add columns with `CASE WHEN` and `COALESCE`
- Join two tables with qualified aliases, then `GROUP BY` and `HAVING`
- Find rows with no match using `NOT EXISTS`

### Lesson flow

Projection → `CASE WHEN` → `COALESCE` → `JOIN` and aliases → `GROUP BY` →
`HAVING` → `NOT EXISTS`.

### Expected state

- Input: `trip_enriched`, `trip_driver_assignment`
- Output: none
- Expected rows: projection **106**; after `JOIN` **100**; `GROUP BY` **3**;
  `HAVING` **2**; no driver **6** (trips 101–106)
- Important values: tier counts high 15 / standard 64 / other 21
- Expected failure: unqualified `service_type` after the join
  (`AMBIGUOUS_REFERENCE`)

### Next

`03 - SQL Pivot, Unpivot, and Sampling`

## Notebook 03 — SQL Pivot, Unpivot, and Sampling

### Context

Reshape trip counts between rows and columns in SQL, then sample rows.

### Learning objectives

- Turn service types into columns with `PIVOT` and fill gaps with `COALESCE`
- Turn columns back into rows with `UNPIVOT`
- Sample rows with `TABLESAMPLE`

### Lesson flow

Borough × service counts → `PIVOT` → `COALESCE` in a temp view → `UNPIVOT` →
`TABLESAMPLE`.

### Expected state

- Input: `trip_enriched`
- Output: session temp view `borough_service_wide` only
- Expected rows: borough × service counts **18**; `PIVOT` **5**; `UNPIVOT`
  **25**

### Next

`04 - SQL Windows and QUALIFY`

## Notebook 04 — SQL Windows and QUALIFY

### Context

Rewrite Module 8 window patterns in SQL and filter ranks with `QUALIFY`.

### Learning objectives

- Rank rows within groups and keep the top rows with `QUALIFY`
- Calculate a running total and compare with the previous row using `LAG`

### Lesson flow

`ROW_NUMBER` → `QUALIFY` → subquery equivalent → running total → `LAG` →
direction `CASE`.

### Expected state

- Input: `kpi_zone_performance`, `kpi_daily_trip_summary`
- Output: none
- Expected rows: ranked zones **20**; Top-2 **9**; daily rows **14**
- Important values: final `running_distance` **793.20**

### Next

`05 - CTEs and Parameterized SQL`

## Notebook 05 — CTEs and Parameterized SQL

### Context

Organize multi-step SQL with CTEs and pass values as named parameters.

### Learning objectives

- Name query steps with one or more CTEs
- Pass values into SQL with named parameters such as `:borough`

### Lesson flow

Single CTE → multiple CTEs → nested-subquery contrast → `:borough`
parameter → CTE with a parameter.

### Expected state

- Input: `trip_enriched`
- Output: none
- Expected rows: **5** per borough query; **1** per parameter run
- Important values: tip share Manhattan **43.7%**, Queens **11.2%**

### Next

`06 - End-to-End SQL Pipeline`

## Notebook 06 — End-to-End SQL Pipeline

### Context

Calculate the three Module 8 KPIs in Spark SQL without writing tables.

### Learning objectives

- Rebuild the Module 8 KPI calculations in Spark SQL with the same formulas

### Lesson flow

Source checks → daily summary → zone summary → driver summary with
`DENSE_RANK`.

### Expected state

- Input: `trip_enriched`, `trip_driver_assignment`
- Output: none — does not write the `kpi_*` tables
- Expected rows: dated trips **100**; daily **14**; zones **20**; drivers
  **12**

### Next

Module 10 — Delta Lake Foundations.

## Minimum privileges required

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** on
  `rideshare_dev.processed`; **`SELECT`** on `trip_enriched`,
  `trip_driver_assignment`, `kpi_daily_trip_summary`, and
  `kpi_zone_performance`. Session temp views need no extra privilege.
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
