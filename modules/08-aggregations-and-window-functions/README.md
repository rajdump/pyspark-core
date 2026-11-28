# Module 8 — Aggregations and Window Functions

## Purpose

Summarize the Module 7 tables with grouped and window calculations, then
write three KPI tables for Module 9.

## What you'll learn

- Decide the output grain of a grouped or windowed result and verify it
- Aggregate correctly when keys and values contain NULLs
- Reshape grouped results with collections and `pivot`
- Rank, compare, and total rows with window functions
- Write managed `kpi_*` tables from those patterns

## Before you start

Finish Module 7 — Joins and Set Operations. This module reads
`rideshare_dev.processed.trip_enriched` and
`rideshare_dev.processed.trip_driver_assignment`.

## Notebooks

1. `01-groupby-and-basic-aggregations.py` — one summary row per group
2. `02-null-handling-in-aggregations.py` — NULL keys and NULL values
3. `03-filter-placement-with-where-and-having.py` — filter rows or groups
4. `04-collections-and-distinct-counts.py` — collect values and distinct counts
5. `05-pivot.py` — turn values into columns
6. `06-window-functions-fundamentals.py` — aggregates and ranks without collapsing rows
7. `07-running-totals-and-window-frames.py` — running totals and frames
8. `08-lag-and-lead.py` — the previous and next row
9. `09-top-n-per-group-and-null-ordering.py` — top rows, ties, and NULL sort order
10. `10-sampling.py` — repeatable random subsets
11. `11-build-kpi-tables.py` — write the three KPI tables

## What you'll have at the end

Three managed tables in `rideshare_dev.processed`:

- `kpi_daily_trip_summary`
- `kpi_zone_performance`
- `kpi_driver_productivity`

The formulas are in `11-build-kpi-tables.py`. Grain and row counts are in
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).

## Privileges

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** on
  `rideshare_dev.processed`; **`SELECT`** on `trip_enriched` and
  `trip_driver_assignment`; **`CREATE TABLE`** on `rideshare_dev.processed`
  (`11-build-kpi-tables.py` only)
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
