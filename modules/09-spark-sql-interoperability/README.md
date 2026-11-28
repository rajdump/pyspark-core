# Module 9 — Spark SQL and DataFrame Interoperability

## Purpose

Rewrite the Module 8 rideshare analytics in Spark SQL, and choose when to use
SQL, the DataFrame API, or both together. Nothing new is written to tables.

## What you'll learn

- Move between SQL and DataFrames with `%sql`, `spark.table`, `spark.sql`,
  and temp views
- Write SQL joins, aggregations, and filters that match DataFrame results
- Reshape and rank in SQL with `PIVOT` / `UNPIVOT`, windows, and `QUALIFY`
- Organize SQL with CTEs and pass values with named parameters
- Rebuild the Module 8 KPI calculations in Spark SQL

## Before you start

Finish Module 8 — Aggregations and Window Functions. This module reads
`rideshare_dev.processed.trip_enriched`,
`rideshare_dev.processed.trip_driver_assignment`,
`rideshare_dev.processed.kpi_daily_trip_summary`, and
`rideshare_dev.processed.kpi_zone_performance`.

KPI formulas are in `11-build-kpi-tables.py` in Module 8.

## Notebooks

1. `01-dual-api-foundations-and-when-to-choose.py` — the same query in SQL and in the DataFrame API
2. `02-sql-joins-aggregations-and-filtering.py` — joins, aggregations, and filters
3. `03-sql-pivot-unpivot-and-sampling.py` — `PIVOT`, `UNPIVOT`, and sampling
4. `04-sql-windows-and-qualify.py` — windows and `QUALIFY`
5. `05-ctes-and-parameterized-sql.py` — CTEs and named parameters
6. `06-end-to-end-sql-pipeline.py` — the three KPI calculations in Spark SQL, queries only

## Privileges

- Unity Catalog: **`USE CATALOG`** on `rideshare_dev`; **`USE SCHEMA`** on
  `rideshare_dev.processed`; **`SELECT`** on `trip_enriched`,
  `trip_driver_assignment`, `kpi_daily_trip_summary`, and
  `kpi_zone_performance`. Session temp views need no extra privilege.
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
