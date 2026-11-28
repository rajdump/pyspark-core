# Module 3 — Data Cleaning, NULL Semantics, and Type Handling

## Purpose

Fix imperfect values and write NULL-aware predicates on hand-built rideshare
DataFrames — before file-based ingestion.

## What you'll learn

- Explain three-valued logic, and build NULL-safe predicates with
  `isNull` / `isNotNull`, the `isin` + NULL trap, and `eqNullSafe` / `<=>`
- Identify `NULL`, blanks, sentinels, and `NaN`, and normalize before drop or fill
- Use `na.drop`, `na.fill`, `na.replace`, and `F.coalesce`
- Cast with `cast` and `try_cast`, and handle numeric overflow and
  unparseable dates with Spark 4 / ANSI `try_*` helpers

## Before you start

Finish Module 2 — DataFrame Fundamentals. This module does not read a table
or file. The rows are built in the notebooks.

## Notebooks

1. `01-null-semantics-and-predicate-correctness.py` — three-valued logic and NULL-safe predicates
2. `02-missing-blank-and-sentinel-values.py` — normalize missing shapes, then drop or fill
3. `03-safe-type-casting.py` — `cast`, `try_cast`, and rejected rows
4. `04-numeric-overflow-and-date-timestamp-parsing.py` — overflow and unparseable dates

## Privileges

- Unity Catalog: none — hand-built DataFrames only
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
