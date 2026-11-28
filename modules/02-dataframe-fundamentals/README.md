# Module 2 — DataFrame Fundamentals

## Purpose

Build core DataFrame fluency: create, inspect, reshape, express, filter, and
query through temp views and Spark SQL.

## What you'll learn

- Create DataFrames from Python rows four ways: unnamed or named, with an
  inferred schema, a DDL string, or a `StructType`
- Inspect contents, structure, size, and summary stats
- Select, add, rename, and drop columns, and build expressions with
  `F.col`, `F.lit`, `F.when` / `otherwise`, `F.expr`, and `selectExpr`
- Filter with `filter` / `where`, including the first NULL and blank traps
- Query through session temp views (`%sql`, `spark.sql`) and a classic-only
  global temporary view

## Before you start

Finish Module 1 — Azure Databricks and Spark Foundations.

Read the matching page in the course Notion hub before notebooks **01–05**.
This module does not read a table or file. The rows are built in the notebooks.

## Notebooks

1. `01 - Creating DataFrames.py` — four ways to build a DataFrame
2. `02 - Inspecting DataFrames.py` — contents, structure, size, and summary stats
3. `03 - Selecting and Transforming Columns.py` — select, add, rename, and drop columns
4. `04 - SQL Expressions in DataFrame Code.py` — column expressions and `selectExpr`
5. `05 - Filtering Rows.py` — `filter` / `where`, including NULL and blanks
6. `06 - Querying DataFrames with SQL.py` — temp views and Spark SQL

## Privileges

- Unity Catalog: none — this module does not read or write governed data
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
