# Module 1 — Azure Databricks and Spark Foundations

## Purpose

Build a mental model of how Spark executes code, then work in the Databricks
notebook — before real data-engineering logic.

## What you'll learn

- Confirm the live `SparkSession` (`spark`), Spark version, and application
  id on classic all-purpose compute
- Work in a notebook: shared Python state, magics (`%sql`, `%fs`, `%sh`),
  and `dbutils.fs`
- Build a first DataFrame from Python rows and inspect it with `show`,
  `display`, and `printSchema`

## Before you start

This is the first module. You need basic Python and basic SQL, as described
in the root [`README.md`](../README.md#who-this-is-for).

Read the matching page in the course Notion hub before each notebook
(Notion 10, 12, and 13). This module does not read a table or file.

## Notebooks

1. `01 - Apache Spark Architecture.py` — confirm the live Spark session
2. `02 - Databricks Workspace and Notebook.py` — shared Python state, magics, and `dbutils.fs`
3. `03 - Your First DataFrame.py` — a first DataFrame from Python rows

## Privileges

- Unity Catalog: none — this module does not read or write governed data
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
