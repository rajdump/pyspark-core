# Module 5 — Reading, Writing, and Schemas

## Purpose

Land the rideshare dataset on Unity Catalog Volumes, then read each
production file format and write practice outputs. Compare schema inference
with explicit schemas, and preview the difference between files and managed
tables.

## What you'll learn

- Set up the course catalog, schemas, and volumes, and land the source files
- Read CSV, JSON Lines, Parquet, XML, and Avro with inferred, embedded, and
  explicit schemas
- Write CSV, JSON, Parquet, and Avro back and check which types survive the
  round trip
- Choose a save mode and write a partitioned output
- Tell files on a Volume from a managed table

## Before you start

Finish Module 4 — Transformations, Actions, and Lazy Evaluation. You use your
own Azure storage account and Azure Databricks workspace.

Before notebook **01**:

- Unity Catalog is enabled, and you can **`CREATE CATALOG`** and
  **`CREATE EXTERNAL LOCATION`**
- An ADLS Gen2 account and container, an access connector with RBAC on that
  storage, and a storage credential that uses it (the credential is not
  created in this repo)
- This repo as a Databricks Git folder
- The Notion lessons **Unity Catalog objects** and **Unity Catalog Volumes
  and Data Landing**
- Your Azure values in the config cell of notebooks **01** and **99**

Landing files and the practice output folder are described in
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).

## Notebooks

1. `01 - Unity Catalog Volumes and Data Landing.py` — catalog, volumes, and landing files
2. `02 - Reading CSV.py` — read and write CSV
3. `03 - Reading JSON.py` — read and write JSON Lines
4. `04 - Reading Parquet.py` — read and write Parquet
5. `05 - Reading XML.py` — read XML and write a flat JSON subset
6. `06 - Reading Avro.py` — read and write Avro
7. `07 - Write Patterns and Table Preview.py` — save modes, partitioned writes, and a managed table
8. `99 - Rideshare Project Cleanup and Reset.py` — optional reset; every level is off by default

## What you'll have at the end

- External location `el_rideshare_dev`
- Catalog `rideshare_dev`, with volumes `landing.source_files` and
  `processed.output_files`
- Landing files for each dataset, including the controlled-bad CSVs
- Practice outputs in the `practice/` folder of volume
  `rideshare_dev.processed.output_files`
- Managed tables `rideshare_dev.processed.trip_time_preview` and
  `rideshare_dev.processed.zone_demo`

Paths and file names are in
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).

## Privileges

- Unity Catalog: **`CREATE CATALOG`** and **`CREATE EXTERNAL LOCATION`** on
  the metastore; **`CREATE EXTERNAL LOCATION`** on your storage credential;
  **`CREATE SCHEMA`**, **`CREATE VOLUME`**, and read/write on the course
  volumes; **`CREATE TABLE`** on `rideshare_dev.processed` (notebook **07**)
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
- Azure RBAC: permissions on your storage account for the access connector
  behind your storage credential. This lab doesn't use File Events, so the
  File Events Read check in Test connection doesn't need to succeed.
