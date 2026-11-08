# Module 5 — Reading, Writing, and Schemas

## Purpose

Land the rideshare dataset on Unity Catalog Volumes, then read and write each
production file format. Compare schema inference with explicit schemas, and
preview the difference between files and managed tables.

## Learning objectives

By the end of this module, you'll be able to:

- Set up the course catalog, schemas, and volumes, and land the source files
- Read CSV, JSON Lines, Parquet, XML, and Avro with inferred, embedded, and
  explicit schemas
- Write each format back and check which types survive the round trip
- Choose a save mode and write a partitioned output
- Tell files on a Volume from a managed table

## Prerequisites

Module 4 — Transformations, Actions, and Lazy Evaluation. Each learner uses
their own Azure storage account and Azure Databricks workspace.

### Before Notebook 01

1. Azure Databricks workspace with Unity Catalog
2. **`CREATE CATALOG`** and **`CREATE EXTERNAL LOCATION`** on the metastore,
   plus **`CREATE EXTERNAL LOCATION`** on your storage credential
3. ADLS Gen2 account and container, an access connector with RBAC on the
   storage, and a storage credential that uses it (not created in this repo)
4. This repo as a Databricks Git folder; open Notebook **01** from it
5. Read the **Unity Catalog objects** and **Unity Catalog Volumes and Data
   Landing** Notion lessons
6. Put your Azure values in the config cell of notebooks **01** and **99**

## Dataset

Source files, Volume paths, controlled-bad variants, and UC objects:
[`docs/data/dataset-overview.md`](../docs/data/dataset-overview.md).
Notebooks read from `/Volumes/rideshare_dev/landing/source_files/{dataset}/`
and write practice outputs under
`/Volumes/rideshare_dev/processed/output_files/practice/`.

## Notebook 01 — Unity Catalog Volumes and Data Landing

### Context

Create the course's Unity Catalog objects and land the source files.

### Learning objectives

- Register the ADLS path as an external location
- Create the catalog, schemas, and volumes used by the course
- Copy the source files into the landing volume and verify them

### Lesson flow

Config cell → ADLS project folder → external location and Test connection →
catalog → `landing` schema and volume → copy files → verify → `processed`
schema and volume.

### Expected state

- Input: repo `data/raw` and your config-cell values
- Output: external location `el_rideshare_dev`; catalog `rideshare_dev`;
  volumes `landing.source_files` and `processed.output_files`; landing files
  for each dataset, including the controlled-bad CSVs

### Next

`02 - Reading CSV`

## Notebook 02 — Reading CSV

### Context

Read `trip` from landing and compare `inferSchema` with an explicit schema.

### Learning objectives

- Read CSV with an explicit schema vs `inferSchema`
- Handle malformed records with the CSV read modes
- Apply a light reshape and write a practice output

### Lesson flow

Header option → `inferSchema` → explicit schema (DDL and `StructType`) →
malformed records (`FAILFAST` / `PERMISSIVE` / `DROPMALFORMED`) → reshape →
CSV round trip.

### Expected state

- Input: landing `trip`
- Output: practice CSV outputs

### Next

`03 - Reading JSON`

## Notebook 03 — Reading JSON

### Context

Read `zone_lookup` (JSON Lines) and handle missing, extra, and multiline JSON.

### Learning objectives

- Explain what JSON Lines means
- Handle missing and extra fields with an explicit schema
- Read multiline JSON with `multiLine=True`

### Lesson flow

JSON Lines → inferred vs explicit schema → missing and extra fields →
multiline JSON → JSON round trip.

### Expected state

- Input: landing `zone_lookup`
- Expected rows: **22**

### Next

`04 - Reading Parquet`

## Notebook 04 — Reading Parquet

### Context

Read `trip_time` and see why Parquet needs no `inferSchema`.

### Learning objectives

- Explain why Parquet does not need `inferSchema`
- Explain how Parquet matches schema columns to file columns
- Write Parquet and read it back with its types

### Lesson flow

Types from the footer → explicit schema → reshape (rename `hour_of_day` →
`pickup_hour`) → Parquet round trip.

### Expected state

- Input: landing `trip_time`
- Expected rows: **100**

### Next

`05 - Reading XML`

## Notebook 05 — Reading XML

### Context

Read `drivers` with `rowTag` and select fields inside nested columns.

### Learning objectives

- Explain why the XML reader needs `rowTag`
- Explain how nested XML elements become nested columns
- Select a field inside a nested column

### Lesson flow

Read without and with `rowTag` → inferred schema → nested `vehicle` and
`trips_assigned` → dot notation → write the flat subset as JSON.

### Expected state

- Input: landing `drivers`
- Expected rows: **12**
- Expected failure: read without `rowTag`

### Boundaries

No `explode` — flattening is Module 6.

### Next

`06 - Reading Avro`

## Notebook 06 — Reading Avro

### Context

Read `payment` and use the schema stored in the Avro file.

### Learning objectives

- Read Avro and inspect the schema stored in the file
- Explain how Avro matches schema fields to file fields
- Write Avro and read the output back

### Lesson flow

Schema from the file → explicit schema, matched by name → reshape → Avro
round trip.

### Expected state

- Input: landing `payment`
- Expected rows: **100**

### Next

`07 - Write Patterns and Table Preview`

## Notebook 07 — Write Patterns and Table Preview

### Context

Practice save modes and partitioned writes, then compare Delta files with a
managed table.

### Learning objectives

- Use the four save modes and write a partitioned output
- Create a managed table with `saveAsTable`
- Compare `saveAsTable` and `insertInto` when column order differs

### Lesson flow

Save modes → partitioned write → Delta files on a Volume → managed
`saveAsTable` → `saveAsTable` vs `insertInto` → files vs tables.

### Expected state

- Input: landing `trip_time` (**100** rows)
- Output: managed tables `rideshare_dev.processed.trip_time_preview` and
  `rideshare_dev.processed.zone_demo`; practice outputs
- Important values: save-mode demo **5** rows after `overwrite`, **10**
  after `append`, unchanged after `ignore`
- Expected failure: `errorifexists` when the output already exists

### Next

Module 6 `01 - Column Transforms with Built-in Functions`.

## Notebook 99 — Rideshare Project Cleanup and Reset

### Context

Reset the project if something goes wrong; every level is off by default.

### Learning objectives

- Clear outputs at the level you need
- Tear down the project while keeping the storage credential

### Lesson flow

- Level 1: clear `practice/`
- Level 2: clear all `curated/` folders (re-run Module 6 onward)
- Level 3: clear landing and recopy with notebook **01**
- Level 4: drop the catalog (including managed tables from later modules),
  delete the ADLS project folder, drop the external location

### Expected state

Not applicable — no persistent data state.

### Boundaries

Levels 2 and 4 delete outputs from later modules; turn a flag on only when
you intend that.

### Next

Back to `01 - Unity Catalog Volumes and Data Landing`.

## Minimum privileges required

- Unity Catalog: **`CREATE CATALOG`** and **`CREATE EXTERNAL LOCATION`** on
  the metastore; **`CREATE EXTERNAL LOCATION`** on your storage credential;
  **`CREATE SCHEMA`**, **`CREATE VOLUME`**, and read/write on the course
  volumes; **`CREATE TABLE`** on `rideshare_dev.processed` (notebook **07**)
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
- Azure RBAC: permissions on your storage account for the access connector
  behind your storage credential. This lab doesn't use File Events, so the
  File Events Read check in Test connection doesn't need to succeed.
