---
aliases:
  - Course Decisions
  - Decision Log
tags:
  - course/decisions
  - architecture
updated: 2026-10-26
---

# Course decisions

Index of **accepted** architecture, data, and pedagogy choices. Canonical
detail stays in the linked sources — this file records the decision and where
to read more.

Source precedence for facts: [AGENTS](../AGENTS.md) **Read for facts** section.
Roadmap status: [COURSE_MODULES](../COURSE_MODULES.md).

## Platform and scope

### D-001 — Batch data engineering only

Teach production-oriented **batch** pipelines. Exclude Structured Streaming
queries, streaming tables, machine learning, and general Azure
infrastructure administration. Auto Loader is the Module 15 exception in
[D-023](#d-023--auto-loader-in-module-15). Assume basic Python and SQL; no
prior Spark or Databricks experience required.

Sources: [README](../README.md), [COURSE_MODULES](../COURSE_MODULES.md)

### D-002 — Azure Databricks + Unity Catalog baseline

Azure Databricks Premium, Unity Catalog enabled, Databricks Runtime **17.3
LTS**, Spark **4.0.0**, Python **3.12**, Scala **2.13**. Do not claim a DBR
pin for serverless — it uses independently versioned environments.

Sources: [README — Technical baseline](../README.md#technical-baseline),
[compute validation policy](../docs/standards/compute-validation-policy.md)

### D-003 — Databricks source `.py` notebooks

Learner notebooks are `.py` with first line `# Databricks notebook source`,
`# COMMAND ----------` cell boundaries, and `# MAGIC` for markdown/SQL. Never
`.ipynb`.

Source: [notebook content standard](../docs/standards/notebook-content-standard.md)

### D-004 — GitHub is canonical remote

```text
Cursor local authoring → GitHub → Azure Databricks Git folder
```

Spark, Delta, and Unity Catalog run only in Azure Databricks. Local tooling
covers formatting, linting, typing, and non-Spark checks.

Sources: [README — Development workflow](../README.md#development-workflow),
[coding standards](../docs/standards/coding-standards.md)

### D-005 — Documentation owners

Each fact has one owning document; the owner list and precedence live in
[AGENTS — Read for facts](../AGENTS.md#read-for-facts). Agents do not
auto-update roadmap status.

## Data and pipeline

### D-006 — One rideshare dataset throughout

`trip`, `trip_time`, `payment`, `zone_lookup`, and nested `drivers` thread
through every module. Zones **21–22** are intentionally unmatched for outer-join
teaching.

Source: [dataset overview](../docs/data/dataset-overview.md)

### D-007 — Phase II pipeline progression

Modules 05–09 build one pipeline: landing → curated → managed Delta → KPI
Delta → SQL synthesis (diagram: [[home#Teaching pipeline (Modules 05–09)]]).

Modules 06–09 do not read `practice/`. Module 10 uses isolated lab folders
under `practice/` and lab tables; it does not mutate teaching tables.

Source: [dataset overview — Module pipeline](../docs/data/dataset-overview.md#module-pipeline)

### D-008 — `landing` / `processed` are not medallion layers

Catalog `rideshare_dev`; schemas `landing` and `processed`; volumes
`landing.source_files` and `processed.output_files`; folders `practice/` and
`curated/` inside the output volume. Formal medallion design is Module **13**;
first medallion build is Module **14**.

Source: [dataset overview](../docs/data/dataset-overview.md)

### D-009 — Fixed UC names; learner supplies storage

Course catalog, schema, volume, table, and external-location names are fixed.
Each learner supplies storage account, container, credential, and ADLS path in
Module 05 config cells. Storage credential creation is in course PDF material,
not this repo.

Sources: [Module 05 README](../05%20-%20Reading,%20Writing,%20and%20Schemas/README.md),
[permissions and governance](../docs/standards/permissions-and-governance.md)

### D-010 — Three permission systems

Azure RBAC, Databricks workspace permissions, and Unity Catalog privileges
are separate. UC reads need `USE CATALOG → USE SCHEMA → object privilege`.

Source: [permissions and governance](../docs/standards/permissions-and-governance.md)

## Authoring and validation

### D-011 — Standard all-purpose first

Validate on classic all-purpose **Standard** first. Use **Dedicated** only for
a verified API or teaching reason — never to hide a defect. Treat serverless as
a compatibility check. Jobs and pipeline-managed compute only in modules that
teach those systems.

Source: [compute validation policy](../docs/standards/compute-validation-policy.md)

### D-012 — Concrete, deliberate teaching

Explain before use; one concept path per notebook; worked example before
exercise; call out production mistakes; depth over API breadth.

Source: [notebook content standard](../docs/standards/notebook-content-standard.md)

### D-013 — DataFrame API and built-ins default

`from pyspark.sql import functions as F`; built-ins over UDFs; avoid
`.collect()` / `.toPandas()` unless data is small. Module 09 formalizes
dual-API patterns.

Source: [coding standards](../docs/standards/coding-standards.md)

### D-014 — Explicit schemas and safe conversions

Prefer explicit schemas over inference in production-shaped lessons. Under Spark
4 ANSI, prefer `try_cast` and `try_*` over disabling ANSI. Normalize before
drop/fill; keep rejected rows visible.

Sources: [Module 03 README](../03%20-%20Data%20Cleaning,%20NULL%20Semantics,%20and%20Type%20Handling/README.md),
[Module 05 README](../05%20-%20Reading,%20Writing,%20and%20Schemas/README.md)

## Module-specific contracts

### D-015 — Module 05 primary source formats

Module 05 lands **one** primary format per dataset; formats per dataset are in
[dataset overview — Source files](../docs/data/dataset-overview.md#source-files).

Source: [Module 05 README](../05%20-%20Reading,%20Writing,%20and%20Schemas/README.md)

### D-016 — Module 06 curated outputs

Module 06 writes curated Parquet `trip`, `payment`, and `drivers_flat`;
`UNKNOWN` / `unknown` are string sentinels, not NULL. Derived enrichments stay
in curated sources — they do not auto-flow to Module 07 targets. Grain, row
counts, and schemas:
[dataset overview — Module 6](../docs/data/dataset-overview.md#module-6--built-in-functions-complex-types-and-udf-alternatives).

Source: [Module 06 README](../06%20-%20Built-in%20Functions,%20Complex%20Types,%20and%20UDF%20Alternatives/README.md)

### D-017 — Module 07 join discipline

Know input grain before joining; predict → run → verify. For duplicate keys with
different payloads, use `Window` + `row_number` — not arbitrary
`dropDuplicates`.

Source: [Module 07 README](../07%20-%20Joins%20and%20Set%20Operations/README.md)

### D-018 — Module 07 managed table contracts

Approved 2026-08-05; runtime-verified.

Module 07 writes managed Delta `trip_enriched` and `trip_driver_assignment`.
Grain, row counts, and columns:
[dataset overview — Module 7](../docs/data/dataset-overview.md#module-7--joins-and-set-operations).
Excludes operational timing, full payment breakdown, and derived curated
enrichments. Production medallion tables are built in Module **14**.

Sources:
[BRD](../07%20-%20Joins%20and%20Set%20Operations/requirements/BRD.md),
[mappings](../07%20-%20Joins%20and%20Set%20Operations/requirements/)

### D-019 — Module 08 aggregation and window grain

Name output grain before and after aggregation. `groupBy` reduces rows;
windows preserve row count until a later filter. Top-N: `row_number <= N` vs
`rank <= N`; NULL sort placement must be intentional.

Source: [Module 08 README](../08%20-%20Aggregations%20and%20Window%20Functions/README.md)

### D-020 — Module 08 KPI managed Delta tables

Three `kpi_*` managed Delta tables via `saveAsTable`; cleanup via Module 05
**99** Level 4. Grain and row counts:
[dataset overview — Module 8](../docs/data/dataset-overview.md#module-8--aggregations-and-window-functions).

Source: [Module 08 README](../08%20-%20Aggregations%20and%20Window%20Functions/README.md)

### D-021 — 21-module roadmap (Phase III–V)

**Accepted 2026-08-13; extended to 21 modules.** [COURSE_MODULES](../COURSE_MODULES.md)
is the live owner of titles, per-module ownership, prerequisites, and status.

### D-022 — Security and portability

No committed secrets, cluster IDs, or hardcoded local paths. No personal
catalog names in public content. Treat the repo as public. Learners create
`databricks.yml` in Module **19** (deleted stub removed 2026-08-13).

Source: [coding standards](../docs/standards/coding-standards.md)

### D-023 — Auto Loader in Module 15

**Accepted 2026-10-26.** Amends [D-001](#d-001--batch-data-engineering-only).
Auto Loader is in scope for Module 15 only, as batch incremental file
ingestion (`cloudFiles` with a batch trigger). Structured Streaming queries,
streaming tables, and Auto Loader outside Module 15 stay out of scope.

Source: [COURSE_MODULES](../COURSE_MODULES.md) Module 15

## Open items

Tracked in [[progress#Backlog]] unless a new decision is needed:

- Optional serverless compatibility check for Modules 07–08
- Testing strategy detail (Module 17)

Course-content topics awaiting placement are in
[to_dos](../to_dos/to_dos.md).

## Known conflicts

None. BRD and mapping documents remain canonical for Module 07 columns.

## Related

- [[home|Vault home]]
- [[progress|Course progress]]
- [COURSE_MODULES](../COURSE_MODULES.md)
