---
aliases:
  - Course Progress
tags:
  - course/progress
  - status/started
updated: 2026-09-19
---

# Course progress

> [!important] Status authority
> [COURSE_MODULES](../COURSE_MODULES.md) owns roadmap status. This note
> summarizes repository state as of **2026-09-19** and does not override it.

## At a glance

| | |
|---|---|
| Planned modules | 21 |
| Complete | 01–10 |
| Started | 11 |
| Not started | 12–21 |
| Notebooks on disk | 60 |
| Current work | Module 11 — Delta Lake Transactions, Schema, and Maintenance |

Module 05 includes
`99 - Rideshare Project Cleanup and Reset.py` in its eight on-disk notebooks.

## Phase summary

Phases and their modules: [COURSE_MODULES — Phases](../COURSE_MODULES.md#phases).

## Module tracker

| Module | Roadmap | On disk |
|---|---|---:|
| [01](../01%20-%20Azure%20Databricks%20and%20Spark%20Foundations/README.md) | Complete | 3 |
| [02](../02%20-%20DataFrame%20Fundamentals/README.md) | Complete | 6 |
| [03](../03%20-%20Data%20Cleaning,%20NULL%20Semantics,%20and%20Type%20Handling/README.md) | Complete | 4 |
| [04](../04%20-%20Transformations,%20Actions,%20and%20Lazy%20Evaluation/README.md) | Complete | 5 |
| [05](../05%20-%20Reading,%20Writing,%20and%20Schemas/README.md) | Complete | 8 |
| [06](../06%20-%20Built-in%20Functions,%20Complex%20Types,%20and%20UDF%20Alternatives/README.md) | Complete | 4 |
| [07](../07%20-%20Joins%20and%20Set%20Operations/README.md) | Complete | 7 |
| [08](../08%20-%20Aggregations%20and%20Window%20Functions/README.md) | Complete | 8 |
| [09](../09%20-%20Spark%20SQL%20and%20DataFrame%20Interoperability/README.md) | Complete | 6 |
| [10](../10%20-%20Delta%20Lake%20Foundations/README.md) | Complete | 4 |
| [11](../11%20-%20Delta%20Lake%20Transactions%2C%20Schema%2C%20and%20Maintenance/README.md) | Started | 5 |
| 12–21 | Not started | — |

For row counts, output tables, and column contracts, use
[dataset overview](../docs/data/dataset-overview.md) and each module README —
not this note.

## Current focus

**Module 11 — Delta Lake Transactions, Schema, and Maintenance**

Roadmap status in [COURSE_MODULES](../COURSE_MODULES.md): **Started**.

Scope: Module 11 Major Topics in [COURSE_MODULES](../COURSE_MODULES.md) and
the [Module 11 README](../11%20-%20Delta%20Lake%20Transactions%2C%20Schema%2C%20and%20Maintenance/README.md).

Notebooks **00**, **01**, and **04** are on disk as lessons. **02** and
**03** are still scaffolds.

**Suggested sequence**

1. Finish notebooks **02** and **03** (`/write-lesson`).
2. Run in Azure Databricks, then mark Complete in
   [COURSE_MODULES](../COURSE_MODULES.md) when asked.

## Backlog

### High priority

- [ ] None.

### Lower priority

- [ ] Serverless compatibility for Modules 07 and 08 (optional follow-on;
  policy treats serverless as a check after Standard).
- [ ] Document `data/raw/parquet/zone_lookup.parquet` (20 rows) vs canonical
  JSON (22 rows, teaching zones 21–22) in dataset docs.
- [ ] Remove duplicate `.databricks` entries in `.gitignore` during config
  housekeeping.
- [ ] Testing strategy detail (Module 17).

## Related

- [[home|Vault home]]
- [[decisions|Course decisions]]
- [COURSE_MODULES](../COURSE_MODULES.md)
- [Compute validation policy](../docs/standards/compute-validation-policy.md)
