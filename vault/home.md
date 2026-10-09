---
aliases:
  - Course Home
  - Vault Home
tags:
  - course/dashboard
  - pyspark
  - azure-databricks
---

# PySpark on Azure Databricks Academy

> [!info] Purpose
> Author navigation dashboard. Status, schemas, and lesson design stay in
> the linked canonical files — not duplicated here.

## Navigate

| Note / file | Use it for |
|---|---|
| [[progress]] | Where the course stands today |
| [[decisions]] | Why the course is shaped this way |
| [COURSE_MODULES](../COURSE_MODULES.md) | Full roadmap, prerequisites, module status |
| [README](../README.md) | Learner-facing overview |
| [Dataset overview](../docs/data/dataset-overview.md) | Schemas, keys, paths, pipeline contracts |

## Current snapshot

See [[progress#At a glance]] for counts and [[progress#Current focus]] for the
active module.

## Course phases

Phases, module tables, and status live in [COURSE_MODULES](../COURSE_MODULES.md#phases).

## Teaching pipeline (Modules 05–09)

```mermaid
flowchart LR
    M5[Module 05<br/>Volume landing] --> M6[Module 06<br/>Curated Parquet]
    M6 --> M7[Module 07<br/>Managed Delta]
    M7 --> M8[Module 08<br/>KPI Delta]
    M8 --> M9[Module 09<br/>SQL synthesis]
```

Module 10 teaches Delta foundations on isolated lab objects — it does not
mutate the teaching tables above. Row counts, column contracts, and paths:
[dataset overview](../docs/data/dataset-overview.md).

## Authoring workflow

Slash commands and local checks: [AGENTS — Authoring workflows](../AGENTS.md#authoring-workflows).

## Quick links

- [Notebook authoring checklist](../docs/standards/notebook-authoring-checklist.md)
- [Notebook content standard](../docs/standards/notebook-content-standard.md)
- [Coding standards](../docs/standards/coding-standards.md)
- [Naming conventions](../docs/standards/naming-conventions.md)
- [Compute validation policy](../docs/standards/compute-validation-policy.md)
- [Permissions and governance](../docs/standards/permissions-and-governance.md)

## Scope

Batch data engineering only — see [AGENTS — Hard constraints](../AGENTS.md#hard-constraints)
and [[decisions#D-001 — Batch data engineering only|D-001]].

## Maintaining this vault

- Update [[progress]] after roadmap or module-completion changes.
- Add entries to [[decisions]] when an architectural or pedagogical choice is
  approved — not for routine module completion.
- Do not duplicate canonical files here.
