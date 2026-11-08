# AGENTS.md

A batch-only PySpark data engineering course on Azure Databricks, organized
into numbered module folders (`NN - Descriptive Title`). Authored locally in
Cursor, pushed to GitHub, then pulled into an Azure Databricks Git folder to
run.

## Hard constraints

- Learner notebooks are Databricks source `.py` files whose first line is
  `# Databricks notebook source`. Never `.ipynb`.
- Batch data engineering only. Never add Structured Streaming queries,
  streaming tables, or ML content. Auto Loader is allowed only in
  Module 15, as batch incremental file ingestion.
- Never execute Spark, Delta, or Unity Catalog locally. All runtime behavior
  is validated in Azure Databricks.
- Never invent a table name, column, path, grant, or row count. Take it from
  a [[#Read for facts]] source, or ask the author.
- Examples use the rideshare dataset only: the tables, columns, and files in
  `docs/data/dataset-overview.md`. Hand-built DataFrames use those same
  columns (`trip_id`, zones, fares). Never introduce another domain such as
  orders, employees, or sales.
- Teach only what the current and earlier modules cover. Do not teach a topic
  that `COURSE_MODULES.md` places in a later module unless the author asks.
  One pointer that it comes later is enough.
- Check API behavior against Databricks or Apache Spark docs for the runtime
  in the root `README.md` (Databricks Runtime 17.3 LTS, Spark 4.0). Course
  facts still come from the sources below.
- Never claim a notebook ran or write its outputs from memory. The author
  runs it in Azure Databricks and supplies the results.

## Author-only writes

Do not perform these unless the author explicitly asks:

- Changing module status in `COURSE_MODULES.md`, including as a side effect
  of lesson work.
- Creating a learner notebook when that module is not `Started` in
  `COURSE_MODULES.md`.

## Read for facts

Each kind of fact has one owner. When two files disagree, the owner wins.

- Status, and which module teaches a topic: `COURSE_MODULES.md`
- Schemas, paths, grain, and row counts: `docs/data/dataset-overview.md`
- Formulas and lesson logic: the notebook that computes them
- An approved mapping, when one exists: that module's `requirements/`
- A module README is a learner page. It is not a fact source.

Where to look:

1. `COURSE_MODULES.md` — roadmap and module status
2. `NN - Descriptive Title/*.py` — the notebooks are the lessons
3. `NN - Descriptive Title/README.md` — purpose, what you'll learn, before
   you start, notebooks, what you'll have at the end, and privileges
4. `NN - Descriptive Title/requirements/` — approved BRDs and mappings, when
   present
5. `docs/data/dataset-overview.md` — dataset schemas, join keys, paths, and
   pipeline contracts
6. `docs/standards/` — authoring policy and pedagogy. For a notebook, read
   `docs/standards/notebook-content-standard.md` and
   `docs/standards/coding-standards.md`.
7. `to_dos/` and dated root notes — context only

Outside that chain, the root `README.md` owns the learner overview and the
technical baseline (runtime, Spark and Python versions, governance,
languages).

## Authoring workflow

Write each notebook directly in its module folder, one step at a time in
chat. Follow the hard constraints and
`docs/standards/notebook-content-standard.md`. Do not generate a whole lesson
from a README spec.

Load a standard when the work needs it. Never assume a standard or a
`.cursor/rules/*.mdc` rule is already in context.

## Local checks

```bash
uv sync
uv run ruff check .
uv run mypy .
```

Both report expected pre-existing findings in learner notebooks:
Databricks-injected `spark`, `dbutils`, and `display` read as undefined,
`# MAGIC` prose exceeds the line length, and per-cell imports trip
import-position rules. Never "fix" those, and never add a `SparkSession` to a
learner notebook. Act only on findings in lines you added. `pytest` is
configured but no `tests/` directory exists.
