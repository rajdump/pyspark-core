# Module 4 — Transformations, Actions, and Lazy Evaluation

## Purpose

Understand Spark's lazy execution model on chains you already write.
DataFrames build logical plans that run only when an action is called, and
the optimizer can rewrite that plan. Some transformations shuffle data
between worker nodes, and others do not.

## What you'll learn

- Distinguish transformations from actions
- Explain lazy evaluation and inspect plans with `.explain()`
- Differentiate narrow from wide transformations and identify `Exchange`
- Read how an action starts a job, how a shuffle splits stages, and how
  tasks process partitions
- Practice common DataFrame actions and keep Driver-returning results small

## Before you start

Finish Module 3 — Data Cleaning, NULL Semantics, and Type Handling. This
module does not read a table or file. The rows are built in the notebooks.

## Notebooks

1. `01 - Transformations vs Actions.py` — transformations build a plan; actions run it
2. `02 - Lazy Evaluation and the Query Plan.py` — lazy evaluation and `.explain()`
3. `03 - Narrow and Wide Transformations — Shuffle.py` — narrow vs wide, and `Exchange`
4. `04 - Jobs, Stages, and Tasks.py` — jobs, stages, and tasks
5. `05 - Common DataFrame Actions.py` — common actions, and keeping Driver results small

## Privileges

- Unity Catalog: none — hand-built DataFrames only
- Workspace: **`CAN ATTACH TO`** (or **`CAN RESTART`**) on the compute used here
