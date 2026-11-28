# Naming Conventions

This file is the canonical owner of folder, file, identifier, and Unity
Catalog object naming rules for this repository.

Direct readers: `.cursor/rules/course-authoring.mdc`,
`.cursor/rules/learner-notebooks.mdc`, and
`docs/standards/coding-standards.md`.

## Module folders

Learner modules live under `modules/`.

Format: `NN-descriptive-kebab-name` — zero-padded two-digit number, hyphen,
lowercase kebab-case (no spaces).

```
modules/
├── 01-databricks-and-spark-foundations/
├── 02-dataframe-fundamentals/
└── …
```

- Zero-pad to two digits (`01`, not `1`) so folders sort correctly.
- Use short, stable names; do not put commas or special punctuation in
  folder names.
- Product words in prose (PySpark, SQL, Delta Lake, Unity Catalog) stay
  Title Case in docs; folder names stay lowercase kebab-case.

## Notebook files

Format: `NN-descriptive-kebab-name.py` — numbered per module, lowercase
kebab-case (no spaces).

```
modules/01-databricks-and-spark-foundations/
├── README.md
├── 01-apache-spark-architecture.py
├── 02-databricks-workspace-and-notebook.py
└── 03-your-first-dataframe.py
```

- The **file name** is the Databricks notebook title students see in the
  workspace sidebar.
- The **first markdown heading inside the notebook** may stay a readable
  human title (spaces and Title Case), for example
  `# 01 - Apache Spark Architecture`. Do not force kebab-case into that
  heading.
- Always identify a notebook by **both** its module folder and its file
  name in prose and references — never "Notebook 02" alone.
  Example: "`01-apache-spark-architecture.py` in
  `modules/01-databricks-and-spark-foundations`".

## Internal documentation files

Files under `docs/standards/` and `docs/data/` use kebab-case, lowercase,
`.md`: e.g. `coding-standards.md`, `dataset-overview.md`.

## Cursor configuration files

- Rule files: `.cursor/rules/<scope>.mdc`, lowercase kebab-case
  (`learner-notebooks.mdc`, `course-authoring.mdc`).

## Python identifiers

Standard PEP 8 conventions: `snake_case` for modules, functions, and
variables; `PascalCase` for classes; `UPPER_SNAKE_CASE` for constants. Full
non-naming coding rules live in `docs/standards/coding-standards.md`. This
file remains the sole owner of identifier naming.

## Unity Catalog objects

For objects not defined by the course, prefer clear, environment-aware names
that distinguish learning or development objects from production objects.
Do not embed personal identifiers.

The rideshare course's fixed catalog, schema, table, and volume names are
defined in `docs/data/dataset-overview.md`. Learner notebooks must use those
names rather than inventing alternatives. Azure storage accounts,
containers, and storage credentials vary per learner;
`01-unity-catalog-volumes-and-data-landing.py` in
`modules/05-reading-writing-schemas` owns those inputs, not this naming
standard.

## Does not cover

- Code style, security, or committed-value rules — see
  `docs/standards/coding-standards.md`.
- The rideshare dataset's fixed object names and paths — see
  `docs/data/dataset-overview.md`.
- What goes inside `.cursor/rules/` — those rules route to `AGENTS.md`
  and the standards named above.
