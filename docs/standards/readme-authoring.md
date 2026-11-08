# Module README Authoring Standard

This file owns the headings of a module `README.md`. The README is the
learner page for that module. The notebooks are the lessons.

Direct readers: `AGENTS.md` and `.cursor/rules/course-authoring.mdc`.

## Facts

A name, path, or privilege in a README must come from `COURSE_MODULES.md`,
that module's `requirements/` folder when one exists,
`docs/data/dataset-overview.md`, or
`docs/standards/permissions-and-governance.md`. Do not invent one.

Do not put formulas, cell order, or row counts in a README. Formulas live
in the notebook that computes them. Grain and row counts live in
`docs/data/dataset-overview.md`.

## Required headings

Use `# Module N — Title` (the roadmap number, not zero-padded).

1. **Purpose** — two or three sentences on what this module is for.
2. **What you'll learn** — three to five outcomes for the whole module.
3. **Before you start** — the prior module, and the tables or files this
   module reads. Table names only.
4. **Notebooks** — the notebooks in run order. One line each: the filename
   and what it covers. Not a cell script.
5. **What you'll have at the end** — names of tables or files this module
   leaves behind. Omit the heading when the module writes nothing.
6. **Privileges** — only what this module's examples require. Follow
   [[Minimum-privilege documentation pattern]] in
   `docs/standards/permissions-and-governance.md`.

Do not copy **Production Relevance**, **Final-Project Contribution**, or
**Status** from `COURSE_MODULES.md`.

## Does not cover

- Roadmap sequence and module status — `COURSE_MODULES.md`.
- How a notebook is written — in chat, one step at a time, following
  `AGENTS.md` and `docs/standards/notebook-content-standard.md`.
- Schemas, paths, grain, and row counts — `docs/data/dataset-overview.md`.
