Review an entire module folder for completeness and consistency.

Response format: @.cursor/rules/notebook-command-output.mdc

Reads:
- `docs/standards/notebook-authoring-checklist.md`
  - [[Module-review manifest]], [[Module-review bar]],
    [[Command target selection]], [[Module 11 scaffold exception]]
  - [[Conditional reads]], only those that apply to the target

Target: the module to review, resolved through [[Command target selection]].
If open files or recent context do not establish one unique match, ask once.

Guards: none after target resolution.

Steps:
1. Load the [[Module-review manifest]] and any applicable
   [[Conditional reads]].
2. Apply the [[Module-review bar]] to the module.

Verify: the reply is issues only, and every issue cites `[file]` or
`[file ~lines]`.

Boundaries:
- Automatic-write restrictions: `AGENTS.md`, [[Author-only writes]].
- This is an authoring-quality review in Cursor. Never edit files.
- Scope limits: [[Command boundaries]].

Next: runtime validation in Azure Databricks.
