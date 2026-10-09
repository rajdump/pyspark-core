Review the currently open (or specified) notebook for authoring-quality issues.

Response format: @.cursor/rules/notebook-command-output.mdc

Reads:
- `docs/standards/notebook-authoring-checklist.md`
  - [[Validation manifest]], including its Validation guards, and
    [[Command target selection]]
  - [[Full-lesson manifest]], [[Full-lesson bar]], [[Validation gate checks]]
  - [[Conditional reads]], only those that apply to the target
  - [[Module 11 scaffold exception]], only when the target is in Module 11
- `docs/standards/readme-authoring.md`
  - [[Notebook contracts]]
- `docs/standards/naming-conventions.md`
  - [[Notebook files]]

Target: the module and notebook, resolved through
[[Command target selection]]. If no full lesson exists, report: only scaffolds
→ `/write-lesson`; no planned files → `/new-lesson`.

Guards — stop before proceeding when:
- a Validation guards check in the [[Validation manifest]] fails → report
  which one

Steps:
1. Read the [[Validation manifest]], including the completed sibling selected
   by [[Full-lesson manifest]] item 7, then load any applicable
   [[Conditional reads]].
2. Resolve the target's filename and topic source through
   [[Command target selection]].
3. Review the notebook against the [[Full-lesson bar]], including its Voice
   consistency check, and the [[Validation gate checks]].

Verify: the reply is issues only, and every issue cites `[file]` or
`[file ~lines]`.

Boundaries:
- Automatic-write restrictions: `AGENTS.md`, [[Author-only writes]].
- This is a Cursor-side, read-only check. Never edit the notebook.
- Scope limits: [[Command boundaries]].

Next: the next planned notebook. After the final one passes, `/review-module`,
then runtime validation in Azure Databricks.
