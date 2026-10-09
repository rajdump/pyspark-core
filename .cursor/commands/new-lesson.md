Scaffold a new learner-facing notebook for a specified target module.

Response format: @.cursor/rules/notebook-command-output.mdc

Reads:
- `docs/standards/notebook-authoring-checklist.md`
  - [[Scaffold manifest]], [[Command target selection]]
  - [[Scaffold bar]], including [[Readiness precondition]] and
    [[Scaffold contents]]
- `docs/standards/naming-conventions.md`
  - [[Notebook files]]

Target: the module to scaffold into, resolved through
[[Command target selection]]. If open files or recent conversation do not
establish one unique match, ask once.

Guards — stop before proceeding when:
- either [[Readiness precondition]] check fails → report and create no
  file, as that section prescribes
- a target-selection guard in [[Scaffold contents]] trips → stop without
  creating a file

Steps:
1. Select and name the notebook through [[Command target selection]] and
   [[Scaffold contents]] (`## Notebook NN — Title`, then [[Notebook
   files]]).
2. Apply the Filesystem cross-check in [[Scaffold contents]] — report
   mismatches, do not block on them.
3. Create the correctly named Databricks source `.py` file and populate a
   scaffold, including the Dataset setup and Module 5 setup or cleanup
   checks in [[Scaffold contents]] when applicable. Use `# TODO` or empty
   cells where code will go, and take facts only from the
   [[Scaffold manifest]] canonical sources.

Verify: the scaffold satisfies [[Scaffold contents]] and the [[Scaffold bar]].

Boundaries:
- Automatic-write restrictions: `AGENTS.md`, [[Author-only writes]].
- Scope limits: [[Command boundaries]].

Next: `/write-lesson`.
