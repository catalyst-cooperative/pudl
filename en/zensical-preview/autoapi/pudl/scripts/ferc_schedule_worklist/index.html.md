# `pudl.scripts.ferc_schedule_worklist`

List the FERC schedules whose hand-written text needs review, or check the edits.

## `main(base, check, allow, diff)`

List the schedules whose title and description in schedule\_text.json need review.

A schedule is listed if it had no description, or if its page in the blank form, its raw tables, or the accounts it cites have changed. Leave the text of every other schedule alone. Run this after compile\_ferc\_accounts and compile\_ferc\_schedules.

When the edits are done, run it again with --check.
