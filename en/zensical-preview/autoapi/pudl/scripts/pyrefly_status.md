# `pudl.scripts.pyrefly_status`

Report on the current status of pyrefly typing in the repo.

Meant for the weekly baseline-ratcheting workflow: pick the module or error kind with the biggest count, fix it, then shrink `.pyrefly-baseline.json`.

## `_COVERAGE_COLUMNS = ['typable', 'typed', 'any', 'untyped', 'coverage']`

## `_collect_coverage_report()`

Run `pyrefly coverage report` on `src/` and return its parsed JSON.

Restricted to `src/` since test modules aren't expected to be fully typed. The returned dict has `module_reports` (a list, one entry per module) and `summary` (aggregate counts and coverage across all of `src/`).

## `_collect_live_errors()`

Run pyrefly directly and return its full, per-occurrence error list.

## `_print_counts(errors, key, header, top)`

## `_print_coverage_table(report, sort_by, top)`

## `_relative_path(path)`

Display a coverage report path relative to the repo root when possible.

## `_run_pyrefly(args)`

Run a pyrefly subcommand and return its JSON stdout, parsed.

Raises `click.ClickException` if pyrefly can't be invoked or produces unparsable output.

## `coverage(sort_by, top)`

Summarize `pyrefly coverage report`'s per-module type coverage as a table.

Sorted by ascending coverage (worst first) by default, so the least-typed modules -- the best ratcheting targets -- show up at the top.

## `errors(by, top)`

Summarize remaining pyrefly type errors by module and/or error kind.

Runs pyrefly itself to get an exact, per-occurrence error count.

## `main()`

Report on the current status of pyrefly typing in the repo.

Meant for the weekly baseline-ratcheting workflow: pick the module or error kind with the biggest count, fix it, then shrink .pyrefly-baseline.json.
