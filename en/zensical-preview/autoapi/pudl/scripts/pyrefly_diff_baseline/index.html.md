# `pudl.scripts.pyrefly_diff_baseline`

Diff the pyrefly baseline against a git ref by content, not by raw JSON text.

## `_load_baseline_entries(ref, baseline_path)`

Load baseline error entries from a git ref, or the working tree if `ref` is None.

## `main(ref, baseline_path)`

Diff a pyrefly baseline against a git ref by (file, code, description).

Run this after `pixi run pyrefly-prune-baseline` and `pixi run pyrefly-update-baseline` to sanity-check the regenerated baseline before committing it: the "fixed" list should match what you intentionally fixed, and the "newly baselined" list should only contain pre-existing issues you're deliberately deferring -- not something your own change introduced.

A pyrefly version bump can also surface "newly baselined" entries that are purely description-text reformatting of an existing error rather than a real new one; check the file and error code before assuming it's a regression.
