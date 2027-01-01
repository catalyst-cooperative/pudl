# `pudl.scripts.dghome`

Manage UUID-named directories in a Dagster storage directory.

This CLI helps manage the Dagster storage directory to reclaim disk space by listing and removing run artifacts (represented as UUID-named directories) based on modification date.

Examples:

List all UUID-named directories: dghome ls

List directories modified on or before 2026-01-15: dghome ls 2026-01-15

List directories modified 10 days or more ago: dghome ls 10d

Remove directories modified 1 month or more ago: dghome rm 1m

## `UUID_PATTERN = re.compile('^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')`

## `_DATE_FORMATS_EPILOG = "\nAccepts any absolute time string that dateutil can handle, plus relative time strings like '<N>d/w/m' (for days/weeks/months)."`

## `_collect(cutoff_ts)`

Return UUID dirs from $DAGSTER\_HOME/storage, filtered to mtime \<= cutoff\_ts.

Raises click.ClickException if DAGSTER\_HOME is unset or the storage dir is missing. Results are sorted by modification time (oldest first).

## `_human_readable(kb)`

Format a kilobyte count as a human-readable string (e.g. 1.2M, 3.4G).

## `_parse_date(date_str, now=None)`

Parse a cutoff datetime from one of several formats.

Accepts any absolute time string that dateutil can handle, plus relative time strings like `<N>d/w/m` (for days/weeks/months).

## `_row_color(size_kb)`

Get the right color of output for the filesize.

\< 100 MB: green \< 1 GB: yellow \< 5 GB: orange else: red

## `dghome()`

Manage UUID-named directories in Dagster storage.

## `ls(date)`

List UUID directories, optionally filtered by modification date.

Without DATE, lists all directories. With DATE, lists only those last modified on or before DATE.

## `main()`

Entry point for the dghome CLI.

## `rm(date)`

Remove UUID directories last modified on or before DATE.

Without DATE, reports what would be removed but does nothing.

Confirms before deletion.
