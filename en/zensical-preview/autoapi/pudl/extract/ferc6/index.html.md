# `pudl.extract.ferc6`

Extract FERC Form 6 data from DBF archives.

## `Ferc6DbfExtractor`

Bases: `FercDbfExtractor`

Extracts FERC Form 6 data from the legacy DBF archives.

### `DATABASE_NAME = 'ferc6_dbf.sqlite'`

### `DATASET = 'ferc6'`

### `aggregate_table_frames(table_name, dfs)`

Runs the deduplication on f6\_s0\_respondent\_id table.

Other tables are aggregated as usual, meaning that the partial frames are simply concatenated.

### `finalize_schema(meta)`

Add primary and foreign keys for respondent\_id.
