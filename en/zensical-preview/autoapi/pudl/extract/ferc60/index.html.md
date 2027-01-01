# `pudl.extract.ferc60`

Extract FERC Form 60 data from DBF archives.

## `Ferc60DbfExtractor`

Bases: `FercDbfExtractor`

Extracts FERC Form 60 data from the legacy DBF archives.

### `DATABASE_NAME = 'ferc60_dbf.sqlite'`

### `DATASET = 'ferc60'`

### `aggregate_table_frames(table_name, dfs)`

Runs the deduplication on f60\_s0\_respondent\_id table.

Other tables are aggregated as usual, meaning that the partial frames are simply concatenated.

### `finalize_schema(meta)`

Add primary and foreign keys for respondent\_id.
