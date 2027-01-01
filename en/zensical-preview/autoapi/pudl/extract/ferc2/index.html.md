# `pudl.extract.ferc2`

Extract FERC Form 2 data from SQLite DBs derived from original DBF files.

The Form No. 2 is a compilation of financial and operational information from major interstate natural gas pipelines subject to the jurisdiction of the FERC. The form contains data for a calendar year. Among other things, the form contains a Comparative Balance Sheet, Statement of Income, Statement of Retained Earnings, Statement of Cash Flows, and Notes to Financial Statements.

Major is defined as having combined gas transported or stored for a fee that exceeds 50 million dekatherms.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `Ferc2DbfExtractor`

Bases: `FercDbfExtractor`

Wrapper for running the foxpro to sqlite conversion of FERC1 dataset.

### `DATABASE_NAME = 'ferc2_dbf.sqlite'`

### `DATASET = 'ferc2'`

### `aggregate_table_frames(table_name, dfs)`

Runs the deduplication on f2\_s0\_respondent\_id table.

Other tables are aggregated as usual, meaning that the partial frames are simply concatenated.

### `finalize_schema(meta)`

Add primary and foreign keys for respondent\_id.

### `is_valid_partition(fl)`

Drops partition with non-empty `part` fields.
