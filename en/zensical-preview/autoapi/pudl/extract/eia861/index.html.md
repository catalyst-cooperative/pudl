# `pudl.extract.eia861`

Retrieve data from EIA Form 861 spreadsheets for analysis.

This modules pulls data from EIA's published Excel spreadsheets.

This code is for use analyzing EIA Form 861 data.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `raw_eia861__all_dfs = raw_df_factory(Extractor, name='eia861')`

## `Extractor`

Bases: `ExcelExtractor`

Extractor for the excel dataset EIA861.

### `get_dtypes(page, **partition)`

Returns dtypes for plant id columns.

### `process_raw(df, page, **partition)`

Rename columns with location.

### `process_renamed(df, page, **partition)`

Adds report\_year column if missing.

## `extract_eia861(context, raw_eia861__all_dfs)`

Extract raw EIA-861 data from Excel sheets into dataframes.
