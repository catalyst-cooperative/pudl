# `pudl.extract.eia923`

Retrieves data from EIA Form 923 spreadsheets for analysis.

This module pulls data from archived copies of EIA's published Excel spreadsheets.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `raw_eia923__all_dfs = raw_df_factory(Extractor, name='eia923')`

## `Extractor`

Bases: `ExcelExtractor`

Extractor for EIA form 923.

### `BLACKLISTED_PAGES = ['plant_frame']`

### `get_dtypes(page, **partition)`

Returns dtypes for plant id columns and county FIPS column.

### `process_final_page(df, page)`

Removes reserved columns from the final dataframe.

### `process_raw(df, page, **partition)`

Prepare raw table for extraction.

Check extraction configuration is sensible, drop reserved columns, switch to standardized column names, and perform other broadly-applicable cleanup of data formats, types, and missingness.

### `process_renamed(df, page, **partition)`

Cleans up unnamed\_0 column in stocks page, drops invalid plan\_id\_eia rows.

## `extract_eia923(context, raw_eia923__all_dfs)`

Extract raw EIA-923 data from excel sheets into dataframes.
