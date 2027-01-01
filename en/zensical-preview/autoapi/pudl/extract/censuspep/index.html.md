# `pudl.extract.censuspep`

Retrieve data from Census PEP spreadsheets.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `raw_censuspep__all_dfs = raw_df_factory(Extractor, name='censuspep')`

## `Extractor`

Bases: `ExcelExtractor`

Extractor for the excel dataset Census PEP FIPS Codes.

### `get_dtypes(page, **partition)`

Returns nullable string dtypes for all columns.

FIPS codes often have leading zeros. This preserves them.

### `process_raw(df, page, **partition)`

Apply necessary pre-processing to the dataframe.

## `raw_censuspep__geocodes(raw_censuspep__all_dfs)`

Extract raw Census PEP FIPS codes data into dataframes.

Returns:

| Type | Description |
| --- | --- |
|  | An extracted Census PEP FIPS codes dataframe. |
