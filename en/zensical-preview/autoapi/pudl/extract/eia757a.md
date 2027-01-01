# `pudl.extract.eia757a`

Extract EIA Form 757a data from CSVs.

## `raw_eia757a__all_dfs = raw_df_factory(Extractor, name='eia757a')`

## `Extractor`

Bases: `CsvExtractor`

Extractor for EIA form 757a.

### `get_page_cols(page, partition_selection)`

Get the columns for a particular page and partition key.

EIA 757A data has the same set of columns for all years, so regardless of the partition key provided we select the same columns here.

### `process_raw(df, page, **partition)`

Append report year and rename columns.

## `raw_eia757a__data(raw_eia757a__all_dfs)`

Extract raw EIA company data from CSV sheets into dataframes.

Returns:

| Type | Description |
| --- | --- |
|  | An extracted EIA 757a dataframe. |
