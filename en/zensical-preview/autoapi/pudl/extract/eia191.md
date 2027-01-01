# `pudl.extract.eia191`

Extract EIA Form 191 data from CSVs.

## `raw_eia191__all_dfs = raw_df_factory(Extractor, name='eia191')`

## `Extractor`

Bases: `CsvExtractor`

Extractor for EIA form 191.

### `get_page_cols(page, partition_selection)`

Get the columns for a particular page and partition key.

EIA 191 data has the same set of columns for all years, so regardless of the partition key provided we select the same columns here.

### `process_raw(df, page, **partition)`

Rename columns using `any_year` partition.

### `source_filename(page, **partition)`

Override filename selection.

Since archive version 33.0.0, EIA-191 archives include both annual and monthly files for some years. All files specify whether they are annual or monthly. PUDL processes only monthly EIA-191 data.

## `raw_eia191__data(raw_eia191__all_dfs)`

Extract raw EIA company data from CSV sheets into dataframes.

Returns:

| Type | Description |
| --- | --- |
|  | An extracted EIA 191 dataframe. |
