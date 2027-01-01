# `pudl.extract.nrelatb`

Routines used for extracting the raw NREL ATB data.

## `raw_nrelatb__all_dfs = raw_df_factory(Extractor, name='nrelatb')`

## `Extractor`

Bases: `GenericExtractor[GenericMetadata]`

Extractor for NREL ATB.

### `load_source(page, **partition)`

Fetch the electricity parquet file from the NREL ATB zip archive.

This is based on the csv extraction framework.

### `source_filename(page, **partition)`

Get the file name for the right page and part.

## `raw_nrelatb__data(raw_nrelatb__all_dfs)`

Extract raw NREL ATB data from annual parquet files to one dataframe.

Returns:

| Type | Description |
| --- | --- |
|  | An extracted NREL ATB dataframe. |
