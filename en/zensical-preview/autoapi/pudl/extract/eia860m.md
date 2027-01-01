# `pudl.extract.eia860m`

Retrieve data from EIA Form 860M spreadsheets for analysis.

This modules pulls data from EIA's published Excel spreadsheets.

This code is for use analyzing EIA Form 860M data. EIA 860M is only used in conjunction with EIA 860. This module both extracts EIA 860M and appends the extracted EIA 860M dataframes to the extracted EIA 860 dataframes. Example setup with pre-generated `eia860_raw_dfs` and datastore as `ds`:

eia860m\_raw\_dfs = pudl.extract.eia860m.Extractor(ds).extract( Eia860DataConfig.eia860m\_date) eia860\_raw\_dfs = pudl.extract.eia860m.append\_eia860m( eia860\_raw\_dfs=eia860\_raw\_dfs, eia860m\_raw\_dfs=eia860m\_raw\_dfs)

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `Extractor`

Bases: `ExcelExtractor`

Extractor for the excel dataset EIA860M.

### `process_raw(df, page, **partition)`

Adds source column and report\_year column if missing.

## `append_eia860m(eia860_raw_dfs, eia860m_raw_dfs)`

Append EIA 860M to EIA860 data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `eia860_raw_dfs` | `dict[str, DataFrame]` | EIA 860 raw tables. Result of [`pudl.extract.eia860.Extractor.extract`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/extract/extractor.html#pudl.extract.extractor.GenericExtractor.extract>) | *required* |
| `eia860m_raw_dfs` | `dict[str, DataFrame]` | EIA 860M raw tables. Result of [`Extractor.extract`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/extract/extractor.html#pudl.extract.extractor.GenericExtractor.extract>) | *required* |

Returns:

| Type | Description |
| --- | --- |
| `dict[str, DataFrame]` | Augmented version of eia860\_raw\_dfs. Each raw page stored in eia860m\_raw\_dfs appended to its eia860\_raw\_dfs counterpart. |

## `extract_eia860m(context, raw_eia860m__all_dfs)`

Extract raw EIA data from excel sheets into dataframes.

## `raw_eia860m__all_dfs(context)`

Extract raw EIA 860M data from excel sheets into dict of dataframes.
