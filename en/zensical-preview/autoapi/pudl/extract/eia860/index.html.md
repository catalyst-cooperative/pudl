# `pudl.extract.eia860`

Retrieve data from EIA Form 860 spreadsheets for analysis.

This modules pulls data from EIA's published Excel spreadsheets.

This code is for use analyzing EIA Form 860 data.

## `RAW_EIA860_TABLE_NAMES = {'raw_eia860__boiler_cooling', 'raw_eia860__boiler_generator_assn', 'raw_eia860__boiler_info', 'raw_eia860__boiler_mercury', 'raw_eia860__boiler_nox', 'raw_eia860__boiler_particulate', 'raw_eia860__boiler_so2', 'raw_eia860__boiler_stack_flue', 'raw_eia860__cooling_equipment', 'raw_eia860__emission_control_strategies', 'raw_eia860__emissions_control_equipment', 'raw_eia860__fgd_equipment', 'raw_eia860__fgp_equipment', 'raw_eia860__generator', 'raw_eia860__generator_existing', 'raw_eia860__generator_proposed', 'raw_eia860__generator_retired', 'raw_eia860__generator_energy_storage_existing', 'raw_eia860__generator_energy_storage_proposed', 'raw_eia860__generator_energy_storage_retired', 'raw_eia860__generator_solar_existing', 'raw_eia860__generator_solar_retired', 'raw_eia860__generator_wind_existing', 'raw_eia860__generator_wind_retired', 'raw_eia860__multifuel_existing', 'raw_eia860__multifuel_proposed', 'raw_eia860__multifuel_retired', 'raw_eia860__ownership', 'raw_eia860__plant', 'raw_eia860__stack_flue_equipment', 'raw_eia860__utility'}`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `raw_eia860__all_dfs = raw_df_factory(Extractor, name='eia860')`

## `Extractor`

Bases: `ExcelExtractor`

Extractor for the excel dataset EIA860.

### `get_dtypes(page, **partition)`

Returns dtypes for plant id columns.

### `process_raw(df, page, **partition)`

Apply necessary pre-processing to the dataframe.

- Rename columns based on our compiled spreadsheet metadata
- Add report\_year if it is missing
- Add a flag indicating if record came from EIA 860, or EIA 860M
- Fix any generator\_id values with leading zeroes.

## `extract_eia860(context, raw_eia860__all_dfs, raw_eia860m__all_dfs)`

Extract raw EIA data from excel sheets into dataframes.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `context` |  | dagster keyword that provides access to resources and config. | *required* |

Returns:

| Type | Description |
| --- | --- |
|  | A tuple of extracted EIA dataframes. |
