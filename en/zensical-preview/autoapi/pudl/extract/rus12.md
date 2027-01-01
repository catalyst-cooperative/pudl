# `pudl.extract.rus12`

Extract USDA RUS Form 12 data from CSVs.

## `raw_rus12__all_dfs = raw_df_factory(Extractor, name='rus12')`

## `raw_rus12_assets = [raw_rus12_asset_factory(table_name=table_name) for table_name in ['statement_of_operations', 'balance_sheet', 'sources_and_distribution', 'renewable_plants', 'plant_labor', 'plant_factors_and_maximum_demand', 'loans', 'long_term_debt', 'meeting_and_board', 'lines_and_stations_labor_materials', 'borrowers', 'steam_plant_operations', 'steam_plant_costs', 'hydro_plant_operations', 'hydro_plant_costs', 'combined_cycle_plant_operations', 'combined_cycle_plant_costs', 'internal_combustion_plant_operations', 'internal_combustion_plant_costs', 'nuclear_plant_operations', 'nuclear_plant_costs', 'demand_and_energy_at_delivery_points', 'demand_and_energy_at_power_sources', 'investments', 'loan_guarantees', 'non_utility_plant', 'external_financial_risk_ratio', 'utility_plant_changes', 'depreciation']]`

## `Extractor`

Bases: `CsvExtractor`

Extractor for USDA RUS Form 12.

### `READ_CSV_KWARGS = {'index_col': False}`

### `load_source(page, **partition)`

Produce the dataframe object for the given partition.

In this instance we need to specify both year and geography to get the right zipfile. In 2010 there is a zipfile at the federal and state level, but for now we only want to use the federal-level data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `page` | `str` | pudl name for the dataset contents, eg "boiler\_generator\_assn" or "data" | *required* |
| `partition` | `PartitionSelection` | partition to load. Examples: `{'year': 2009}` `{'year_month': '2020-08'}` | `{}` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | pd.DataFrame instance containing CSV data |

### `process_raw(df, page, **partition)`

Adds source column and report\_year column if missing.

### `source_filename(page, **partition)`

Get the file name for the right page and part.

## `raw_rus12_asset_factory(table_name)`

Create raw RUS 12 asset for a specific page.
