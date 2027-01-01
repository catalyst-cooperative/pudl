# `pudl.extract.rus7`

Extract USDA RUS Form 7 data from CSVs.

## `raw_rus7__all_dfs = raw_df_factory(Extractor, name='rus7')`

## `raw_rus7_assets = [raw_rus7_asset_factory(table_name=table_name) for table_name in ['statement_of_operations', 'balance_sheet', 'borrowers', 'employee_statistics', 'patronage_capital', 'meeting_and_board', 'long_term_debt', 'power_requirements', 'energy_efficiency', 'investments', 'external_financial_risk_ratio', 'loan_guarantees', 'transmission_and_distribution', 'service_interruptions', 'owed_by_customers', 'long_term_leases', 'loans', 'utility_plant_changes', 'energy_purchased', 'materials_and_supplies']]`

## `Extractor`

Bases: `CsvExtractor`

Extractor for USDA RUS Form 7.

### `READ_CSV_KWARGS = {'index_col': False}`

### `process_raw(df, page, **partition)`

Adds source column and report\_year column if missing.

### `source_filename(page, **partition)`

Get the file name for the right page and part.

## `raw_rus7_asset_factory(table_name)`

Create raw RUS Form 7 asset for a specific page.
