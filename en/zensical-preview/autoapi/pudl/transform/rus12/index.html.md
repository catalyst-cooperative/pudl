# `pudl.transform.rus12`

Transform the RUS12 tables.

## `_CORE_RUS12_TABLES = [f'_{t}' for t in HARVESTED_CORE_TABLES_RUS12]`

## `finished_rus_assets = [rus.finished_rus_asset_factory(table_name=_core_table_name.removeprefix('_'), _core_table_name=_core_table_name, io_manager_key='parquet_io_manager') for _core_table_name in _CORE_RUS12_TABLES if _core_table_name not in ['_core_rus12__scd_borrowers']]`

## `logger = logging_helpers.get_logger(__name__)`

## `_core_rus12__monthly_demand_and_energy_at_delivery_points(raw_rus12__demand_and_energy_at_delivery_points)`

Transform the raw\_rus12\_\_demand\_and\_energy\_at\_delivery\_points table.

## `_core_rus12__monthly_demand_and_energy_at_power_sources(raw_rus12__demand_and_energy_at_power_sources)`

Transform the raw\_rus12\_\_demand\_and\_energy\_at\_power\_sources table.

## `_core_rus12__scd_borrowers(raw_rus12__borrowers)`

Transform the core\_rus12\_\_scd\_borrowers table.

## `_core_rus12__yearly_balance_sheet_assets(raw_rus12__balance_sheet)`

Transform the core\_rus12\_\_yearly\_balance\_sheet\_assets table.

## `_core_rus12__yearly_balance_sheet_liabilities(raw_rus12__balance_sheet)`

Transform the core\_rus12\_\_yearly\_balance\_sheet\_liabilities table.

## `_core_rus12__yearly_depreciation_changes(raw_rus12__depreciation)`

Transform the accumulated depreciation changes table.

## `_core_rus12__yearly_depreciation_misc(raw_rus12__depreciation)`

Transform the miscellaneous depreciation ending balance table.

## `_core_rus12__yearly_external_financial_risk_ratio(raw_rus12__external_financial_risk_ratio)`

Transform the raw\_rus12\_\_external\_financial\_risk\_ratio table.

## `_core_rus12__yearly_investments(raw_rus12__investments)`

Transform the investments table.

## `_core_rus12__yearly_lines_stations_labor_materials_cost(raw_rus12__lines_and_stations_labor_materials)`

Transform the raw\_rus12\_\_lines\_and\_stations\_labor\_materials table.

## `_core_rus12__yearly_loans(raw_rus12__loans, raw_rus12__loan_guarantees)`

Transform the raw\_rus12\_\_loans and raw\_rus12\_\_loan\_guarantees tables.

## `_core_rus12__yearly_long_term_debt(raw_rus12__long_term_debt)`

Transform the core\_rus12\_\_yearly\_long\_term\_debt table.

## `_core_rus12__yearly_meeting_and_board(raw_rus12__meeting_and_board)`

Transform the core\_rus12\_\_yearly\_meeting\_and\_board table.

## `_core_rus12__yearly_non_utility_plant_changes(raw_rus12__non_utility_plant)`

Transform the non-utility plant changes table.

## `_core_rus12__yearly_plant_costs(raw_rus12__combined_cycle_plant_costs, raw_rus12__hydro_plant_costs, raw_rus12__internal_combustion_plant_costs, raw_rus12__nuclear_plant_costs, raw_rus12__steam_plant_costs)`

Transform the plant cost tables.

This transform takes all of the plant production cost tables, processes them similarly and combines them into one plant cost table.

## `_core_rus12__yearly_plant_factors_and_maximum_demand(raw_rus12__plant_factors_and_maximum_demand)`

Transform the raw\_rus12\_\_plant\_factors\_and\_maximum\_demand table.

## `_core_rus12__yearly_plant_labor(raw_rus12__plant_labor)`

Transform the raw\_rus12\_\_plant\_labor table.

## `_core_rus12__yearly_plant_operations(raw_rus12__combined_cycle_plant_operations, raw_rus12__hydro_plant_operations, raw_rus12__internal_combustion_plant_operations, raw_rus12__nuclear_plant_operations, raw_rus12__steam_plant_operations)`

Transform the plant operations tables.

This transform takes all of the plant operations tables, processes them similarly and combines them into one plant table. Which is then split out into two tables: by borrower and by plant. The details of which record should end up in which output table are documented in these tables' resource metadata.

## `_core_rus12__yearly_renewable_plants(raw_rus12__renewable_plants)`

Transform the core\_rus12\_\_yearly\_renewable\_plants table.

## `_core_rus12__yearly_sources_and_distribution(raw_rus12__sources_and_distribution)`

Transform the raw\_rus12\_\_sources\_and\_distribution table.

This function process all columns from the Sources and Distribution table that are not plant type specific. The plant type specific columns are processed in core\_rus12\_\_yearly\_sources\_and\_distribution\_by\_plant\_type.

The multi\_index\_stack function intentionally drops a few columns that don't show up in other tables. This include:

- `total_energy_losses_pct` (calculable with other cols, dropped because pct value was an outlier column and not easily stacked with other columns).
- `total_plant_num` (calculable with the sources\_and\_distribution\_by\_plant\_type table).
- `total_capacity_kw` (calculable with the sources\_and\_distribution\_by\_plant\_type table).

This function keeps the `total_plant_cost` and `total_plant_mwh` columns even though they are also calculable with the other table, because they are components of other totals included in this table.

## `_core_rus12__yearly_sources_and_distribution_by_plant_type(raw_rus12__sources_and_distribution)`

Transform the raw\_rus12\_\_sources\_and\_distribution table.

This function pivots the cost, capacity, net-energy, and plant num data by plant type from the Sources and Distribution table. The rest of the table contents are in core\_rus12\_\_yearly\_sources\_and\_distribution.

## `_core_rus12__yearly_statement_of_operations(raw_rus12__statement_of_operations)`

Transform the raw\_rus12\_\_statement\_of\_operations table.

This function drops a number of columns that contain per\_kwh values that are entirely NA through all years. It then reshapes the table by stacking expense types by the name of the total column for which they are calculation components.

## `_core_rus12__yearly_utility_plant_changes(raw_rus12__utility_plant_changes)`

Transform the utility plant changes table.

## `core_rus12__entity_borrowers(context, **clean_dfs)`

Harvesting IDs & consistent static attributes for RUS12 entity.

## `drop_bad_ownership_plant(df)`

Drop 1 plant record with unexpected ownership label and duplicate data.

There is a Wisdom steam plant record that is labeled to be both fully owned by borrower and partly owned for one year. Which is an unexpected combo based on the `_OR_PowerSupply Plant File Documentation.rst` documentation file in the rus12 archive. Luckily this plant has exactly the same records as the other Wisdom steam plant that year with more expected ownership labels.

So we check if the two plant records for that year have the same data, then drop the one badly labeled ownership record.

## `fix_string_unit_id_rus(df)`

Fix unit\_id\_rus's bad string IDs.

There are two instances of unit\_id\_rus's that have string values in them. Based on pre-cleaned data, we were able to clearly identify that we can use just the numeric values in these bad strings. This enables us to have an integer type for this unit\_id\_rus column.
