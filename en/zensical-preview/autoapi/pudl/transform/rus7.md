# `pudl.transform.rus7`

Transform the RUS7 tables.

## `_CORE_RUS7_TABLES = [f'_{t}' for t in HARVESTED_CORE_TABLES_RUS7]`

## `finished_rus_assets = [rus.finished_rus_asset_factory(table_name=_core_table_name.removeprefix('_'), _core_table_name=_core_table_name, io_manager_key='parquet_io_manager') for _core_table_name in _CORE_RUS7_TABLES]`

## `logger = logging_helpers.get_logger(__name__)`

## `_core_rus7__consumer_debt(raw_rus7__owed_by_customers)`

Transform the owed by consumer table.

This transform splits the owed\_by\_consumers table into one table describing general consumer debts and one table describing the status of energy efficiency and conservation loan program debts.

## `_core_rus7__power_requirements(raw_rus7__power_requirements)`

Early transform an internal power\_requirements table.

This main input gets used serval times in several downstream `core_rus7__yearly_power_requirements*` assets. The raw asset needs some cleaning and dropping of duplicate records so we do it once.

## `_core_rus7__scd_borrowers(raw_rus7__borrowers)`

Transform the borrowers table.

## `_core_rus7__transmission_and_distribution(raw_rus7__transmission_and_distribution)`

Transform the transmission\_and\_distribution table.

## `_core_rus7__yearly_balance_sheet_assets(raw_rus7__balance_sheet)`

Transform the balance sheet assets table.

## `_core_rus7__yearly_balance_sheet_liabilities(raw_rus7__balance_sheet)`

Transform the balance sheet liabilities table.

## `_core_rus7__yearly_employee_statistics(raw_rus7__employee_statistics)`

Transform the employee statistics table.

## `_core_rus7__yearly_energy_efficiency(raw_rus7__energy_efficiency)`

Transform the energy efficiency table.

## `_core_rus7__yearly_energy_purchased(raw_rus7__energy_purchased)`

Transform the raw\_rus7\_\_energy\_purchased table.

## `_core_rus7__yearly_external_financial_risk_ratio(raw_rus7__external_financial_risk_ratio)`

Transform the raw\_rus7\_\_external\_financial\_risk\_ratio table.

## `_core_rus7__yearly_investments(raw_rus7__investments)`

Transform the investments table.

## `_core_rus7__yearly_loans(raw_rus7__loan_guarantees, raw_rus7__loans)`

Transform the raw\_rus7\_\_loans and raw\_rus7\_\_loan\_guarantees tables.

## `_core_rus7__yearly_long_term_debt(raw_rus7__long_term_debt)`

Transform the core\_rus7\_\_yearly\_investments table.

## `_core_rus7__yearly_long_term_leases(raw_rus7__long_term_leases)`

Transform the long term leases table.

## `_core_rus7__yearly_materials_and_supplies(raw_rus7__materials_and_supplies)`

Transform the materials and supplies table.

## `_core_rus7__yearly_meeting_and_board(raw_rus7__meeting_and_board)`

Transform the meeting and board (aka governance) table.

## `_core_rus7__yearly_patronage_capital(raw_rus7__patronage_capital)`

Transform the patronage capital table.

## `_core_rus7__yearly_power_requirements(_core_rus7__power_requirements)`

Transform the power requirements table.

The resulting table is a portion of the power\_requirements tables, which pertains to the revenue from several portions of the borrower's business as well as several types of electricity generated, purchased or used.

## `_core_rus7__yearly_power_requirements_electric_customers(_core_rus7__power_requirements)`

Transform the power requirements of electric customers table.

The resulting table is a portion of the power\_requirements tables, which pertains to the number of customers in different customer classes.

## `_core_rus7__yearly_power_requirements_electric_sales(_core_rus7__power_requirements)`

Transform the power requirements of electric sales table.

The resulting table is a portion of the power\_requirements tables, which pertains to the sales and revenue of electricity.

## `_core_rus7__yearly_service_interruptions(raw_rus7__service_interruptions)`

Transform the service\_interruptions table.

## `_core_rus7__yearly_statement_of_operations(raw_rus7__statement_of_operations)`

Transform the statement of operations table.

## `_core_rus7__yearly_utility_plant_changes(raw_rus7__utility_plant_changes)`

Transform the utility plant changes table.

## `core_rus7__entity_borrowers(context, **clean_dfs)`

Harvesting IDs & consistent static attributes for RUS7 entity.
