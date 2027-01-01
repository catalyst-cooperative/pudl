# `pudl.metadata.resource_helpers`

Functions for resource metadata.

These live in pudl.metadata and not in pudl.metadata.resources because we have machinery that iterates over the contents of pudl.metadata.resources and needs each module there to actually store resource metadata.

## `HARVESTED_CORE_TABLES_RUS12 = ['core_rus12__yearly_meeting_and_board', 'core_rus12__yearly_balance_sheet_assets', 'core_rus12__yearly_balance_sheet_liabilities', 'core_rus12__yearly_long_term_debt', 'core_rus12__yearly_renewable_plants', 'core_rus12__yearly_lines_stations_labor_materials_cost', 'core_rus12__yearly_sources_and_distribution_by_plant_type', 'core_rus12__yearly_sources_and_distribution', 'core_rus12__yearly_loans', 'core_rus12__yearly_plant_labor', 'core_rus12__yearly_statement_of_operations', 'core_rus12__yearly_plant_costs', 'core_rus12__yearly_plant_operations_by_borrower', 'core_rus12__yearly_plant_operations_by_plant', 'core_rus12__yearly_investments', 'core_rus12__yearly_external_financial_risk_ratio', 'core_rus12__monthly_demand_and_energy_at_delivery_points', 'core_rus12__monthly_demand_and_energy_at_power_sources', 'core_rus12__yearly_plant_factors_and_maximum_demand', 'core_rus12__yearly_non_utility_plant_changes', 'core_rus12__yearly_utility_plant_changes', 'core_rus12__yearly_depreciation_changes', 'core_rus12__yearly_depreciation_misc']`

## `HARVESTED_CORE_TABLES_RUS7 = ['core_rus7__yearly_meeting_and_board', 'core_rus7__yearly_balance_sheet_assets', 'core_rus7__yearly_balance_sheet_liabilities', 'core_rus7__yearly_employee_statistics', 'core_rus7__yearly_energy_efficiency', 'core_rus7__yearly_power_requirements_electric_customers', 'core_rus7__yearly_power_requirements_electric_sales', 'core_rus7__yearly_power_requirements', 'core_rus7__yearly_investments', 'core_rus7__yearly_long_term_leases', 'core_rus7__yearly_patronage_capital', 'core_rus7__yearly_statement_of_operations', 'core_rus7__yearly_loans', 'core_rus7__yearly_external_financial_risk_ratio', 'core_rus7__yearly_long_term_debt', 'core_rus7__yearly_energy_purchased', 'core_rus7__yearly_materials_and_supplies', 'core_rus7__yearly_owed_by_customers', 'core_rus7__yearly_customer_energy_efficiency_and_conservation_loans', 'core_rus7__yearly_service_interruptions', 'core_rus7__yearly_distribution_services', 'core_rus7__yearly_transmission_and_distribution_mileage', 'core_rus7__yearly_utility_plant_changes']`

## `HARVESTING_DETAIL_TEXT_EIA = 'EIA reports many attributes in many different tables across\nEIA-860 and EIA-923. In order to compile tidy, well-normalized database tables, PUDL\ncollects all instances of these values and and chooses a canonical value. By default,\nPUDL chooses the most consistently reported value of a given attribute as long as it\nis at least 70% of the given instances reported. If an attribute was reported\ninconsistently across the original EIA tables, then it will show up as a\nnull value. See [Entity\nResolution](https://docs.catalyst.coop/pudl/en/latest/methodology/entity_resolution.html)\nfor a conceptual overview of\nthis process.'`

## ``HARVESTING_DETAIL_TEXT_RUS = 'RUS reports many attributes in many different tables\nacross throughout RUS-7 and RUS-12. In order to compile tidy, well-normalized database\ntables, PUDL collects all instances of these values and and chooses a canonical value.\nBy default, PUDL chooses the most consistently reported value of a given attribute as\nlong as it is at least 70% of the given instances reported. For the `borrower_name_rus`\nPUDL chooses the most consistently reported value regardless of if it meets this 70%\nthreshold so that all borrowers will have a name. We chose this because most name\nchanges were insignificant (eg. "and" changed to "&" or "coop" changed to "cooperative").\nAll tables downstream of this one inherit the canonical values established\nhere.'``

## ``HARVESTING_FORENSIC_DETAIL_TEXT = 'This is a forensic table containing the input values used to\nchoose canonical values during entity resolution. It is not a cleaned up table - it\nis meant for forensic purposes only. If you have a question about why a value is\nreported in an `scd`, `entity` or `out` table, you can find out all of the inputs\nthat were used as ingredients to find the canonical value. You can filter by the\ncolumn_name and the entity id to find all of the possible input values.'``

## `canonical_harvested_details(entities, is_static)`

Generate additional details text for one of the eight core harvested tables.

We have one core harvested table for each combination of (plants, utilities, boilers, generators) X (static cols, annual cols):

- `core_eia__entity_{plants|utilities|boilers|generators}` - static cols
- `core_eia860__scd_{plants|utilities|boilers|generators}` - annual cols

This text helps users cross reference where the canonical values for each type of entity come from, and why they may differ from a value they find in a raw source.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `entities` | `str` | string containing the plural of an entity type; e.g., "plants" | *required* |
| `is_static` | `bool` | True if the table this text is destined for contains the static cols for the entity, False otherwise. Static cols are stored in tables with a name like "core\_eia\_\_entity\_X", and annual cols are stored in tables with a name like "core\_eia860\_\_scd\_X". | *required* |

## `core_to_out_harvested_resources(core_table_names, core_table_metadata, out_cols_to_add)`

Make out tables from core resource metadata when extra columns are standard.

## `inherits_harvested_values_details(entities)`

Generate additional details text for a table which inherits harvested values from one of the eight core harvested tables.

A table inherits harvested values from one of the eight core harvested tables if it is downstream of one or more tables `core_eia__entity_{plants|utilities|boilers|generators}` or `core_eia860__scd_{plants|utilities|boilers|generators}` and includes one or more columns from the static or annual column lists in [`pudl.metadata.resources.ENTITIES`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/resources/index.html#pudl.metadata.resources.ENTITIES>).

We have chosen to only add this warning to tables that inherit 3 or more columns from harvested tables.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `entities` | `str` | a prose string listing which harvested entities contributed columns to this table; e.g., "generators and plants" for a table with `core_eia860__scd_generators` and `core_eia860__scd_plants` upstream. | *required* |

## `merge_descriptions(left, right)`

Merge two description dictionaries.
