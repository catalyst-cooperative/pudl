# `pudl.transform.nrelatb`

Transform NREL ATB data into well normalized, cleaned tables.

## `IDX_ALL = ['report_year', 'model_case_nrelatb', 'model_tax_credit_case_nrelatb', 'projection_year', 'cost_recovery_period_years', 'scenario_atb', 'technology_description', 'technology_description_detail_1', 'technology_description_detail_2', 'core_metric_parameter']`

Expected primary key columns for the raw nrelatb data.

The normalized core tables we are trying to build will have primary keys which

are a subset of these columns.

## `logger = logging_helpers.get_logger(__name__)`

## `Normalizer`

Bases: `BaseModel`

Class that defines how to normalize all of the NREL tables that get the [`transform_normalize`](<#pudl.transform.nrelatb.transform_normalize>) treatment.

There are several columns in the raw ATB data that are not a part of the primary keys for the tables that get the [`transform_unstack`](<#pudl.transform.nrelatb.transform_unstack>) treatment. This class helps us build these smaller tables which have a smaller subset of primary key columns.

### `technology_status = TableNormalizer(idx=['report_year', 'technology_description', 'technology_description_detail_1', 'technology_description_detail_2'], columns=['is_technology_mature', 'is_default'])`

### `units = TableNormalizer(idx=['core_metric_parameter'], columns=['units'])`

## `TableNormalizer`

Bases: `BaseModel`

Info needed to convert a selection of the raw NREL table into a normalized table.

### `columns`

Columns reported in raw NREL table that are unique to the [`idx`](<#pudl.transform.nrelatb.TableNormalizer.idx>).

### `idx`

Primary key columns of normalized subset table.

## `TableUnstacker`

Bases: `BaseModel`

Info needed to unstack a portion of the NREL ATB table.

This class defines a portion of the raw ATB table to get the [`transform_unstack`](<#pudl.transform.nrelatb.transform_unstack>) treatment. The set of tables which get this treatment are defined in [`Unstacker`](<#pudl.transform.nrelatb.Unstacker>).

### `core_metric_parameters`

Values from the `core_metric_parameter` column to be included in this unstack.

### `idx`

### `idx_unstacked`

Primary key columns after the table is unstacked.

All of the columns in [`idx`](<#pudl.transform.nrelatb.TableUnstacker.idx>) except core\_metric\_parameter.

### `idx_are_same_or_subset_of_idx_all(idx)`

Are the [`idx`](<#pudl.transform.nrelatb.TableUnstacker.idx>) columns either the same as or a subset of [`IDX_ALL`](<#pudl.transform.nrelatb.IDX_ALL>)?

## `Unstacker`

Bases: `BaseModel`

Class that defines how to unstack the raw ATB table into all of the tidy core tables.

The ATB data is reported in a very skinny format that enables the raw data to have the same schema over time. The `core_metric_parameter` column contains a string which indicates what type of data is being reported in the `value` column.

We want the strings in `core_metric_parameter` to end up as column names in the tables, so that each column represents a unique type of data. In the end, there will be one column containing values from the `value` column for each unique `core_metric_parameter`. A quirk with ATB is that different `core_metric_parameter` have different set of primary keys. Subsets of the `core_metric_parameter` have unique values across the data given specific primary keys.

The convention for ATB data is to use an asterisk in the key columns as a wildcard. Generally when an asterisk is in one the `IDX_ALL` columns, the corresponding `core_metric_parameter` should be associated with a table without that column as one of its `idx` - thus in effect dropping these asterisks from the data. Once these tables are in their core tidy format, they can be merged back together using the primary keys.

This class defines all of the tables in the ATB data that get the [`transform_unstack`](<#pudl.transform.nrelatb.transform_unstack>) treatment.

### `core_metric_parameters_all`

Compilation of all of the parameter values from each of the tables.

Also check if there are no duplicate core\_metric\_parameters. We expect all of the parameters across the [`TableUnstacker`](<#pudl.transform.nrelatb.TableUnstacker>) to be unique.

### `rate_table = TableUnstacker(idx=['report_year', 'model_case_nrelatb', 'projection_year', 'technology_description', 'core_metric_parameter'], core_metric_parameters=['inflation_rate', 'interest_rate_during_construction_nominal', 'tax_rate_federal_state', 'interest_rate_calculated_real', 'interest_rate_nominal', 'rate_of_return_on_equity_nominal', 'rate_of_return_on_equity_calculated_real'])`

### `scenario_table = TableUnstacker(idx=rate_table.idx + ['scenario_atb', 'model_tax_credit_case_nrelatb', 'cost_recovery_period_years'], core_metric_parameters=['debt_fraction', 'debt_fraction_investment_tax_credit', 'debt_fraction_investment_and_production_tax_credit', 'wacc_real', 'wacc_nominal', 'capital_recovery_factor', 'fixed_charge_rate'])`

### `tech_detail_table = TableUnstacker(idx=scenario_table.idx + ['technology_description_detail_1', 'technology_description_detail_2'], core_metric_parameters=['capex_per_kw', 'capacity_factor', 'round_trip_efficiency', 'opex_fixed_per_kw', 'levelized_cost_of_energy_per_mwh', 'fuel_cost_per_mwh', 'opex_variable_per_mwh', 'heat_rate_mmbtu_per_mwh', 'capex_construction_finance_factor', 'capex_grid_connection_per_kw', 'capex_overnight_per_kw', 'capex_overnight_additional_per_kw', 'heat_rate_penalty', 'net_output_penalty'])`

## `_broadcast_core_metric_parameters(nrelatb_unstacked, mask_broadcast, core_metric_parameters, idx_broadcast)`

Broadcast a section of a table and fillna with the broadcasted values.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `nrelatb_unstacked` | `DataFrame` | the unstacked ATB table which has values to broadcast. | *required* |
| `mask_broadcast` | `Series` | a series with the same index as nrelatb\_unstacked and boolean values where the True's are the records that you want to broadcast. | *required* |
| `core_metric_parameters` | `list[str]` | the list of core\_metric\_parameter columns in nrelatb\_unstacked which you want to extract values from the broadcasted records. | *required* |
| `idx_broadcast` | `list[str]` | the columns to merge `on`. | *required* |

## `_core_nrelatb__transform_start(raw_nrelatb__data)`

Transform raw NREL ATB data into semi-clean but still very skinny table.

## `_core_nrelatb__yearly_units(_core_nrelatb__transform_start)`

Transform a table of units by `core_metric_parameter`.

This asset is created mostly to ensure that the input units do not vary within one `core_metric_parameter`. If they do vary, we will need to standardize the units of that parameter.

## `broadcast_asterisk_cost_recovery_period_years(nrelatb_unstacked, unstack_scenario)`

Broadcast the asterisk (wildcard) `cost_recovery_period_years`.

Most of the records in this unstacked table have values in the `cost_recovery_period_years` column, but before broadcasting, about 15% of the table has a null in this column, standing in for the `*` wildcard NREL uses in the raw data (already converted to null upstream, in [`_core_nrelatb__transform_start`](<#pudl.transform.nrelatb._core_nrelatb__transform_start>)). This is a part of the tables primary key and because we know a wildcard in a primary key effectively means "applies to everything", we want to broadcast these records across the rest of the data. Unfortunately, there are still \~5% of records w/ a wildcard that don't have associated records in the rest of the data (the are left\_only records in [`_broadcast_core_metric_parameters`](<#pudl.transform.nrelatb._broadcast_core_metric_parameters>)) so they end up with nulls in the `cost_recovery_period_years` column.

Probably we could treat `cost_recovery_period_years` as a categorical column and/or figure out ways to fill in these nulls with the right set of merge keys.

## `broadcast_fixed_charge_rate_across_tech_detail(nrelatb_unstacked, idx_broadcast)`

For older years, broadcast the `fixed_charge_rate` parameter across the technical detail columns.

We want the table schema to be consistent for all years of ATB data. Mostly the parameters have the same primary keys across all of the years. But the `fixed_charge_rate` parameter is the only exception. For the older years (pre-2023), the FCR parameter is not variable based on tech detail so we are going to broadcast the pre-2023 `fixed_charge_rate` values across the tech details that exist in the data.

## `check_technology_specific_parameters(df)`

Some parameters in the cost performance table only pertain to some technologies.

## `core_nrelatb__yearly_projected_cost_performance(_core_nrelatb__transform_start)`

Transform the yearly NREL ATB cost and performance projections.

Right now, this just unstacks the table.

## `core_nrelatb__yearly_projected_financial_cases(_core_nrelatb__transform_start)`

Transform the data defining the assumptions for the ATB financial cases.

Right now, this just unstacks the table.

## `core_nrelatb__yearly_projected_financial_cases_by_scenario(_core_nrelatb__transform_start)`

Transform the data defining the assumptions for the ATB financial cases which vary by scenario.

Right now, this unstacks the table and applies [`broadcast_fixed_charge_rate_across_tech_detail`](<#pudl.transform.nrelatb.broadcast_fixed_charge_rate_across_tech_detail>).

## `core_nrelatb__yearly_technology_status(_core_nrelatb__transform_start)`

Transform a small table of statuses of different technology types.

## `null_cols_cost_performance(df)`

Check for the prevalence of nulls in the core\_nrelatb\_\_yearly\_projected\_cost\_performance.

## `transform_normalize(nrelatb, normalizer)`

Normalize a subset of the NREL ATB data into a small table.

Given a [`TableNormalizer`](<#pudl.transform.nrelatb.TableNormalizer>) with a set of primary keys (`idx`) and a list of columns (`columns`), build a table with just those primary key and data columns from the larger ATB semi-processed table (output of [`_core_nrelatb__transform_start`](<#pudl.transform.nrelatb._core_nrelatb__transform_start>)). Ensure that the output table is unique based on the primary keys.

## `transform_unstack(nrelatb, table_unstacker)`

Generic unstacking function to convert ATB data from a skinny to wider format.

This function applies [`pandas.DataFrame.unstack`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.unstack.html#pandas.DataFrame.unstack>) to a subset of values for `core_metric_parameter` (via [`TableUnstacker.core_metric_parameters`](<#pudl.transform.nrelatb.TableUnstacker.core_metric_parameters>)) with different primary keys (via [`TableUnstacker.idx`](<#pudl.transform.nrelatb.TableUnstacker.idx>)). If the set of given `core_metric_parameters` result in non-unique values for the primary keys, [`pandas.DataFrame.unstack`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.unstack.html#pandas.DataFrame.unstack>) will raise an error.
