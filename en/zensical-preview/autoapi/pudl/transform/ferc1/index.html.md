# `pudl.transform.ferc1`

Classes & functions to process FERC Form 1 data before loading into the PUDL DB.

Note that many of the classes/objects here inherit from/are instances of classes defined in [`pudl.transform.classes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/classes.html#pudl.transform.classes>). Their design and relationships to each other are documented in that module.

See [`pudl.transform.params.ferc1`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/params/ferc1.html#pudl.transform.params.ferc1>) for the values that parameterize many of these transformations.

## `FERC1_TFR_CLASSES = {'core_ferc1__yearly_steam_plants_fuel_sched402': SteamPlantsFuelTableTransformer, 'core_ferc1__yearly_steam_plants_sched402': SteamPlantsTableTransformer, 'core_ferc1__yearly_small_plants_sched410': SmallPlantsTableTransformer, 'core_ferc1__yearly_hydroelectric_plants_sched406': HydroelectricPlantsTableTransformer, 'core_ferc1__yearly_plant_in_service_sched204': PlantInServiceTableTransformer, 'core_ferc1__yearly_pumped_storage_plants_sched408': PumpedStoragePlantsTableTransformer, 'core_ferc1__yearly_transmission_lines_sched422': TransmissionLinesTableTransformer, 'core_ferc1__yearly_purchased_power_and_exchanges_sched326': PurchasedPowerAndExchangesTableTransformer, 'core_ferc1__yearly_energy_sources_sched401': EnergySourcesTableTransformer, 'core_ferc1__yearly_energy_dispositions_sched401': EnergyDispositionsTableTransformer, 'core_ferc1__yearly_utility_plant_summary_sched200': UtilityPlantSummaryTableTransformer, 'core_ferc1__yearly_operating_expenses_sched320': OperatingExpensesTableTransformer, 'core_ferc1__yearly_balance_sheet_liabilities_sched110': BalanceSheetLiabilitiesTableTransformer, 'core_ferc1__yearly_depreciation_summary_sched336': DepreciationSummaryTableTransformer, 'core_ferc1__yearly_depreciation_factors_sched336': DepreciationFactorsTransformer, 'core_ferc1__yearly_balance_sheet_assets_sched110': BalanceSheetAssetsTableTransformer, 'core_ferc1__yearly_income_statements_sched114': IncomeStatementsTableTransformer, 'core_ferc1__yearly_depreciation_changes_sched219': DepreciationChangesTableTransformer, 'core_ferc1__yearly_depreciation_by_function_sched219': DepreciationByFunctionTableTransformer, 'core_ferc1__yearly_retained_earnings_sched118': RetainedEarningsTableTransformer, 'core_ferc1__yearly_operating_revenues_sched300': OperatingRevenuesTableTransformer, 'core_ferc1__yearly_cash_flows_sched120': CashFlowsTableTransformer, 'core_ferc1__yearly_sales_by_rate_schedules_sched304': SalesByRateSchedulesTableTransformer, 'core_ferc1__yearly_other_regulatory_liabilities_sched278': OtherRegulatoryLiabilitiesTableTransformer, 'core_ferc1__yearly_identification_certification': IdentificationCertificationTableTransformer, 'core_ferc1__yearly_other_regulatory_assets_sched232': OtherRegulatoryAssetsTableTransformer}`

## `_FERC1_PLANT_TABLES = frozenset({'core_ferc1__yearly_steam_plants_fuel_sched402', 'core_ferc1__yearly_steam_plants_sched402', 'core_ferc1__yearly_small_plants_sched410', 'core_ferc1__yearly_hydroelectric_plants_sched406', 'core_ferc1__yearly_pumped_storage_plants_sched408'})`

## `ferc1_assets = create_ferc1_transform_assets()`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `AbsoluteErrorMagnitude`

Bases: `ErrorMetric`

Check absolute magnitude of errors in XBRL calculations.

These numbers may vary wildly from table to table so no default values for the expected errors are provided here...

### `metric(df)`

Calculate the absolute magnitude of XBRL calculation errors.

## `AddColumnWithUniformValue`

Bases: `TransformParams`

Parameters for adding a column to a table with a single value.

### `column_value = None`

### `is_dimension = False`

## `AddColumnsWithUniformValues`

Bases: `TransformParams`

Parameters for adding columns to a table with a single value.

### `assign_cols`

Dictionary of column\_name (key) to uniform value (value) to use with pd.assign.

### `columns_to_add = {}`

Dictionary of column names (keys) with [`AddColumnWithUniformValue`](<#pudl.transform.ferc1.AddColumnWithUniformValue>) (values)

## `AlignRowNumbersDbf`

Bases: `TransformParams`

Parameters for aligning DBF row numbers with metadata from manual maps.

### `dbf_table_names = None`

DBF table to use to grab the row map in [`align_row_numbers_dbf`](<#pudl.transform.ferc1.align_row_numbers_dbf>).

Default is `None`.

## `AssignQuarterlyDataToYearlyDbf`

Bases: `TransformParams`

Parameters for transferring quarterly reported data to annual columns.

### `quarterly_filed_years = []`

### `quarterly_to_yearly_column_map = {}`

## `BalanceSheetAssetsTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_balance_sheet_assets_sched110`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-balance-sheet-assets-sched110>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.BALANCE_SHEET_ASSETS`

### `convert_xbrl_metadata_json_to_df(xbrl_metadata_json)`

Default xbrl metadata processing plus some error correction.

We add two new factoids which are defined (by PUDL) only for the DBF data, and also duplicate and redefine several factoids which are referenced in multiple calculations and need to be distinguishable from each other.

Note: we should probably parameterize this and add it into the standard [`process_xbrl_metadata`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_xbrl_metadata>).

### `transform_main(df)`

Duplicate data that appears in multiple distinct calculations.

There is a one case in which exactly the same data values are referenced in multiple calculations which can't be resolved by choosing one of the referenced values as the canonical location for that data. In order to preserve all of the calculation structure, we need to duplicate those records in the data, the metadata, and the calculation specifications. Here we duplicate the data and associated it with newly defined facts, which we will also add to the metadata and calculations.

## `BalanceSheetLiabilitiesTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_balance_sheet_liabilities_sched110`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-balance-sheet-liabilities-sched110>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.BALANCE_SHEET_LIABILITIES`

### `convert_xbrl_metadata_json_to_df(xbrl_metadata_json)`

Perform default xbrl metadata processing plus adding 2 new xbrl\_factoids.

We add two new factoids which are defined (by PUDL) only for the DBF data, and also duplicate and redefine several factoids which are referenced in multiple calculations and need to be distinguishable from each other.

Note: we should probably parameterize this and add it into the standard [`process_xbrl_metadata`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_xbrl_metadata>).

### `transform_main(df)`

Duplicate data that appears in multiple distinct calculations.

There is a one case in which exactly the same data values are referenced in multiple calculations which can't be resolved by choosing one of the referenced values as the canonical location for that data. In order to preserve all of the calculation structure, we need to duplicate those records in the data, the metadata, and the calculation specifications. Here we duplicate the data and associated it with newly defined facts, which we will also add to the metadata and calculations.

## `CalculationIsCloseTolerance`

Bases: `TransformParams`

Calc params organized by check type.

### `absolute_error_magnitude = IsCloseTolerance()`

### `error_frequency = IsCloseTolerance()`

### `null_calculated_value_frequency = IsCloseTolerance()`

### `null_reported_value_frequency = IsCloseTolerance()`

### `relative_error_magnitude = IsCloseTolerance(isclose_atol=0.001)`

## `CashFlowsTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transform class for [`core_ferc1__yearly_cash_flows_sched120`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-cash-flows-sched120>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.CASH_FLOWS`

### `convert_xbrl_metadata_json_to_df(xbrl_metadata_json)`

Transform the metadata to reflect the transformed data.

Replace the name of the balance column reported in the XBRL Instant table with starting\_balance / ending\_balance since we pull those two values into their own separate labeled rows, each of which should get the original metadata for the Instant column. Mirrors the process found in [`DepreciationChangesTableTransformer.convert_xbrl_metadata_json_to_df`](<#pudl.transform.ferc1.DepreciationChangesTableTransformer.convert_xbrl_metadata_json_to_df>)

### `process_instant_xbrl(df)`

Pre-processing required to make the instant and duration tables compatible.

This table has a rename that needs to take place in an unusual spot -- after the starting / ending balances have been unstacked, but before the instant & duration tables are merged. This method just reversed the order in which these operations happen, compared to the inherited method.

### `targeted_drop_duplicates(df)`

Drop one duplicate record from 2020, utility\_id\_ferc1 2037.

Note: This step could be avoided if we employed a [`drop_invalid_rows`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/classes.html#pudl.transform.classes.drop_invalid_rows>) transform step with `required_valid_cols = ["amount"]`

### `transform_main(df)`

Add duplicate removal and validation after standard transform\_main.

### `validate_start_end_balance(df)`

Validate of start balance + net = end balance.

Add a quick check to ensure the vast majority of the ending balances are calculable from the net change + the starting balance = the ending balance.

## `CombineAxisColumnsXbrl`

Bases: `TransformParams`

Parameters for [`combine_axis_columns_xbrl`](<#pudl.transform.ferc1.combine_axis_columns_xbrl>).

### `axis_columns_to_combine = None`

List of axis columns to combine.

### `new_axis_column_name = None`

The name of the combined axis column -- must end with the suffix `_axis`!.

### `doesnt_end_with_axis(v)`

Ensure that new axis column ends in \_axis.

## `DepreciationByFunctionTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer for [`core_ferc1__yearly_depreciation_by_function_sched219`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-by-function-sched219>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.DEPRECIATION_BY_FUNCTION`

### `convert_xbrl_metadata_json_to_df(xbrl_metadata_json)`

Create a metadata table with the one factoid we've assigned to this table.

Instead of adding facts to the metadata like a lot of the other table-specific [`convert_xbrl_metadata_json_to_df`](<#pudl.transform.ferc1.DepreciationByFunctionTableTransformer.convert_xbrl_metadata_json_to_df>), this method creates a metadata table with one singular `xbrl_factoid`. We assign that factoid to the table in [`transform_main`](<#pudl.transform.ferc1.DepreciationByFunctionTableTransformer.transform_main>).

### `process_dbf(raw_df)`

Accumulated Depreciation table specific DBF cleaning operations.

The XBRL reports a utility\_type which is always electric in this table, but which may be necessary for differentiating between different values when this data is combined with other tables. The DBF data doesn't report this value so we are adding it here for consistency across the two data sources.

### `process_instant_xbrl(df)`

Pre-processing required to make the instant and duration tables compatible.

This table has a rename that needs to take place in an unusual spot -- after the starting / ending balances have been usntacked, but before the instant & duration tables are merged. This method reverses the order in which these operations happen compared to the inherited method. We also want to strip the `accumulated_depreciation` that appears on every plant functional class.

### `raw_xbrl_factoid_to_pudl_name(col_name_xbrl)`

Return the one fact name for this table.

We've artificially assigned this table to have one `xbrl_factoid` during [`transform_main`](<#pudl.transform.ferc1.DepreciationByFunctionTableTransformer.transform_main>). Because this table only has one value for its `xbrl_factoid` column, all `col_name_xbrl` should be converted to "accumulated\_depreciation".

### `transform_end(df)`

Run standard [`Ferc1AbstractTableTransformer.transform_end`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.transform_end>) plus a data validation step.

In [`infer_intra_factoid_totals`](<#pudl.transform.ferc1.infer_intra_factoid_totals>), we restrict the child calculation components to only those without "total" in any of the dimension columns (e.g. `plant_status == "total"`). Because of this, when there is more than one dimension with totals in a table, as in this table, records with two totals (e.g. `plant_status == "total"` and `plant_function == "total"`) only get linked to children with no "totals" in any of their subdimensions. This is fine and good because it avoids possible double counting of mixed total and sub-dimension calculations. But it means that records with totals in one sub-dimension (e.g. `plant_status == "in_service"` and `plant_function == "total"`) aren't linked to double-total parent factoids. To ensure that there aren't many instances of data where most or all of the data is reported in these mixed-total records, we add a validation step to ward against large-scale data loss in [`pudl.output.ferc1.Exploder`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/output/ferc1.html#pudl.output.ferc1.Exploder>).

### `transform_main(df)`

Add `depreciation_type` then run default [`transform_main`](<#pudl.transform.ferc1.DepreciationByFunctionTableTransformer.transform_main>).

We are adding `depreciation_type` as the `xbrl_factoid` column for this table with one value ("accumulated\_depreciation") across the whole table. This table has multiple "dimension" columns such as `utility_type` and `plant_function` which differentiate what slice of a utility's assets each record pertains to. We added this new column as the `xbrl_factoid` of the table instead of using one of the dimensions of the table so that the table can conform to the same pattern of treatment for these dimension columns.

## `DepreciationChangesTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_depreciation_changes_sched219`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-changes-sched219>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.DEPRECIATION_CHANGES`

### `convert_xbrl_metadata_json_to_df(xbrl_metadata_json)`

Transform the metadata to reflect the transformed data.

Warning: The calculations in this table are currently being corrected using reconcile\_table\_calculations(), but they still contain high rates of error. This function replaces the name of the single balance column reported in the XBRL Instant table with starting\_balance / ending\_balance. We pull those two values into their own separate labeled rows, each of which should get the metadata from the original column. We do this pre-processing before we call the main function in order for the calculation fixes and renaming to work as expected.

### `process_dbf(raw_df)`

Accumulated Depreciation table specific DBF cleaning operations.

The XBRL reports a utility\_type which is always electric in this table, but which may be necessary for differentiating between different values when this data is combined with other tables. The DBF data doesn't report this value so we are adding it here for consistency across the two data sources.

Also rename the `ending_balance_accounts` to `ending_balance`

### `process_instant_xbrl(df)`

Pre-processing required to make the instant and duration tables compatible.

This table has a rename that needs to take place in an unusual spot -- after the starting / ending balances have been usntacked, but before the instant & duration tables are merged. This method just reversed the order in which these operations happen, compared to the inherited method.

## `DepreciationFactorsTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_depreciation_factors_sched336`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-factors-sched336>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.DEPRECIATION_FACTORS`

### `transform_main(df)`

Convert $1000s to $s & standardize life cols after standard transform\_main.

## `DepreciationSummaryTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_depreciation_summary_sched336`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-summary-sched336>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.DEPRECIATION_SUMMARY`

### `process_xbrl_metadata(xbrl_metadata_converted, xbrl_calculations)`

Transform the metadata to reflect the transformed data.

Beyond the standard [`Ferc1AbstractTableTransformer.process_xbrl_metadata`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_xbrl_metadata>) processing, add FERC account values for a few known values.

## `DropDuplicateRowsDbf`

Bases: `TransformParams`

Parameter for dropping duplicate DBF rows.

### `data_columns = []`

List of data column names to ensure primary key duplicates have the same data.

### `table_name = None`

Name of table used to grab primary keys of PUDL table to check for duplicates.

## `EnergyDispositionsTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_energy_dispositions_sched401`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-energy-dispositions-sched401>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.ENERGY_DISPOSITIONS`

## `EnergySourcesTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_energy_sources_sched401`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-energy-sources-sched401>) table.

The raw DBF and XBRL table will be split up into two tables. This transformer generates the sources of electricity for utilities, dropping the information about dispositions. For XBRL, this is a duration-only table. Right now we are merging in the metadata but not actually keeping anything from it. We are also not yet doing anything with the sign.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.ENERGY_SOURCES`

### `convert_xbrl_metadata_json_to_df(xbrl_metadata_json)`

Perform default xbrl metadata processing plus adding 1 new xbrl\_factoid.

Note: we should probably parameterize this and add it into the standard [`process_xbrl_metadata`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_xbrl_metadata>).

## `ErrorFrequency`

Bases: `ErrorMetric`

Check error frequency in XBRL calculations.

### `metric(df)`

Calculate the frequency with which records are tagged as errors.

## `ErrorMetric`

Bases: `BaseModel`

Base class for checking a particular metric within a group.

### `by`

Name of group to check the metric based on.

With the exception of the ungrouped case, all groups depend on table\_name as well as the other column specified via by.

If by=="table\_name" then that is the only column used in the groupby().

If by=="ungrouped" then all records are included in the "group" (via a dummy column named ungrouped that contains only the value ungrouped). This allows us to use the same infrastructure for applying the metrics to grouped and ungrouped data.

### `is_close_tolerance`

Inputs for the metric to determine [`is_not_close`](<#pudl.transform.ferc1.ErrorMetric.is_not_close>). Instance of [`IsCloseTolerance`](<#pudl.transform.ferc1.IsCloseTolerance>).

### `metric_tolerance`

Tolerance for checking the metric within the `by` group.

### `required_cols = ['table_name', 'xbrl_factoid', 'report_year', 'utility_id_ferc1', 'reported_value', 'calculated_value', 'abs_diff', 'rel_diff']`

### `_snake_case_metric_name()`

Convert the TitleCase class name to a snake\_case string.

### `apply_metric(df)`

Generate the metric values within each group through an apply method.

This method adds a column `is_not_close` into the df before the groupby because that column is used in many of the [`metric`](<#pudl.transform.ferc1.ErrorMetric.metric>).

### `check(calculated_df)`

Make a df w/ the metric, tolerance and is\_error columns.

### `groupby_cols()`

The list of columns to group by.

We want to default to adding the table\_name into all groupby's, but two of our `by` options need special treatment.

### `has_required_cols(df)`

Check that the input dataframe has all required columns.

### `is_not_close(df)`

Flag records where reported and calculated values differ significantly.

We only want to check this metric when there is a non-null `abs_diff` because we want to avoid the instances in which there are either null reported or calculated values.

### `metric(df)`

Metric function that will be applied to each group of values being checked.

## `Ferc1AbstractTableTransformer`

Bases: `AbstractTableTransformer[TableIdFerc1, Ferc1TableTransformParams]`

An abstract class defining methods common to many FERC Form 1 tables.

This subclass remains abstract because it does not define transform\_main(), which is always going to be table-specific.

- Methods that only apply to XBRL data should end with \_xbrl
- Methods that only apply to DBF data should end with \_dbf

### `has_unique_record_ids = True`

True if each record in the transformed table corresponds to one input record.

For tables that have been transformed from wide-to-tidy format, or undergone other kinds of reshaping, there is not a simple one-to-one relationship between input and output records, and so we should not expect record IDs to be unique. In those cases they serve only a forensic purpose, telling us where to find the original source of the transformed data.

### `parameter_model = Ferc1TableTransformParams`

### `pudl_paths = pudl_paths`

Object providing access to PUDL input/output directory paths.

### `xbrl_calculations = None`

Dataframe of calculation components.

If `None`, the calculations have not been instantiated. If the table has been instantiated but is an empty table, then there are no calculations for that table.

### `xbrl_metadata = pd.DataFrame()`

Dataframe combining XBRL metadata for both instant and duration table columns.

### `add_calculation_corrections(calc_components)`

Add correction components and parent-only factoids to calculation metadata.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `calc_components` | `DataFrame` | Table of calculation components for this table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | An updated version of the calculation components containing calculation definitions that include a correction component. |

### `add_columns_with_uniform_values(df, params=None)`

Add a column with a uniform value.

### `add_metadata_corrections(tbl_meta)`

Create metadata records for the calculation correction factoids.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `tbl_meta` | `DataFrame` | processed metadata table which contains columns `row_type_xbrl`. | *required* |

### `align_row_numbers_dbf(df, params=None)`

Align historical FERC1 DBF row numbers with XBRL account IDs.

Additional Parameterization TBD with additional experience. See: [https://github.com/catalyst-cooperative/pudl/issues/2012](<https://github.com/catalyst-cooperative/pudl/issues/2012>)

### `apply_xbrl_calculation_fixes(calc_components, calc_fixes)`

Use the fixes we've compiled to update calculations in the XBRL metadata.

Instructions for updating the calculation component fixes file:

- To add a calculation component that is missing from the raw metadata, add a new line in the `xbrl_calculation_component_fixes.csv` with a the parent and child portion of the calculation and a weight.
- To remove a calculation component that exists incorrectly in the raw metadata, add a line in the `xbrl_calculation_component_fixes.csv` with the parent and child portion of the calculation without a weight.
- To edit the weight of a calculation component that exists in the raw metadata, add a line in the `xbrl_calculation_component_fixes.csv` with the parent and child portion of the calculation with the corrected weight.

Some common errors occurs when ingesting new metadata which flags the AssertionError in this method. If you're trying to remove a calculation component manually and it doesn't actually exist as a calculation component in the metadata, an AssertionError will be raised. Similarly, if you're trying to add a calculation component manually that already exists, an AssertionError will be raised.

### `assign_quarterly_data_to_yearly_dbf(df, params=None)`

Transfer quarterly filed data to annual columns.

### `assign_record_id(df, source_ferc1)`

Add a column identifying the original source record for each row.

It is often useful to be able to tell exactly which record in the FERC Form 1 database a given record within the PUDL database came from.

Within each FERC Form 1 DBF table, each record is supposed to be uniquely identified by the combination of: report\_year, report\_prd, utility\_id\_ferc1\_dbf, spplmnt\_num, row\_number.

The FERC Form 1 XBRL tables do not have these supplement and row number columns, so we construct an id based on: report\_year, utility\_id\_ferc1\_xbrl, and the primary key columns of the XBRL table

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | table to assign `record_id` to | *required* |
| `source_ferc1` | `SourceFerc1` | data source of raw ferc1 database. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If any of the primary key columns are missing from the DataFrame being processed. |
| `ValueError` | If there are any null values in the primary key columns. |
| `ValueError` | If the resulting `record_id` column is non-unique. |

### `assign_utility_id_ferc1(df, source_ferc1)`

Assign the PUDL-assigned utility\_id\_ferc1 based on the native utility ID.

We need to replace the natively reported utility ID from each of the two FERC1 sources with a PUDL-assigned utility. The mapping between the native ID's and these PUDL-assigned ID's can be accessed in the database tables `utilities_dbf_ferc1` and `utilities_xbrl_ferc1`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | the input table with the native utility ID column. | *required* |
| `source_ferc1` | `SourceFerc1` | the | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | an augemented version of the input `df` with a new column that replaces the natively reported utility ID with the PUDL-assigned utility ID. |

### `combine_axis_columns_xbrl(df, params=None)`

Combine axis columns from squished XBRL tables into one column with no NA.

### `convert_xbrl_metadata_json_to_df(xbrl_metadata_json)`

Normalize the XBRL JSON metadata, turning it into a dataframe.

This process concatenates and deduplicates the metadata which is associated with the instant and duration tables, since the metadata is only combined with the data after the instant and duration (and DBF) tables have been merged. This happens in [`Ferc1AbstractTableTransformer.merge_xbrl_metadata`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.merge_xbrl_metadata>).

### `deduplicate_xbrl_factoid_xbrl_metadata(tbl_meta)`

De-duplicate the xbrl\_metadata based on `xbrl_factoid`.

Default is to do nothing besides check for duplicate values because almost all tables have no deduping. Deduplication needs to be applied before the [`apply_xbrl_calculation_fixes`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.apply_xbrl_calculation_fixes>) inside of [`process_xbrl_metadata`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_xbrl_metadata>).

### `drop_duplicate_rows_dbf(df, params=None)`

Drop the DBF rows where the PKs and data columns are duplicated.

Wrapper function for [`drop_duplicate_rows_dbf`](<#pudl.transform.ferc1.drop_duplicate_rows_dbf>).

### `drop_footnote_columns_dbf(df)`

Drop DBF footnote reference columns, which all end with \_f.

### `drop_unused_original_columns_dbf(df)`

Remove residual DBF specific columns.

### `get_xbrl_calculation_fixes()`

Grab the XBRL calculations fixes for this table.

### `merge_instant_and_duration_tables_xbrl(raw_xbrl_instant, raw_xbrl_duration)`

Merge XBRL instant and duration tables, reshaping instant as needed.

FERC1 XBRL instant period signifies that it is true as of the reported date, while a duration fact pertains to the specified time period. The `date` column for an instant fact corresponds to the `end_date` column of a duration fact.

When merging the instant and duration tables, we need to preserve row order. For the small generators table, row order is how we label and extract information from header and note rows. Outer merging messes up the order, so we need to use a one-sided merge. So far, it seems like the duration df contains all the index values in the instant df. To be sure, there's a check that makes sure there are no unique instant df index values. If that passes, we merge the instant table into the duration table, and the row order is preserved.

> [!NOTE]
>
> **This should always be applied before**
>
> [`rename_columns`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.rename_columns>)

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_xbrl_instant` | `DataFrame` | table representing XBRL instant facts. | *required* |
| `raw_xbrl_duration` | `DataFrame` | table representing XBRL duration facts. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A unified table combining the XBRL duration and instant facts, if both types of facts were present. If either input dataframe is empty, the other dataframe is returned unchanged, except that several unused columns are dropped. If both input dataframes are empty, an empty dataframe is returned. |

### `merge_xbrl_metadata(df, params=None)`

Combine XBRL-derived metadata with the data it pertains to.

While the metadata we're using to annotate the data comes from the more recent XBRL data, it applies generally to all the historical DBF data as well! This method reads the normalized metadata out of an attribute.

### `preprocess_dbf(raw_dbf_dfs)`

Pre-process DBF inputs into one dataframe. Concats by default.

### `preprocess_xbrl(raw_xbrl_dfs)`

Pre-process XBRL inputs into one dataframe. Grab freshest data and concat by default.

### `process_dbf(raw_dbf)`

DBF-specific transformations that take place before concatenation.

### `process_duration_xbrl(df)`

Pre-processing required to make instant and duration tables compatible.

Column renaming is sometimes required because a few columns in the instant and duration tables do not have corresponding names that follow the naming conventions of \~95% of all the columns, which we rely on programmatically when reshaping and concatenating these tables together.

### `process_instant_xbrl(df)`

Pre-processing required to make instant and duration tables compatible.

Column renaming is sometimes required because a few columns in the instant and duration tables do not have corresponding names that follow the naming conventions of \~95% of all the columns, which we rely on programmatically when reshaping and concatenating these tables together.

### `process_xbrl(raw_xbrl_instant, raw_xbrl_duration)`

XBRL-specific transformations that take place before concatenation.

### `process_xbrl_metadata(xbrl_metadata_converted, xbrl_calculations)`

Process XBRL metadata after the calculations have been cleaned.

Add `row_type_xbrl` and `is_within_table_calc` columns and create `xbrl_factoid` records for the calculation corrections.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `xbrl_metadata_converted` | `DataFrame` | Dataframe of relatively unprocessed metadata. Result of [`convert_xbrl_metadata_json_to_df`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.convert_xbrl_metadata_json_to_df>). | *required* |
| `xbrl_calculations` | `DataFrame` | Dataframe of calculation components. Result of [`process_xbrl_metadata_calculations`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_xbrl_metadata_calculations>). | *required* |

### `process_xbrl_metadata_calculations(xbrl_metadata_converted)`

Convert xbrl metadata calculations into a table of calculation components.

This method extracts the calculations from the `xbrl_metadata_converted` that are stored as json embedded within the `calculations` column and convert those into calculation component records. The resulting table includes columns pertaining to both the calculation components and the parent factoid that the components pertain to. The parental columns had suffixes of `_parent`.

This method also adds fixes to the calculations via [`apply_xbrl_calculation_fixes`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.apply_xbrl_calculation_fixes>), adds corrections records via [`add_calculation_corrections`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.add_calculation_corrections>) and adds the column `is_within_table_calc`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `xbrl_metadata_converted` | `DataFrame` | Dataframe of relatively unprocessed metadata. Result of [`convert_xbrl_metadata_json_to_df`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.convert_xbrl_metadata_json_to_df>). | *required* |

### `raw_xbrl_factoid_to_pudl_name(col_name_xbrl)`

Rename a column name from original XBRL name to the transformed PUDL name.

There are several transform params that either explicitly or implicitly rename columns:

- [`RenameColumnsFerc1`](<#pudl.transform.ferc1.RenameColumnsFerc1>)
- [`WideToTidySourceFerc1`](<#pudl.transform.ferc1.WideToTidySourceFerc1>) \* [`UnstackBalancesToReportYearInstantXbrl`](<#pudl.transform.ferc1.UnstackBalancesToReportYearInstantXbrl>)
- [`UnitConversion`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/classes.html#pudl.transform.classes.UnitConversion>)

This method attempts to use the table params to translate a column name.

Note: Instead of doing this for each individual column name, we could compile a rename dict for the whole table with a similar processand then apply it for each group of columns instead of running through this full process every time. If this took longer than... \~5 ms on a single table w/ lots of calcs this would probably be worth it for simplicity.

### `reconcile_table_calculations(df, params=None)`

Check how well a table's calculated values match reported values.

### `rename_columns(df, params=None, *, rename_stage=None, **kwargs)`

Grab the params based on the rename stage and run default rename\_columns.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Table to be renamed. | *required* |
| `params` | `RenameColumns \| None` | Rename column parameters. | `None` |
| `rename_stage` | `Literal['dbf', 'xbrl', 'instant_xbrl', 'duration_xbrl'] \| None` | Name of stage in the transform process. Used to get specific stage's parameters if None have been passed. | `None` |

### `rename_xbrl_factoid(col)`

Rename a series of raw to PUDL factoid names via [`raw_xbrl_factoid_to_pudl_name`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.raw_xbrl_factoid_to_pudl_name>).

### `rename_xbrl_factoid_other_tables(calc_comps)`

Rename the factoids from calculation components from other tables.

Note: It is probably possible to build an apply style function that takes a series of factoid names and a series of table names and returns a table-specific rename\_xbrl\_factoid.

### `renamed_table_primary_key(source_ferc1)`

Look up the post-renaming primary key columns.

### `select_annual_rows_dbf(df)`

Select only annually reported DBF Rows.

There are some DBF tables that include a mix of reporting frequencies. For now, the default for PUDL tables is to have only the annual records.

### `select_dbf_rows_by_category(processed_dbf, processed_xbrl, params=None)`

Wrapper method for [`select_dbf_rows_by_category`](<#pudl.transform.ferc1.select_dbf_rows_by_category>).

### `source_table_primary_key(source_ferc1)`

Look up the pre-renaming source table primary key columns.

### `transform_end(df)`

Standardized final cleanup after the transformations are done.

Checks calculations. Enforces dataframe schema. Checks for empty dataframes and null columns.

### `transform_main(df)`

Generic FERC1 main table transformer.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A single transformed table concatenating multiple years of cleaned data derived from the raw DBF and/or XBRL inputs. |

### `transform_start(raw_dbf_dfs, raw_xbrl_dfs)`

Process the raw data until the XBRL and DBF inputs have been unified.

### `unstack_balances_to_report_year_instant_xbrl(df, params=None)`

Turn start year end year rows into columns for each value type.

### `wide_to_tidy(df, source_ferc1, params=None)`

Reshape wide tables with FERC account columns to tidy format.

The XBRL table coming into this method contains all the data from both the instant and duration tables in a wide format -- with one column for every combination of value type (e.g. additions, ending\_balance) and accounting category, which means \~500 columns.

We tidy this into a long table with one column for each of the value types (6 in all), and a new column that contains the accounting categories. This allows aggregation across columns to calculate the ending balance based on the starting balance and all of the reported changes, and aggregation across groups of rows to total up various hierarchical accounting categories (hydraulic turbines -\> hydraulic production plant -\> all production plant -\> all electric utility plant) though the categorical columns required for that aggregation are added later.

## `Ferc1TableTransformParams`

Bases: `TableTransformParams`

A model defining what TransformParams are allowed for FERC Form 1.

This adds additional parameter models beyond the ones inherited from the [`pudl.transform.classes.AbstractTableTransformer`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/classes.html#pudl.transform.classes.AbstractTableTransformer>) class.

### `add_columns_with_uniform_values = AddColumnsWithUniformValues()`

### `align_row_numbers_dbf = AlignRowNumbersDbf()`

### `aligned_dbf_table_names`

The list of DBF tables aligned by row number in this transform.

### `assign_quarterly_data_to_yearly_dbf = AssignQuarterlyDataToYearlyDbf()`

### `combine_axis_columns_xbrl = CombineAxisColumnsXbrl()`

### `dimension_columns`

List of column names of dimensions.

### `drop_duplicate_rows_dbf = DropDuplicateRowsDbf()`

### `merge_xbrl_metadata = MergeXbrlMetadata()`

### `reconcile_table_calculations = ReconcileTableCalculations()`

### `rename_columns_ferc1 = RenameColumnsFerc1(dbf=RenameColumns(), xbrl=RenameColumns(), instant_xbrl=RenameColumns(), duration_xbrl=RenameColumns())`

### `rename_dicts_xbrl`

Compile all of the XBRL rename dictionaries into an ordered list.

### `select_dbf_rows_by_category = SelectDbfRowsByCategory()`

### `unstack_balances_to_report_year_instant_xbrl = UnstackBalancesToReportYearInstantXbrl()`

### `wide_to_tidy = WideToTidySourceFerc1(dbf=WideToTidy(), xbrl=WideToTidy())`

### `wide_to_tidy_value_types`

Compile a list of all of the `value_types` from `wide_to_tidy`.

### `xbrl_factoid_name`

Access the column name of the `xbrl_factoid`.

## `GroupMetricChecks`

Bases: `TransformParams`

Input for checking calculations organized by group and test.

### `group_metric_tolerances = GroupMetricTolerances()`

### `groups_to_check = ['ungrouped', 'report_year', 'xbrl_factoid', 'utility_id_ferc1']`

### `is_close_tolerance = CalculationIsCloseTolerance()`

### `metrics_to_check = ['error_frequency', 'relative_error_magnitude', 'null_calculated_value_frequency', 'null_reported_value_frequency']`

### `grouped_tol_ge_ungrouped_tol()`

Grouped tolerance should always be greater than or equal to ungrouped.

## `GroupMetricTolerances`

Bases: `TransformParams`

Data quality expectations related to FERC 1 calculations.

We are doing a lot of comparisons between calculated and reported values to identify reporting errors in the data, errors in FERC's metadata, and bugs in our own code. This class provides a structure for encoding our expectations about the level of acceptable (or at least expected) errors, and allows us to pass them around.

In the future we might also want to specify much more granular expectations, pertaining to individual tables, years, utilities, or facts to ensure that we don't have low overall error rates, but a problem with the way the data or metadata is reported in a particular year. We could also define per-filing and per-table error tolerances to help us identify individual utilities that have e.g. used an outdated version of Form 1 when filing.

### `report_year = MetricTolerances(error_frequency=0.006, null_calculated_value_frequency=0.7)`

### `table_name = MetricTolerances(error_frequency=0.0005, relative_error_magnitude=0.001, null_calculated_value_frequency=0.5, null_reported_value_frequency=0.68)`

### `ungrouped = MetricTolerances(error_frequency=0.0005, relative_error_magnitude=0.015, null_calculated_value_frequency=0.5, null_reported_value_frequency=0.68)`

### `utility_id_ferc1 = MetricTolerances(error_frequency=0.038, null_calculated_value_frequency=1.0)`

### `xbrl_factoid = MetricTolerances(error_frequency=0.018, null_calculated_value_frequency=1.0)`

## `HydroelectricPlantsTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

A table transformer specific to the [`core_ferc1__yearly_hydroelectric_plants_sched406`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-hydroelectric-plants-sched406>) table.

### `table_id = TableIdFerc1.HYDROELECTRIC_PLANTS`

### `targeted_drop_duplicates(df)`

Targeted removal of known duplicate record.

There are two records in 2019 with a `utility_id_ferc1` of 200 and a `plant_name_ferc1` of "marmet". The records are nearly duplicates of eachother, except one have nulls in the capex columns. Surgically remove the record with the nulls.

### `transform_main(df)`

Standard transform\_main, bespoke remove duplicate record & remove `.` from project\_num column.

## `IdentificationCertificationTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for the [`core_ferc1__yearly_identification_certification`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-identification-certification>) table.

### `table_id = TableIdFerc1.IDENTIFICATION_CERTIFICATION`

### `drop_unused_original_columns_dbf(df)`

Remove one residual DBF specific column.

### `preprocess_xbrl(raw_xbrl_dfs)`

Pre-process XBRL inputs into one dataframe. Grab freshest data and concat by default.

### `source_table_primary_key(source_ferc1)`

Look up the pre-renaming source table primary key columns.

The identification table does not have spplmnt\_num or row\_number, which are part of the DBF primary key for every other DBF table.

### `transform_main(df)`

Standard transform\_main plus address normalization and string cleaning.

Transformations include phone number normalization, address parsing using usaddress, null normalization, and converting names and titles to title case.

## `IncomeStatementsTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for the [`core_ferc1__yearly_income_statements_sched114`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-income-statements-sched114>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.INCOME_STATEMENTS`

### `convert_xbrl_metadata_json_to_df(xbrl_metadata_json)`

Perform default xbrl metadata processing plus adding a new xbrl\_factoid.

Note: we should probably parameterize this and add it into the standard [`process_xbrl_metadata`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_xbrl_metadata>).

### `process_dbf(raw_dbf)`

Drop incorrect row numbers from f1\_incm\_stmnt\_2 before standard processing.

In 2003, two rows were added to the `f1_income_stmnt` dbf table, which bumped the starting `row_number` of `f1_incm_stmnt_2` from 25 to 27. A small handful of respondents seem to have not gotten the memo about this in 2003 and have information on these row numbers that shouldn't exist at all for this table.

This step necessitates the ability to know which source table each record actually comes from, which required adding a column (`sched_table_name`) in the extract step before these two dbf input tables were concatenated.

Right now we are just dropping these bad row numbers. Should we actually be bumping the whole respondent's row numbers - assuming they reported incorrectly for the whole table? See: [https://github.com/catalyst-cooperative/pudl/issues/471](<https://github.com/catalyst-cooperative/pudl/issues/471>)

### `transform_main(df)`

Drop duplicate records from f1\_income\_stmnt.

Because net\_utility\_operating\_income is reported on both page 1 and 2 of the form, it ends up introducing a bunch of duplicated records, so we need to drop one of them. Since the value is used in the calculations that are part of the second page, we'll drop it from the first page.

## `IsCloseTolerance`

Bases: `TransformParams`

Info for testing a particular check.

### `isclose_atol = 1e-08`

Absolute tolerance to use in [`np.isclose`](<https://numpy.org/doc/stable/reference/generated/numpy.isclose.html#numpy.isclose>) for determining equality.

### `isclose_rtol = 1e-05`

Relative tolerance to use in [`np.isclose`](<https://numpy.org/doc/stable/reference/generated/numpy.isclose.html#numpy.isclose>) for determining equality.

## `MergeXbrlMetadata`

Bases: `TransformParams`

Parameters for merging in XBRL metadata.

### `on = None`

Column name to merge on in [`merge_xbrl_metadata`](<#pudl.transform.ferc1.merge_xbrl_metadata>).

### `rename_columns = {}`

Dictionary to rename columns in the normalized metadata before merging.

This dictionary will be passed as [`pd.DataFrame.rename`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.rename.html#pandas.DataFrame.rename>) `columns` parameter.

## `MetricTolerances`

Bases: `TransformParams`

Tolerances for all data checks to be preformed within a grouped df.

### `absolute_error_magnitude = np.inf`

### `error_frequency = 0.01`

### `null_calculated_value_frequency = 0.7`

Fraction of records with non-null reported values and null calculated values.

### `null_reported_value_frequency = 1.0`

### `relative_error_magnitude = 0.2`

## `NullCalculatedValueFrequency`

Bases: `ErrorMetric`

Check the frequency of null calculated values.

### `apply_metric(df)`

Only apply metric to rows that contain calculated values.

### `metric(df)`

Fraction of non-null reported values that have null corresponding calculated values.

## `NullReportedValueFrequency`

Bases: `ErrorMetric`

Check the frequency of null reported values.

### `metric(df)`

Frequency with which the reported values are Null.

## `OperatingExpensesTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_operating_expenses_sched320`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-operating-expenses-sched320>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.OPERATING_EXPENSES`

### `convert_xbrl_metadata_json_to_df(xbrl_metadata_json)`

Default XBRL metadata processing and add a DBF-only xblr factoid.

Note: we should probably parameterize this and add it into the standard [`process_xbrl_metadata`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_xbrl_metadata>).

### `process_dbf(raw_dbf)`

Process DBF but drop a bad row that is flagged by drop\_duplicates.

### `targeted_drop_duplicates_dbf(raw_df)`

Drop incorrect duplicate from 2002.

In 2002, utility\_id\_ferc1\_dbf 96 reported two values for administrative\_and\_general\_operation\_expense. I found the correct value by looking at the prev\_yr\_amt value in 2003. This removes the incorrect row.

## `OperatingRevenuesTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_operating_revenues_sched300`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-operating-revenues-sched300>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.OPERATING_REVENUES`

### `deduplicate_xbrl_factoid_xbrl_metadata(tbl_meta)`

Transform the metadata to reflect the transformed data.

Employ the standard process for processing metadata. Then remove duplication on the basis of the `xbrl_factoid`. This table used [`wide_to_tidy`](<#pudl.transform.ferc1.wide_to_tidy>) with three separate value columns. Which results in one `xbrl_factoid` referencing three separate data columns. This method grabs only one piece of metadata for each renamed `xbrl_factoid`, preferring the calculated value or the factoid referencing the dollar columns.

In an ideal world, we would have multiple pieces of metadata information (like calculations and ferc account \#'s), for every single [`wide_to_tidy`](<#pudl.transform.ferc1.wide_to_tidy>) value column. We would probably want to employ that across the board - adding suffixes or something like that to stack the metadata in a similar fashion that we stack the data.

### `targeted_drop_duplicates(df)`

Drop one duplicate records from 2011, utility\_id\_ferc1 295.

### `transform_main(df)`

Add duplicate removal after standard transform\_main & assign utility type.

## `OtherRegulatoryAssetsTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_other_regulatory_assets_sched232`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-other-regulatory-assets-sched232>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.OTHER_REGULATORY_ASSETS`

### `process_xbrl(raw_xbrl_instant, raw_xbrl_duration)`

Add values to the axis columns from the totals tables, then standard.

The raw XBRL data for this table comes from two tables - one of which has an "axis" column - which is generally designated as a unique identifying field - that is a free-text field containing details about what type of asset the record pertains to. The second table is a "totals" table which based on the XBRL documentation is the total of the other regulatory assets. So we assign the value for the `other_regulatory_assets_axis` column as `totals`. These records are labeled as `totals` instead of `total` because there are some records (\~3%) from the `other_regulatory_assets_account_182_3_232` table that are labeled as total and will break the pk expectations.

## `OtherRegulatoryLiabilitiesTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_other_regulatory_liabilities_sched278`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-other-regulatory-liabilities-sched278>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.OTHER_REGULATORY_LIABILITIES`

## `PlantInServiceTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

A transformer for the [`core_ferc1__yearly_plant_in_service_sched204`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-plant-in-service-sched204>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.PLANT_IN_SERVICE`

### `apply_sign_conventions(df)`

Adjust rows and column sign convention to enable aggregation by summing.

Columns have uniform sign conventions, which we have manually inferred from the original metadata. This can and probably should be done programmatically in the future. If not, we'll probably want to store the column\_weights as a parameter rather than hard-coding it in here.

### `deduplicate_xbrl_factoid_xbrl_metadata(tbl_meta)`

De-duplicate the XBLR metadata.

We deduplicate the metadata on the basis of the `xbrl_factoid` name. This table in particular has multiple `wide_to_tidy` `value_types` because there are multiple dollar columns embedded (it has both the standard start/end balances as well as modifications like transfers/retirements). In the XBRL metadata, each xbrl\_fact has its own set of metadata and possibly its own set of calculations. Which means that one `xbrl_factoid` for this table natively could have multiple calculations or other metadata.

For merging, we need the metadata to have one field per `xbrl_factoid`. Because we normally only use the start/end balance in calculations, when there are duplicate renamed `xbrl_factoid` s in our processed metadata, we are going to prefer the one that refers to the start/end balances. In an ideal world, we would be able to access this metadata based on both the `xbrl_factoid` and any column from `value_types` but that would require a larger change in architecture.

### `process_dbf(raw_dbf)`

Drop targeted duplicates in the DBF data so we can use FERC respondent ID.

### `process_xbrl_metadata(xbrl_metadata_converted, xbrl_calculations)`

Transform the metadata to reflect the transformed data.

We fill in some gaps in the metadata, e.g. for FERC accounts that have been split across multiple rows, or combined without being calculated. We also need to rename the XBRL metadata categories to conform to the same naming convention that we are using in the data itself (since FERC doesn't quite follow their own naming conventions...). We use the same rename dictionary, but as an argument to [`pd.Series.replace`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.Series.replace.html#pandas.Series.replace>) instead of [`pd.DataFrame.rename`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.rename.html#pandas.DataFrame.rename>).

### `targeted_drop_duplicates_dbf(df)`

Drop bad duplicate records from a specific utility in 2018.

This is a very specific fix, meant to get rid of a particular observed set of duplicate records: FERC Respondent ID 187 in 2018 has two sets of plant in service records, one of which contains a bunch of null data.

This method is part of the DBF processing because we want to be able to hard-code a specific value of `utility_id_ferc1_dbf` and those IDs are no longer available later in the process. I think.

### `transform_main(df)`

The main table-specific transformations, affecting contents not structure.

Annotates and alters data based on information from the XBRL taxonomy metadata. Also assigns utility type, plant status & function for use in table explosions. Make all electric\_plant\_sold balances positive.

## `PumpedStoragePlantsTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_pumped_storage_plants_sched408`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-pumped-storage-plants-sched408>) table.

### `table_id = TableIdFerc1.PUMPED_STORAGE_PLANTS`

## `PurchasedPowerAndExchangesTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_purchased_power_and_exchanges_sched326`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-purchased-power-and-exchanges-sched326>).

This table has data about inter-utility power purchases into the PUDL DB. This includes how much electricity was purchased, how much it cost, and who it was purchased from. Unfortunately the field describing which other utility the power was being bought from is poorly standardized, making it difficult to correlate with other data. It will need to be categorized by hand or with some fuzzy matching eventually.

### `table_id = TableIdFerc1.PURCHASED_POWER_AND_EXCHANGES`

## `ReconcileTableCalculations`

Bases: `TransformParams`

Parameters for reconciling xbrl-metadata based calculations within a table.

### `column_to_check = None`

Name of data column to check.

This will typically be `dollar_value` or `ending_balance` column for the income statement and the balance sheet tables.

### `group_metric_checks = GroupMetricChecks()`

Fraction of calculated values which we allow not to match reported values.

### `subdimension_calculation_tolerance = 0.05`

Fraction of calculated subdimensions allowed not to match reported values.

### `subdimension_column = None`

Sub-dimension column name (e.g. utility type) to compare calculations against in [`reconcile_table_calculations`](<#pudl.transform.ferc1.reconcile_table_calculations>).

### `subdimension_merge_validation = 'one_to_many'`

For the subdimension calculations, how to merge validate when merging the data (left) onto the calculation components (right).

## `RelativeErrorMagnitude`

Bases: `ErrorMetric`

Check relative magnitude of errors in XBRL calculations.

### `metric(df)`

Calculate the magnitude of the errors relative to total reported value.

## `RenameColumnsFerc1`

Bases: `TransformParams`

Dictionaries for renaming either XBRL or DBF derived FERC 1 columns.

This is FERC 1 specific, because we need to store both DBF and XBRL rename dictionaries separately. Note that this parameter model does not have its own unique transform function. Like the generic [`pudl.transform.classes.RenameColumns`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/classes.html#pudl.transform.classes.RenameColumns>) it depends on the built in [`pandas.DataFrame.rename`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.rename.html#pandas.DataFrame.rename>) method, which is called with the values DBF or XBRL parameters depending on the context.

Potential parameters validations that could be implemented

- Validate that all keys appear in the original dbf/xbrl sources. This has to be true, but right now we don't have stored metadata enumerating all of the columns that exist in the raw data, so we don't have anything to check against. Implement once when we have schemas defined for after the extract step.
- Validate all values appear in PUDL tables, and all expected PUDL names are mapped. Actually we can't require that the rename values appear in the PUDL tables, because there will be cases in which the original column gets dropped or modified, e.g. in the case of unit conversions with a column rename.

### `dbf = RenameColumns()`

### `duration_xbrl = RenameColumns()`

### `instant_xbrl = RenameColumns()`

### `rename_dicts_xbrl`

Compile all of the XBRL rename dictionaries into an ordered list.

### `xbrl = RenameColumns()`

## `RetainedEarningsTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_retained_earnings_sched118`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-retained-earnings-sched118>) table.

### `current_year_types = {'unappropriated_undistributed_subsidiary_earnings', 'unappropriated_retained_earnings'}`

### `has_unique_record_ids = False`

### `previous_year_types = {'unappropriated_undistributed_subsidiary_earnings_previous_year', 'unappropriated_retained_earnings_previous_year'}`

### `table_id = TableIdFerc1.RETAINED_EARNINGS`

### `add_previous_year_factoid(df)`

Create `*_previous_year` factoids for XBRL data.

XBRL doesn't include the previous year's data, but DBF does - so we try to check that year X's `*_current_year` factoid has the same value as year X+1's `*_previous_year` factoid.

To do this, we need to add some `*_previous_year` factoids to the XBRL data.

### `check_double_year_earnings_types(df)`

Check previous year/current year factoids for consistency.

The terminology can be very confusing - here are the expectations:

1. "inter year consistency": earlier year's "current starting/end balance" == later year's "previous starting/end balance"
2. "intra year consistency": each year's "previous ending balance" == "current starting balance"

### `convert_xbrl_metadata_json_to_df(xbrl_metadata_json)`

Transform the metadata to reflect the transformed data.

Beyond the standard [`Ferc1AbstractTableTransformer.process_xbrl_metadata`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_xbrl_metadata>) processing, add FERC account values for a few known values.

### `deduplicate_xbrl_factoid_xbrl_metadata(tbl_meta)`

Deduplicate the xbrl\_metadata based on the `xbrl_factoid`.

The metadata relating to dollar\_value column *generally* had the same name as the renamed xbrl\_factoid. we'll double check that we a) didn't remove too many factoid's by doing this AND that we have a fully deduped output below. In an ideal world, we would have multiple pieces of metadata information (like calculations and ferc account \#'s), for every single [`wide_to_tidy`](<#pudl.transform.ferc1.wide_to_tidy>) value column.

Note: This is **almost** the same as the method for [`core_ferc1__yearly_operating_revenues_sched300`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-operating-revenues-sched300>). If we wanted to lean into this version of deduplication more generally this might be a fine way start to an abstraction, but ideally we wouldn't need to dedupe this at all and instead enable metadata for every value column from [`wide_to_tidy`](<#pudl.transform.ferc1.wide_to_tidy>).

### `process_dbf(raw_dbf)`

Preform generic [`process_dbf`](<#pudl.transform.ferc1.RetainedEarningsTableTransformer.process_dbf>), plus deal with duplicates.

Along with the standard processing in [`Ferc1AbstractTableTransformer.process_dbf`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_dbf>), this method runs: \* [`targeted_drop_duplicates_dbf`](<#pudl.transform.ferc1.RetainedEarningsTableTransformer.targeted_drop_duplicates_dbf>) \* [`reconcile_double_year_earnings_types_dbf`](<#pudl.transform.ferc1.RetainedEarningsTableTransformer.reconcile_double_year_earnings_types_dbf>)

### `reconcile_double_year_earnings_types_dbf(df)`

Reconcile current and past year data reported in 1 report\_year.

The DBF table includes two different earnings types that have: "Beginning of Period" and "End of Period" rows. But the table has both an amount column that corresponds to a balance and a starting balance column. For these two earnings types, this means that there is in effect two years of data in this table for each report year: a starting and ending balance for the pervious year and a starting and ending balance for the current year. The ending balance for the previous year should be the same as the starting balance for the current year.

We need to keep both pieces of data in order to calculate `ending_balances`, so we want to check these assumptions, extract as much information from these two years of data, and keep both records for each of these two earnings types for each utility.

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | There are a very small number of instances in which the ending balance from the previous year does not match the starting balance from the current year. The % of these non-matching instances should be less than 2% of the records with these date duplicative earnings types. |

### `targeted_drop_duplicates_dbf(df)`

Drop duplicates with truly duplicate data.

There are instances of utilities that reported multiple values for several earnings types for a specific year (utility\_id\_ferc1 68 in 1998 & utility\_id\_ferc1 296 in 2015). We are taking the largest value reported and dropping the rest. There very well could be a better strategy here, but there are only 25 records that have this problem, so we've going with this.

### `transform_end(df)`

Check `_previous_year` factoids for consistency after the transformation is done.

### `transform_main(df)`

Add `_previous_year` factoids after standard transform\_main.

Add `_previous_year` factoids for `unappropriated_retained_earnings` and `unappropriated_undistributed_subsidiary_earnings` after standard transform\_main. This should only affect XBRL data, but we do it after merging to enable access to DBF data to fill this in as well.

## `SalesByRateSchedulesTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transform class for [`core_ferc1__yearly_sales_by_rate_schedules_sched304`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-sales-by-rate-schedules-sched304>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.SALES_BY_RATE_SCHEDULES`

### `add_axis_to_total_table_rows(df)`

Add total to the axis column for rows from the total table.

Because we're adding the sales\_of\_electricity\_by\_rate\_schedules\_account\_totals\_304 table into the mix, we have a bunch of total values that get mixed in with all the \_billed columns from the individual tables. If left alone, these totals aren't labeled in any way because they don't have the same \_axis columns explaining what each of the values are. In order to distinguish them from the rest of the sub-total data we use this function to create an \_axis value for them noting that they are totals.

It's worth noting that there are also some total values in there already. Those would be hard to clean. The idea is that if you want the actual totals, don't try and sum the sub-components, look at the actual labeled total rows.

This function relies on the `sched_table_name` column, so it must be called before that gets dropped.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | The sales table with a `sched_table_name` column. | *required* |

### `process_xbrl(raw_xbrl_instant, raw_xbrl_duration)`

Rename columns before running wide\_to\_tidy.

## `SelectDbfRowsByCategory`

Bases: `TransformParams`

Parameters for [`select_dbf_rows_by_category`](<#pudl.transform.ferc1.select_dbf_rows_by_category>).

### `additional_categories = []`

List of additional categories to select by.

If `select_by_xbrl_categories` is `True`, these categories will be added to the XBRL categories and both will be used to select rows from the DBF data. If `select_by_xbrl_categories` is `False`, only the "additional" categories will be the used to select rows from the DBF data.

### `column_name = None`

The column name containing categories to select by.

### `len_expected_categories_to_drop = 0`

Number of categories that are expected to be dropped from the DBF data.

This is here to ensure no unexpected manipulations to the categories have occurred. A warning will be flagged if this number is different than the number of categories that are being dropped.

### `select_by_xbrl_categories = False`

Boolean flag to indicate whether or not to use the categories in the XBRL table.

If True, [`select_dbf_rows_by_category`](<#pudl.transform.ferc1.select_dbf_rows_by_category>) will find the list of categories that exist in the passed in `processed_xbrl` to select by.

## `SmallPlantsTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

A table transformer specific to the [`core_ferc1__yearly_small_plants_sched410`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-small-plants-sched410>) table.

### `table_id = TableIdFerc1.SMALL_PLANTS`

### `_find_note_clumps(group)`

Find groups of rows likely to be notes.

Once the [`_find_possible_header_or_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._find_possible_header_or_note_rows>) function identifies rows that are either headers or notes, we must determine which one they are. As described in the [`_label_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_note_rows>) function, notes rows are usually adjacent rows with no content.

This function itentifies instances of two or more adjacent rows where `possible_header_or_note` = True. It takes individual utility-year groups as a parameter as opposed to the entire dataset because adjacent rows are only meaningful if they are from the same reporting entity in the same year. If we were to run this on the whole dataframe, we would see "note clumps" that are actually notes from the end of one utility's report and headers from the beginning of another. For this reason, we run this function from within the [`_label_note_rows_group`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_note_rows_group>) function.

The output of this function is not a modified version of the original utility-year group, rather, it is a DataFrame containing information about the nature of the `possible_header_or_note` = True rows that is used to determine if that row is a note or not. It also returns the original utility-year-group as groupby objects separated by each time `possible_header_or_note` changes from True to False or vice versa.

If you pass in the following df:

| plant\_name\_ferc1 | possible\_header\_or\_note |
| --- | --- |
| HYDRO: | True |
| rainbow falls (b) | False |
| cadyville (a) | False |
| keuka (c) | False |
| (a) project [\#2738](<https://github.com/catalyst-cooperative/pudl/issues/2738> "GitHub Issue: catalyst-cooperative/pudl #2738") | True |
| (b) project [\#2835](<https://github.com/catalyst-cooperative/pudl/issues/2835> "GitHub Issue: catalyst-cooperative/pudl #2835") | True |
| (c) project [\#2852](<https://github.com/catalyst-cooperative/pudl/issues/2852> "GitHub Issue: catalyst-cooperative/pudl #2852") | True |

You will get the following output (in addition to the groupby objects for each clump):

| header\_or\_note | rows\_per\_clump |
| --- | --- |
| True | 1 |
| False | 3 |
| True | 3 |

This shows each clump of adjacent records where `possible_header_or_note` is True or False and how many records are in each clump.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `group` | `DataFrame` | A utility-year grouping of the concatenated FERC XBRL and DBF tables. This table must have been run through the [`_find_possible_header_or_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._find_possible_header_or_note_rows>) function and contain the column `possible_header_or_note`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `tuple[DataFrameGroupBy, DataFrame]` | A tuple containing groupby objects for each of the note and non-note clumps and a DataFrame indicating the number of rows in each note or non-note clump. |

### `_find_possible_header_or_note_rows(df)`

Find and label rows that might be headers or notes.

Called by the coordinating function [`label_row_types`](<#pudl.transform.ferc1.SmallPlantsTableTransformer.label_row_types>).

This function creates a column called `possible_header_or_note` that is either True or False depending on whether a group of columns are all NA. Rows labeled as True will be further scrutinized in the [`_label_header_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_header_rows>) and [`_label_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_note_rows>) functions to determine whether they are actually headers or notes.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same input DataFrame but with a new column called `possible_header_or_note` that flags rows that might contain useful header or note information. |

### `_label_header_rows(df)`

Label header rows by adding `header` to `row_type` column.

Called by the coordinating function [`label_row_types`](<#pudl.transform.ferc1.SmallPlantsTableTransformer.label_row_types>).

Once possible header or notes rows have been identified via the [`_find_possible_header_or_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._find_possible_header_or_note_rows>) function, this function sorts out which ones are headers. It does this by identifying a list of strings that, when found in the `plant_name_ferc1` column, indicate that the row is or is not a header.

Sometimes this function identifies a header that is actually a note. For this reason, it's important that the function be called before [`_label_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_note_rows>) so that the bad header values get overridden by the `note` designation.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data that has been run through the [`_find_possible_header_or_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._find_possible_header_or_note_rows>) function and contains the column `possible_header_or_note`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same input DataFrame but with likely headers rows containing the string `header` in the `row_type` column. |

### `_label_note_rows(df)`

Wrapper for [`_label_note_rows_group`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_note_rows_group>).

The small plants table has lots of note rows that contain useful information. Unfortunately, the notes are in their own row rather than their own column! This means that useful information pertaining to plant rows is floating around as a junk row with no other information except the note in the `plant_name_ferc1` field. Luckily, the data are reported just like they would be on paper. I.e., The headers are at the top, and the notes are at the bottom. See the table in [`label_row_types`](<#pudl.transform.ferc1.SmallPlantsTableTransformer.label_row_types>) for more detail. This function labels note rows.

Note rows are determined by row location within a given report, so we must break the data into reporting units (utility and year) and then apply note-finding methodology defined in [`_label_note_rows_group`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_note_rows_group>) to each group.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data that has been run through the [`_find_possible_header_or_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._find_possible_header_or_note_rows>) function and contains the column `possible_header_or_note`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same input DataFrame but with likely note rows containing the string `note` in the `row_type` column. |

### `_label_note_rows_group(util_year_group)`

Label note rows by adding `note` to `row_type` column.

Called within the wrapper function [`_label_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_note_rows>)

This function breaks the data down by reporting unit (utility and year) and determines whether a `possible_header_note` = True row is a note based on two criteria:

- Clumps of 2 or more adjacent rows where `possible_header_or_note` is True.
- Instances where the last row in a utility-year group has `possible_header_or_note` as True.

There are a couple of important exceptions that this function also addresses. Utilities often have multiple headers in a single utility-year grouping. You might see something like: `pd.Series([header, plant1, plant2, note, header, plant3, plant4])`. In this case, a note clump is actually comprised of a note followed by a header. This function will not override the header as a note. Unfortunately, there is always the possibility that a header row is followed by a plant that had no values reported. This would look like, and therefore be categorized as a note clump. I haven't built a work around, but hopefully there aren't very many of these.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `util_year_group` | `DataFrame` | A DataFrame containing a single year and utility. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same input but with likely note rows containing the string `note` in the `row_type` column. |

### `_label_total_rows(df)`

Label total rows by adding `total` to `row_type` column.

Called within the wrapper function [`_label_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_note_rows>)

For the most part, when `plant_name_ferc1` contains the string `total`, the values therein are duplicates of what is already reported, i.e.: a total value. However, there are some cases where that's not true. For example, the phrase `amounts are for the total` appears when chunks of plants (usually but not always wind) are reported together. It's a total, but it's not double counting which is the reason for the `total` flag.

Similar to [`_label_header_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_header_rows>), it's important that this be called before [`_label_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_note_rows>) in [`label_row_types`](<#pudl.transform.ferc1.SmallPlantsTableTransformer.label_row_types>) so that not clumps can override certain non-totals that are mistakenly labeled as such.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same input DataFrame but with likely total rows containing the string `total` in the `row_type` column. |

### `associate_notes_with_values(df)`

Use footnote indicators to map notes and FERC licenses to plant rows.

There are many utilities that report a bunch of mostly empty note rows at the bottom of their yearly entry. These notes often pertain to specific plant rows above. Sometimes the notes and their respective plant rows are linked by a common footnote indicator such as (a) or (1) etc.

This function takes this:

| plant\_name\_ferc1 | row\_type | license\_id\_ferc1 |
| --- | --- | --- |
| HYDRO: | header | NA |
| rainbow falls (b) | NA | NA |
| cadyville (a) | NA | NA |
| keuka (c) | NA | NA |
| total plants | total | NA |
| (a) project [\#2738](<https://github.com/catalyst-cooperative/pudl/issues/2738> "GitHub Issue: catalyst-cooperative/pudl #2738") | note | 2738 |
| (b) project [\#2835](<https://github.com/catalyst-cooperative/pudl/issues/2835> "GitHub Issue: catalyst-cooperative/pudl #2835") | note | 2738 |
| (c) project [\#2852](<https://github.com/catalyst-cooperative/pudl/issues/2852> "GitHub Issue: catalyst-cooperative/pudl #2852") | note | 2738 |

Finds the note rows with footnote indicators, maps the content from the note row into a new note column that's associated with the value row, and maps any FERC license extracted from this note column to the `license_id_ferc1` column in the value row.

| plant\_name\_ferc1 | row\_type | notes | license\_id\_ferc1 |
| --- | --- | --- | --- |
| HYDRO: | header | NA | NA |
| rainbow falls (b) | NA | (b) project [\#2835](<https://github.com/catalyst-cooperative/pudl/issues/2835> "GitHub Issue: catalyst-cooperative/pudl #2835") | 2835 |
| cadyville (a) | NA | (a) project [\#2738](<https://github.com/catalyst-cooperative/pudl/issues/2738> "GitHub Issue: catalyst-cooperative/pudl #2738") | 2738 |
| keuka (c) | NA | (c) project [\#2852](<https://github.com/catalyst-cooperative/pudl/issues/2852> "GitHub Issue: catalyst-cooperative/pudl #2852") | 2752 |
| total plants | total | NA | NA |
| (a) project [\#2738](<https://github.com/catalyst-cooperative/pudl/issues/2738> "GitHub Issue: catalyst-cooperative/pudl #2738") | note | NA | 2738 |
| (b) project [\#2835](<https://github.com/catalyst-cooperative/pudl/issues/2835> "GitHub Issue: catalyst-cooperative/pudl #2835") | note | NA | 2835 |
| (c) project [\#2852](<https://github.com/catalyst-cooperative/pudl/issues/2852> "GitHub Issue: catalyst-cooperative/pudl #2852") | note | NA | 2752 |

(Header and note rows are removed later).

NOTE: Note rows that don't have a footnote indicator or note rows with a footnote indicator that don't have a corresponding plant row with the same indicator are not captured. They will ultimately get removed and their content will not be preserved.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data that has been run through [`label_row_types`](<#pudl.transform.ferc1.SmallPlantsTableTransformer.label_row_types>) and contains the column `row_type`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same input DataFrame but with a column called `notes` that contains notes, reported below, in the same row as the plant values they pertain to. Also, any further additions to the `license_id_ferc1` field as extracted from these newly associated notes. |

### `extract_ferc1_license(df)`

Extract FERC license number from `plant_name_ferc1`.

Many FERC license numbers are embedded in the `plant_name_ferc1` column, but not all numbers in the `plant_name_ferc1` column are FERC licenses. Some are dates, dollar amounts, page numbers, or numbers of wind turbines. This function extracts valid FERC license numbers and puts them in a new column called `license_id_ferc1`.

Potential FERC license numbers are valid when:

- Two or more integers were found.
- The found integers were accompanied by key phrases such as: `["license", "no.", "ferc", "project"]`.
- The accompanying name does not contain phrases such as: `["page", "pg", "$",  "wind", "units"]`.
- The found integers don't fall don't fall within the range of a valid year, defined as: 1900-2050.
- The plant record is categorized as `hydro` or not categorized via the `plant_type` and `fuel_type` columns.

This function also fills `other` fuel types with `hydro` for all plants with valid FERC licenses because only hydro plants have FERC licenses.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same input DataFrame but with a new column called `license_id_ferc1` that contains FERC 1 license information extracted from `plant_name_ferc1`. |

### `label_row_types(df)`

Coordinate labeling of `row_types` as headers, notes, or totals.

The small plants table is more like a digitized PDF than an actual data table. The rows contain all sorts of information in addition to what the columns might suggest. For instance, there are header rows, note rows, and total rows that contain useful information, but cause confusion in their current state, mixed in with the rest of the data.

Here's an example of what you might find in the small plants table:

| plant\_name\_ferc1 | plant\_type | capacity\_mw |
| --- | --- | --- |
| HYDRO: | NA | NA |
| rainbow falls (b) | NA | 30 |
| cadyville (a) | NA | 100 |
| keuka (c) | NA | 80 |
| total plants | NA | 310 |
| (a) project [\#2738](<https://github.com/catalyst-cooperative/pudl/issues/2738> "GitHub Issue: catalyst-cooperative/pudl #2738") | NA | NA |
| (b) project [\#2835](<https://github.com/catalyst-cooperative/pudl/issues/2835> "GitHub Issue: catalyst-cooperative/pudl #2835") | NA | NA |
| (c) project [\#2852](<https://github.com/catalyst-cooperative/pudl/issues/2852> "GitHub Issue: catalyst-cooperative/pudl #2852") | NA | NA |

Notice how misleading it is to have all this information in one column. The goal of this function is to coordinate labeling functions so that we can identify which rows contain specific plant information and which rows are headers, notes, or totals.

Once labeled, other functions can either remove rows that might cause double counting, extract useful plant or fuel type information from headers, and extract useful context or license id information from notes.

Coordinates [`_label_header_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_header_rows>), [`_label_total_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_total_rows>), [`_label_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_note_rows>).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data that has been run through the [`_find_possible_header_or_note_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._find_possible_header_or_note_rows>) function and contains the column `possible_header_or_note`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same input DataFrame but with a column called `row_type` containing the strings `header`, `note`, `total`, or NA to indicate what type of row it is. |

### `map_header_fuel_and_plant_types(df)`

Fill `pd.NA` and `other` plant and fuel types with cleaned headers.

[`prep_header_fuel_and_plant_types`](<#pudl.transform.ferc1.SmallPlantsTableTransformer.prep_header_fuel_and_plant_types>) extracted and forward filled the header values; [`pudl.transform.classes.categorize_strings`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/classes.html#pudl.transform.classes.categorize_strings>) cleaned them according to both the fuel and plant type parameters. This function combines the `fuel_type_from_header` with `fuel_type` and `plant_type_from_header` with `plant_type` when the reported, cleaned values are `pd.NA` or `other`.

To understand more about why these steps are necessary read the docstrings for [`prep_header_fuel_and_plant_types`](<#pudl.transform.ferc1.SmallPlantsTableTransformer.prep_header_fuel_and_plant_types>).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data that has been run through [`prep_header_fuel_and_plant_types`](<#pudl.transform.ferc1.SmallPlantsTableTransformer.prep_header_fuel_and_plant_types>) and contains the columns `fuel_type_from_header` and `plant_type_from_header`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same input DataFrame but with rows with `pd.NA` or `other` in the `fuel_type` and `plant_type` columns filled in with the respective values from `fuel_type_from_header` and `plant_type_from_header` when available. `fuel_type_from_header` and `plant_type_from_header` columns removed. |

### `map_plant_name_fuel_types(df)`

Supplement `fuel_type` with information in `plant_name_ferc1`.

Sometimes fuel type is embedded in a plant name (not just headers). In this case we can identify that what that fuel is from the name and fill in empty `fuel_type` values. Right now, this only works for hydro plants because the rest are complicated and have a slew of exceptions. This could probably be applied to the `plant_type` column in the future too.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same input DataFrame but with rows with `other` in the `fuel_type` column filled in notable fuel types extracted from the the `plant_name_ferc1` column. |

### `prep_header_fuel_and_plant_types(df, show_unmapped_headers=False)`

Forward fill header rows to prep for fuel and plant type extraction.

The headers we've identified in [`_label_header_rows`](<#pudl.transform.ferc1.SmallPlantsTableTransformer._label_header_rows>) can be used to supplement the values in the `plant_type` and `fuel_type` columns.

This function groups the data by utility, year, and header; extracts the header into a new column; and forward fills the headers so that each record in the header group is associated with that header. Because the headers map to different fuel types and plant types (ex: `solar pv` maps to fuel type `solar` and plant type `photovoltaic`), the new forward-filled header column is duplicated and called `fuel_type_from_header` and `plant_type_from_header`. In [`map_header_fuel_and_plant_types`](<#pudl.transform.ferc1.SmallPlantsTableTransformer.map_header_fuel_and_plant_types>), these columns will be mapped to their respective fuel and plant types, used to fill in blank values in the `plant_type` and `fuel_type`, and then eventually removed.

Why separate the prep step from the map step?

We trust the values originally reported in the `fuel_type` and `plant_type` columns more than the extracted and forward filled header values, so we only want to replace `fuel_type` and `plant_type` values that are labeled as `pd.NA` or `other`. The values reported to those columns are extremely messy and must be cleaned via [`pudl.transform.classes.categorize_strings`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/classes.html#pudl.transform.classes.categorize_strings>) in order for us to know which are truly `pd.NA` or `other`. Because we also use [`pudl.transform.classes.categorize_strings`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/classes.html#pudl.transform.classes.categorize_strings>) to map the headers to fuel and plant types, it makes sense to clean all four columns at once and then combine them.

Here's a look at what this function does. It starts with the following table:

| plant\_name\_ferc1 | plant\_type | fuel\_type | row\_type |
| --- | --- | --- | --- |
| HYDRO: | NA | NA | header |
| rainbow falls (b) | NA | NA | NA |
| cadyville (a) | NA | NA | NA |
| keuka (c) | NA | NA | NA |
| Wind Turbines: | NA | NA | header |
| sunny grove | NA | NA | NA |
| green park wind | NA | wind | NA |

And ends with this:

| plant\_name\_ferc1 | plant \_type | fuel \_type | plant\_type \_from\_header | fuel\_type \_from\_header |
| --- | --- | --- | --- | --- |
| HYDRO: | NA | NA | HYDRO: | HYDRO: |
| rainbow falls (b) | NA | NA | HYDRO: | HYDRO: |
| cadyville (a) | NA | NA | HYDRO: | HYDRO: |
| keuka (c) | NA | NA | HYDRO: | HYDRO: |
| Wind Turbines: | NA | NA | Wind Turbines: | Wind Turbines: |
| sunny grove | NA | NA | Wind Turbines: | Wind Turbines: |
| green park wind | NA | wind | Wind Turbines: | Wind Turbines: |

NOTE: If a utility's `plant_name_ferc1` values look like this: `["STEAM", "coal_plant1", "coal_plant2", "wind_turbine1"]`, then this algorithm will think that last wind turbine is a steam plant. Luckily, when a utility embeds headers in the data it usually includes them for all plant types: `["STEAM", "coal_plant1", "coal_plant2", "WIND", "wind_turbine"]`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data that has been run through [`label_row_types`](<#pudl.transform.ferc1.SmallPlantsTableTransformer.label_row_types>) and contains the columns `row_type`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same input DataFrame but with new columns `plant_type_from_header` and `fuel_type_from_header` that forward fill the values in the header rows by utility, year, and header group. |

### `process_xbrl(raw_xbrl_instant, raw_xbrl_duration)`

Process the XBRL data, then restore the order of the rows in each filing.

The header, note and total rows, and the multi-row plant records, of this table are identified by their position in the filing. See [`sort_xbrl_rows_by_order_number`](<#pudl.transform.ferc1.sort_xbrl_rows_by_order_number>).

### `remove_messy_plant_name_duplicates(df)`

Remove a small number of duplicate records from messy plant names.

The record ID takes the messy plant name and cleans it up ever so slightly w/ enforce\_snake\_case. but there are instances of almost identical plant names but with extra whitespace and such. Because the name is core to the factoid, these don't get filtered out with filter\_for\_freshest\_data\_xbrl. So we are going to drop these records that are exactly the same except for their messy plant names.

### `spot_fix_rows(df)`

Fix one-off row errors.

In 2004, utility\_id\_ferc1 251 reports clumps of units together. Each unit clump looks something like this: `intrepid wind farm (107 units @ 1.5 mw each)` and is followed by a row that looks like this: `(amounts are for the total of all 107 units)`. For the most part, these rows are useless note rows. However, there is one instance where important values are reported in this note row rather than in the actual plant row above.

There are probably plenty of other spot fixes one could add here.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same input DataFrame but with some spot fixes corrected. |

### `transform_main(df)`

Table specific transforms for core\_ferc1\_\_yearly\_small\_plants\_sched410.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A single transformed table concatenating multiple years of cleaned data derived from the raw DBF and/or XBRL inputs. |

## `SourceFerc1`

Bases: `Enum`

Enumeration of allowed FERC 1 raw data sources.

### `DBF = 'dbf'`

### `XBRL = 'xbrl'`

## `SteamPlantsFuelTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

A table transformer specific to the [`core_ferc1__yearly_steam_plants_fuel_sched402`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-steam-plants-fuel-sched402>) table.

The [`core_ferc1__yearly_steam_plants_fuel_sched402`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-steam-plants-fuel-sched402>) table reports data about fuel consumed by large thermal power plants in the [`core_ferc1__yearly_steam_plants_sched402`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-steam-plants-sched402>) table. Each record in the steam table is typically associated with several records in the fuel table, with each fuel record reporting data for a particular type of fuel consumed by that plant over the course of a year. The fuel table presents several challenges.

The type of fuel, which is part of the primary key for the table, is a freeform string with hundreds of different nonstandard values. These strings are categorized manually and converted to `fuel_type_code_pudl`. Some values cannot be categorized and are set to `other`. In other string categorizations we set the unidentifiable values to NA, but in this table the fuel type is part of the primary key and primary keys cannot contain NA values.

This simplified categorization occasionally results in records with duplicate primary keys. In those cases the records are aggregated into a single record if they have the same apparent physical units. If the fuel units are different, only the first record is retained.

Several columns have unspecified, inconsistent, fuel-type specific units of measure associated with them. In order for records to be comparable and aggregatable, we have to infer and standardize these units.

In the raw FERC Form 1 data there is a `fuel_units` column which describes the units of fuel delivered or consumed. Most commonly this is short tons for solid fuels (coal), thousands of cubic feet (Mcf) for gaseous fuels, and barrels (bbl) for liquid fuels. However, the `fuel_units` column is also a freeform string with hundreds of nonstandard values which we have to manually categorize, and many of the values do not map directly to the most commonly used units for fuel quantities. E.g. some solid fuel quantities are reported in pounds, or thousands of pounds, not tons; some liquid fuels are reported in gallons or thousands of gallons, not barrels; and some gaseous fuels are reported in cubic feet not thousands of cubic feet.

Two additional columns report fuel price per unit of heat content and fuel heat content per physical unit of fuel. The units of those columns are not explicitly reported, vary by fuel, and are inconsistent within individual fuel types.

We adopt standardized units and attempt to convert all reported values in the fuel table into those units. For physical fuel units we adopt those that are used by the EIA: short tons (tons) for solid fuels, barrels (bbl) for liquid fuels, and thousands of cubic feet (mcf) for gaseous fuels. For heat content per (physical) unit of fuel, we use millions of British thermal units (mmbtu). All fuel prices are converted to US dollars, while many are reported in cents.

Because the reported fuel price and heat content units are implicit, we have to infer them based on observed values. This is only possible because these quantities are ratios with well defined ranges of valid values. The common units that we observe and attempt to standardize include:

- coal: primarily BTU/pound, but also MMBTU/ton and MMBTU/pound.
- oil: primarily BTU/gallon.
- gas: reported in a mix of MMBTU/cubic foot, and MMBTU/thousand cubic feet.

### `table_id = TableIdFerc1.STEAM_PLANTS_FUEL`

### `aggregate_duplicate_fuel_types_xbrl(fuel_xbrl)`

Aggregate the fuel records having duplicate primary keys.

### `drop_invalid_rows(df, params=None)`

Drop invalid rows from the fuel table.

This method both drops rows in which all required data columns are null (using the inherited parameterized method) and then also drops those rows we believe represent plant totals. See [`SteamPlantsFuelTableTransformer.drop_total_rows`](<#pudl.transform.ferc1.SteamPlantsFuelTableTransformer.drop_total_rows>).

### `drop_total_rows(df)`

Drop rows that represent plant totals rather than individual fuels.

This is an imperfect, heuristic process. The rows we identify as probably representing totals rather than individual fuels:

- have zero or null values in all of their numerical data columns
- have no identifiable fuel type
- have no identifiable fuel units
- DO report a value for MMBTU / MWh (heat rate)

In the case of the core\_ferc1\_\_yearly\_steam\_plants\_fuel\_sched402 table, we drop any row where all the data columns are null AND there's a non-null value in the `fuel_mmbtu_per_mwh` column, as it typically indicates a "total" row for a plant. We also require a null value for the fuel\_units and an "other" value for the fuel type.

### `process_dbf(raw_dbf)`

Start with inherited method and do some fuel-specific processing.

We have to do most of the transformation before the DBF and XBRL data have been concatenated because the fuel type column is part of the primary key and it is extensively modified in the cleaning process.

### `process_xbrl(raw_xbrl_instant, raw_xbrl_duration)`

Special pre-concat treatment of the [`core_ferc1__yearly_steam_plants_fuel_sched402`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-steam-plants-fuel-sched402>) table.

We have to do most of the transformation before the DBF and XBRL data have been concatenated because the fuel type column is part of the primary key and it is extensively modified in the cleaning process. For the XBRL data, this means we can't create a record ID until that fuel type value is clean. In addition, the categorization of fuel types results in a number of duplicate fuel records which need to be aggregated.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_xbrl_instant` | `DataFrame` | Freshly extracted XBRL instant fact table. | *required* |
| `raw_xbrl_duration` | `DataFrame` | Freshly extracted XBRL duration fact table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Almost fully transformed XBRL data table, with instant and duration facts merged together. |

### `standardize_physical_fuel_units(df)`

Convert reported fuel quantities to standard units depending on fuel type.

Use the categorized fuel type and reported fuel units to convert all fuel quantities to the following standard units, depending on whether the fuel is a solid, liquid, or gas. When a single fuel reports its quantity in fundamentally different units, convert based on typical values. E.g. 19.85 MMBTU per ton of coal, 1.037 Mcf per MMBTU of natural gas, 7.46 barrels per ton of oil.

- solid fuels (coal and waste): short tons \[ton\]
- liquid fuels (oil): barrels \[bbl\]
- gaseous fuels (gas): thousands of cubic feet \[mcf\]

Columns to which these physical units apply:

- fuel\_consumed\_units (tons, bbl, mcf)
- fuel\_cost\_per\_unit\_burned (usd/ton, usd/bbl, usd/mcf)
- fuel\_cost\_per\_unit\_delivered (usd/ton, usd/bbl, usd/mcf)

One remaining challenge in this standardization is that nuclear fuel is reported in both mass of Uranium and fuel heat content, and it's unclear if there's any reasonable typical conversion between these units, since available heat content depends on the degree of U235 enrichement, the type of reactor, and whether the fuel is just Uranium, or a mix of Uranium and Plutonium from decommissioned nuclear weapons. See:

[https://world-nuclear.org/information-library/facts-and-figures/heat-values-of-various-fuels.aspx](<https://world-nuclear.org/information-library/facts-and-figures/heat-values-of-various-fuels.aspx>)

### `to_numeric(df)`

Convert columns containing numeric strings to numeric types.

### `transform_main(df)`

Table specific transforms for core\_ferc1\_\_yearly\_steam\_plants\_fuel\_sched402.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Pre-processed, concatenated XBRL and DBF data. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A single transformed table concatenating multiple years of cleaned data derived from the raw DBF and/or XBRL inputs. |

## `SteamPlantsTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for the [`core_ferc1__yearly_steam_plants_sched402`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-steam-plants-sched402>) table.

### `table_id = TableIdFerc1.STEAM_PLANTS`

## `TableIdFerc1`

Bases: `Enum`

Enumeration of the allowed FERC 1 table IDs.

Hard coding this doesn't seem ideal. Somehow it should be either defined in the context of the Package, the Ferc1DataConfig, an etl\_group, or DataSource. All of the table transformers associated with a given data source should have a table\_id that's from that data source's subset of the database. Where should this really happen? Alternatively, the allowable values could be derived *from* the structure of the Package. But this works for now.

### `BALANCE_SHEET_ASSETS = 'core_ferc1__yearly_balance_sheet_assets_sched110'`

### `BALANCE_SHEET_LIABILITIES = 'core_ferc1__yearly_balance_sheet_liabilities_sched110'`

### `CASH_FLOWS = 'core_ferc1__yearly_cash_flows_sched120'`

### `DEPRECIATION_BY_FUNCTION = 'core_ferc1__yearly_depreciation_by_function_sched219'`

### `DEPRECIATION_CHANGES = 'core_ferc1__yearly_depreciation_changes_sched219'`

### `DEPRECIATION_FACTORS = 'core_ferc1__yearly_depreciation_factors_sched336'`

### `DEPRECIATION_SUMMARY = 'core_ferc1__yearly_depreciation_summary_sched336'`

### `ENERGY_DISPOSITIONS = 'core_ferc1__yearly_energy_dispositions_sched401'`

### `ENERGY_SOURCES = 'core_ferc1__yearly_energy_sources_sched401'`

### `HYDROELECTRIC_PLANTS = 'core_ferc1__yearly_hydroelectric_plants_sched406'`

### `IDENTIFICATION_CERTIFICATION = 'core_ferc1__yearly_identification_certification'`

### `INCOME_STATEMENTS = 'core_ferc1__yearly_income_statements_sched114'`

### `OPERATING_EXPENSES = 'core_ferc1__yearly_operating_expenses_sched320'`

### `OPERATING_REVENUES = 'core_ferc1__yearly_operating_revenues_sched300'`

### `OTHER_REGULATORY_ASSETS = 'core_ferc1__yearly_other_regulatory_assets_sched232'`

### `OTHER_REGULATORY_LIABILITIES = 'core_ferc1__yearly_other_regulatory_liabilities_sched278'`

### `PLANT_IN_SERVICE = 'core_ferc1__yearly_plant_in_service_sched204'`

### `PUMPED_STORAGE_PLANTS = 'core_ferc1__yearly_pumped_storage_plants_sched408'`

### `PURCHASED_POWER_AND_EXCHANGES = 'core_ferc1__yearly_purchased_power_and_exchanges_sched326'`

### `RETAINED_EARNINGS = 'core_ferc1__yearly_retained_earnings_sched118'`

### `SALES_BY_RATE_SCHEDULES = 'core_ferc1__yearly_sales_by_rate_schedules_sched304'`

### `SMALL_PLANTS = 'core_ferc1__yearly_small_plants_sched410'`

### `STEAM_PLANTS = 'core_ferc1__yearly_steam_plants_sched402'`

### `STEAM_PLANTS_FUEL = 'core_ferc1__yearly_steam_plants_fuel_sched402'`

### `TRANSMISSION_LINES = 'core_ferc1__yearly_transmission_lines_sched422'`

### `UTILITY_PLANT_SUMMARY = 'core_ferc1__yearly_utility_plant_summary_sched200'`

## `TransmissionLinesTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

A table transformer for the [`core_ferc1__yearly_transmission_lines_sched422`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-transmission-lines-sched422>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.TRANSMISSION_LINES`

### `transform_main(df)`

Do some string-to-numeric ninja moves.

## `UnstackBalancesToReportYearInstantXbrl`

Bases: `TransformParams`

Parameters for [`unstack_balances_to_report_year_instant_xbrl`](<#pudl.transform.ferc1.unstack_balances_to_report_year_instant_xbrl>).

### `unstack_balances_to_report_year = False`

If True unstack balances to a single year (the report year).

## `UtilityPlantSummaryTableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Transformer class for [`core_ferc1__yearly_utility_plant_summary_sched200`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-utility-plant-summary-sched200>) table.

### `has_unique_record_ids = False`

### `table_id = TableIdFerc1.UTILITY_PLANT_SUMMARY`

### `aggregated_xbrl_factoids(df)`

Aggregate xbrl\_factoids records for linking to [`core_ferc1__yearly_plant_in_service_sched204`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-plant-in-service-sched204>).

This table has two `xbrl_factoid` which can be linked via calculations to one `xbrl_factoid` in the [`core_ferc1__yearly_plant_in_service_sched204`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-plant-in-service-sched204>). Doing this 2:1 linkage would be fine in theory. But the [`core_ferc1__yearly_plant_in_service_sched204`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-plant-in-service-sched204>) is in most senses the table with the more details and of our desire to build tree-link relationships between factoids, we need to build a new factoid to link in a 1:1 manner between this table and the [`core_ferc1__yearly_plant_in_service_sched204`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-plant-in-service-sched204>).

We'll also add this factoid into the metadata via [`process_xbrl_metadata`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_xbrl_metadata>) and add the linking calculation via [`apply_xbrl_calculation_fixes`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.apply_xbrl_calculation_fixes>).

### `convert_xbrl_metadata_json_to_df(xbrl_metadata_json)`

Do the default metadata processing plus add a new factoid.

The new factoid corresponds to the aggregated factoid in [`aggregated_xbrl_factoids`](<#pudl.transform.ferc1.UtilityPlantSummaryTableTransformer.aggregated_xbrl_factoids>).

### `process_xbrl(raw_xbrl_instant, raw_xbrl_duration)`

Remove the end-of-previous-year instant data.

### `spot_fix_bad_signs(df)`

Spot fix depreciation\_utility\_plant\_in\_service records with bad signs.

### `transform_main(df)`

Default transforming, plus spot fixing and building aggregate xbrl\_factoid.

## `WideToTidy`

Bases: `TransformParams`

Parameters for converting a wide table to a tidy table with value types.

### `expected_drop_cols = 0`

The number of columns that are expected to be dropped.

[`wide_to_tidy`](<#pudl.transform.ferc1.wide_to_tidy>) will generate a regex pattern assuming the `value_types` are the column name's suffixes. If a column does not conform to that pattern, it will be filtered out. This is helpful for us to not include a bunch of columns from the input dataframe incorrectly included in the stacking process. We could enumerate every column that we want to drop, but this could be tedious and potentially error prone. But this does mean that if a column is incorrectly named - or barely missing the pattern, it will be dropped. This parameter enables us to lock the number of expected columns. If the dropped columns are a different number, an error will be raised.

### `idx_cols = None`

List of column names to treat as the table index.

### `stacked_column_name = None`

Name of column that will contain the stacked categories.

### `value_types = None`

List of names of value types that will end up being the column names.

Some of the FERC tables have multiple data types spread across many different categories. In the input dataframe given to [`wide_to_tidy`](<#pudl.transform.ferc1.wide_to_tidy>), the value types must be the suffixes of the column names. If the table does not natively have the pattern of "{to-be stacked category}\_{value\_type}", rename the columns using a `rename_columns.duration_xbrl`, `rename_columns.instant_xbrl` or `rename_columns.dbf` parameter which will be employed in [`Ferc1AbstractTableTransformer.process_duration_xbrl`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_duration_xbrl>), [`Ferc1AbstractTableTransformer.process_instant_xbrl`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_instant_xbrl>) or [`Ferc1AbstractTableTransformer.process_dbf`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_dbf>).

## `WideToTidySourceFerc1`

Bases: `TransformParams`

Parameters for converting either or both XBRL and DBF table from wide to tidy.

### `dbf = WideToTidy()`

### `value_types`

Compile a list of all of the `value_types` from `wide_to_tidy`.

### `xbrl = WideToTidy()`

## `_add_intra_table_calculation_dimensions(intra_table_calcs, table_dims, dim_cols)`

Add all observed subdimensions into the calculation components.

## `_calculation_components_subdimension_calculations(intra_table_calcs, table_dims, xbrl_metadata, dim_cols, table_name)`

Add total to subdimension calculations into calculation components.

## `_core_ferc1__calculation_metric_checks(**kwargs)`

Check calculation metrics for all transformed tables which have reconciled calcs.

## `_core_ferc1__table_dimensions(**kwargs)`

Build a table of values of dimensions observed in the transformed data tables.

Compile a dataframe indicating what distinct values are observed in the data for each dimension column in association with each unique combination of `table_name` and `xbrl_factoid`. E.g. for all factoids found in the [`core_ferc1__yearly_depreciation_by_function_sched219`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-by-function-sched219>) table, the only value observed for `utility_type` is `electric` and the values observed for `plant_status` include: `future`, `in_service`, `leased` and `total`.

We need to include the `xbrl_factoid` column because these dimensions can differ based on the `xbrl_factoid`. So we first rename all of the columns which contain the `xbrl_factoid` using [`table_to_xbrl_factoid_name`](<#pudl.transform.ferc1.table_to_xbrl_factoid_name>) rename dictionary. Then we concatenate all of the tables together and drop duplicates so we have unique instances of observed `table_name` and `xbrl_factoid` and the other dimension columns found in [`other_dimensions`](<#pudl.transform.ferc1.other_dimensions>).

## `_core_ferc1_xbrl__calculation_components(**kwargs)`

Create calculation-component table from table-level metadata.

## `_core_ferc1_xbrl__metadata(**kwargs)`

Build a table of all of the tables' XBRL metadata.

## `_core_ferc1_xbrl__metadata_json(raw_ferc1_xbrl__metadata_json)`

Generate cleaned json xbrl metadata.

For now, this adds a missing factoid via [`add_missing_factoid`](<#pudl.transform.ferc1.add_missing_factoid>) and runs [`add_source_tables_to_xbrl_metadata`](<#pudl.transform.ferc1.add_source_tables_to_xbrl_metadata>).

## `add_calculation_component_corrections(calc_components)`

Add records into the calculation components table.

All calculated records should have correction records. All total-to-subdimension calculations should also have correction records. For the core (non-subdimension) calculations, all calculation parents require a record with a correction child. For the total-to-subdimension calculations, we are assuming we can identify those calculations with the `is_total_to_subdimensions_calc` boolean column. All total-to-subdimension

All calculaitons will get a correction record in the calculation components table whether or not there is ever a correction record in the data.

## `add_columns_with_uniform_values(df, params)`

Add a column to a table with a single value.

## `add_corrections(calculated_df, value_col, is_close_tolerance, table_name, is_subdimension)`

Add corrections to discrepancies between reported & calculated values.

To isolate the sources of error, and ensure that all totals add up as expected in later phases of the transformation, we add correction records to the dataframe which compensate for any difference between the calculated and reported values. The `_correction` factoids that are added here have already been added to the calculation components during the metadata processing.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `calculated_df` | `DataFrame` | DataFrame containing the data to correct. Must already have `abs_diff` column that was added by [`check_calculation_metrics`](<#pudl.transform.ferc1.check_calculation_metrics>) | *required* |
| `value_col` | `str` | Label of the column whose values are being calculated. | *required* |
| `is_close_tolerance` | `IsCloseTolerance` | How close the calculated and reported values have to be for a record not to need a correction. | *required* |
| `table_name` | `str` | Name of the table whose data we are working with. For logging. | *required* |
| `is_subdimension` | `bool` | Indicator of whether or not the correction to add is a total to subdimension calculated value. | *required* |

## `add_missing_factoid(raw_ferc1_xbrl__metadata_json)`

Add one missing factoid from core\_ferc1\_\_yearly\_operating\_expenses\_sched320.

We are adding this here instead of within the table transform step because this factoid is a calculation component in its table. [`add_source_tables_to_xbrl_metadata`](<#pudl.transform.ferc1.add_source_tables_to_xbrl_metadata>) adds sources tables to all of the calculation components and because this factoid was missing from the metadata, it was not being assigned a source table which caused several downstream impacts.

## `add_source_tables_to_xbrl_metadata(raw_ferc1_xbrl__metadata_json)`

Add a `source_tables` field into metadata calculation components.

When a particular component of a calculation does not originate from the table in which the calculated field is being reported, label the source table.

## `align_row_numbers_dbf(df, params)`

Rename the xbrl\_factoid column after [`align_row_numbers_dbf`](<#pudl.transform.ferc1.align_row_numbers_dbf>).

## `assign_parent_dimensions(calc_components, table_dimensions, dimensions)`

Add dimensions to calculation parents.

We now add in parent-dimension values for all of the original calculation component records using the observed dimensions.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `calc_components` | `DataFrame` | a table of calculation component records which have had some manual calculation fixes applied. | *required* |
| `table_dimensions` | `DataFrame` | table with all observed values of [`other_dimensions`](<#pudl.transform.ferc1.other_dimensions>) for each `table_name` and `xbrl_factoid`. | *required* |
| `dimensions` | `list[str]` | list of dimension columns to check. | *required* |

## `assign_quarterly_data_to_yearly_dbf(df, params)`

Transfer 4th quarter reported data to the annual columns.

For some reason in the dbf data for this table reported all of the balance data as quarterly data between specific years. We already choose the end of the year in [`Ferc1AbstractTableTransformer.select_annual_rows_dbf`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.select_annual_rows_dbf>). This ensures that by this point, any quarterly data remaining in the input dataframe pertains to the 4th quarter.

## `calculate_values_from_components(calculation_components, data, calc_idx, value_col, calc_to_data_merge_validation='one_to_many')`

Apply calculations derived from XBRL metadata to reported XBRL data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `calculation_components` | `DataFrame` | Table defining the calculations, with each row defining a single component, including its weight. Groups of rows identified by `table_name_parent` and `xbrl_factoid_parent` indicate the values being calculated. | *required* |
| `data` | `DataFrame` | exploded FERC data to apply the calculations to. Primary key should be `report_year`, `utility_id_ferc1`, `table_name`, `xbrl_factoid`, and whatever additional dimensions are relevant to the data. | *required* |
| `calc_idx` | `list[str]` | primary key columns that uniquely identify a calculation component (not including the `_parent` columns). | *required* |
| `value_col` | `str` | label of the column in `data` that contains the values to apply the calculations to (typically `dollar_value` or `ending_balance`). | *required* |

## `check_calculation_metrics(calculated_df, group_metric_checks)`

Run the calculation metrics and determine if calculations are within tolerance.

## `check_calculation_metrics_by_group(calculated_df, group_metric_checks)`

Tabulate the results of the calculation checks by group.

Convert all of the groups' checks into a big df. This will have two indexes: first for the group name (group) and one for the groups values. the columns will include three for each test: the test metric that is the same name as the test (ex: error\_frequency), the tolerance for that group/test and a boolean indicating whether or not that metric failed to meet the tolerance.

## `check_for_calc_components_duplicates(calc_components, table_names_known_dupes, idx)`

Check for duplicates calculation records.

We need to remove the core\_ferc1\_\_yearly\_sales\_by\_rate\_schedules\_sched304 bc there are duplicate renamed factoids in that table (originally billed/unbilled).

## `combine_axis_columns_xbrl(df, params)`

Combine axis columns from squished XBRL tables into one column with no NAs.

Called in [`Ferc1AbstractTableTransformer.process_xbrl`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_xbrl>).

There are instances (ex: sales\_by\_rate\_schedule\_ferc1) where the DBF table is equal to several concatenated XBRL tables. Once these XBRL tables are combined, we need to deal with their axis columns.

We use the axis columns (the primary key for the raw XBRL tables) in the creation of `record_id`s for each of the rows. If each of the concatenated XBRL tables has the same axis column name then there's no need to fret. However, if the columns have slightly different names (ex: `residential_sales_axis` vs. `industrial_sales_axis`), we'll need to combine them. We combine them to get rid of NA values which aren't allowed in primary keys. Otherwise it would look like this:

```text
| residential_sales_axis | industrial_sales_axis |
| ---------------------- | --------------------- |
| value1                 | NA                    |
| value2                 | NA                    |
| NA                     | valueA                |
| NA                     | valueB                |
```

vs. this:

```text
| sales_axis |
| ---------- |
| value1     |
| value2     |
| valueA     |
| valueB     |
```

## `convert_pnynmndtnhnmns_to_years(dep_factors, life_col)`

Convert the XBRL-based PnYnMnDTnHnMnS time period into years.

FERC1's Taxonomy documents these fields as: Estimated average service life of utility plant, in 'PnYnMnDTnHnMnS' format, for example 'P4Y7M12D' represents a fact of four years, seven months, and 12 days.

As a format, its a fine standard despite not being a widely used format for duration of time. not super standard but is acceptable. but the DBF data is all reported - seemingly - in years.

## `create_ferc1_transform_assets()`

Create a list of transformed FERC Form 1 assets.

Returns:

| Type | Description |
| --- | --- |
| `list[AssetsDefinition]` | A list of AssetsDefinitions where each asset is a clean ferc form 1 table. |

## `drop_duplicate_rows_dbf(df, params, return_dupes_w_unique_data=False)`

Drop duplicate DBF rows if duplicates have identical data or one row has nulls.

There are several instances of the DBF data reporting the same value on multiple rows. This function checks to see if all of the duplicate values that have the same primary keys have reported the same data or have records with null data in any of the data columns while the other record has complete data. If the duplicates have no unique data, the duplicates are dropped with `keep="first"`. If any duplicates do not contain the same data or half null data, an assertion will be raised.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | DBF table containing PUDL primary key columns | *required* |
| `params` | `DropDuplicateRowsDbf` | an instance of [`DropDuplicateRowsDbf`](<#pudl.transform.ferc1.DropDuplicateRowsDbf>) | *required* |
| `return_dupes_w_unique_data` | `bool` | Boolean flag used for debugging only which returns the duplicates which contain actually unique data instead of raising assertion. Default is False. | `False` |

## `ferc1_transform_asset_factory(table_name, tfr_class, io_manager_key='parquet_io_manager', convert_dtypes=True, op_tags=None, name=None)`

Create an asset that pulls in raw ferc Form 1 assets and applies transformations.

This is a convenient way to create assets for tables that only depend on raw dbf, raw xbrl instant and duration tables and xbrl metadata.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_name` | `str` | The name of the table to create an asset for. Also used to look up the raw DBF/XBRL tables this asset depends on. | *required* |
| `tfr_class` | `Callable[..., Ferc1AbstractTableTransformer]` | A transformer class corresponding to the table\_name, or another callable that makes the transformer, such as a [`functools.partial`](<https://docs.python.org/3/library/functools.html#functools.partial>) of a class with some of its arguments set. It is called with the XBRL metadata of the table and the PUDL paths. | *required* |
| `io_manager_key` | `str \| None` | the dagster io\_manager key to use. None defaults to the fs\_io\_manager. | `'parquet_io_manager'` |
| `convert_dtypes` | `bool` | convert dtypes of transformed dataframes. | `True` |
| `name` | `str \| None` | Override for the produced asset's name. Defaults to `table_name`. Needed when creating a second, non-canonical asset (e.g. a generic transform used only to compile inputs for manual ID mapping) whose upstream dependencies match `table_name` but whose asset key must not collide with the real `table_name` asset. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `AssetsDefinition` | An asset for the clean table. |

## `fill_dbf_to_xbrl_map(df, dbf_years=None)`

Forward-fill missing years in the minimal, manually compiled DBF to XBRL mapping.

The relationship between a DBF row and XBRL column/fact/entity/whatever is mostly consistent from year to year. To minimize the amount of manual mapping work we have to do, we only map the years in which the relationship changes. In the end we do need a complete correspondence for all years though, and this function uses the minimal information we've compiled to fill in all the gaps, producing a complete mapping across all requested years.

One complication is that we need to explicitly indicate which DBF rows have headers in them (which don't exist in XBRL), to differentiate them from null values in the exhaustive index we create below. We set a `HEADER_ROW` sentinel value so we can distinguish between two different reasons that we might find NULL values in the `xbrl_factoid` field:

1. It's NULL because it's between two valid mapped values (the NULL was created in our filling of the time series) and should thus be filled in, or
2. It's NULL because it was a header row in the DBF data, which means it should NOT be filled in. Without the `HEADER_ROW` value, when a row number from year X becomes associated with a non-header row in year X+1 the ffill will keep right on filling, associating all of the new header rows with the value of `xbrl_factoid` that was associated with the old row number.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | A dataframe containing a DBF row to XBRL mapping for a single FERC 1 DBF table. | *required* |
| `dbf_years` | `list[int] \| None` | The list of years that should have their DBF row to XBRL mapping filled in. This defaults to all available years of DBF data for FERC 1. In general this parameter should only be set to a non-default value for testing purposes. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A complete mapping of DBF row number to XBRL columns for all years of data within a single FERC 1 DBF table. Has columns of `[report_year, row_number, xbrl_factoid]` |

## `get_data_cols_raw_xbrl(raw_xbrl_instant, raw_xbrl_duration)`

Get a list of all XBRL data columns appearing in a given XBRL table.

Returns:

| Type | Description |
| --- | --- |
| `list[str]` | A list of all the data columns found in the original XBRL DB that correspond to the given PUDL table. Includes columns from both the instant and duration tables but excludes structural columns that appear in all XBRL tables. |

## `get_ferc1_dbf_rows_to_map(ferc1_engine)`

Identify DBF rows that need to be mapped to XBRL columns.

Select all records in the `f1_row_lit_tbl` where the row literal associated with a given combination of table and row number is different from the preceding year. This is the smallest set of records which we can use to reproduce the whole table by expanding the time series to include all years, and forward filling the row literals.

## `infer_intra_factoid_totals(calc_components, meta_w_dims, table_dimensions, dimensions)`

Define dimension total calculations.

Some factoids are marked as a total along some dimension in the metadata, which means that they are the sum of all the non-total factoids along that dimension.

We match the parent factoids from the metadata to child factoids from the table\_dimensions. We treat "total" as a wildcard value.

We exclude child factoids that are themselves totals, because that would result in a double-count.

Here are a few examples:

Imagine a factoid with the following dimensions & values:

- utility types: "total", "gas", "electric";
- plant status: "total", "in\_service", "future"

Then the following parents would match/not-match:

- parent: "total", "in\_service"

  - child: "gas", "in\_service" WOULD match.
  - child: "electric", "in\_service" WOULD match.
  - child: "electric", "future" WOULD NOT match.
- parent: "total", "total"

  - child: "gas", "in\_service" WOULD match.
  - child: "electric", "future" WOULD match.

See the unit test in ferc1\_test.py for more details.

To be able to define these within-dimension calculations we also add dimension columns to all of the parent factoids in the table.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `calc_components` | `DataFrame` | a table of calculation component records which have had some manual calculation fixes applied. Passed through unmodified. | *required* |
| `meta_w_dims` | `DataFrame` | metadata table with the dimensions. | *required* |
| `table_dimensions` | `DataFrame` | table with all observed values of [`other_dimensions`](<#pudl.transform.ferc1.other_dimensions>) for each `table_name` and `xbrl_factoid`. | *required* |
| `dimensions` | `list[str]` | list of dimension columns to check. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | An table associating calculation components with the parents they will be aggregated into. The components and the parents are each identified by `table_name`, `xbrl_factoid`, and columns defining the additional dimensions (`utility_type`, `plant_status`, `plant_function`). The parent columns have a `_parent` suffix. |

## `make_xbrl_factoid_dimensions_explicit(df_w_xbrl_factoid, table_dimensions_ferc1, dimensions, parent=False)`

Fill in null dimensions w/ the values observed in [`_core_ferc1__table_dimensions`](<#pudl.transform.ferc1._core_ferc1__table_dimensions>).

In the raw XBRL metadata's calculations, there is an implicit assumption that calculated values are aggregated within categorical columns called Axes or dimensions, in addition to being grouped by date, utility, table, and fact. The dimensions and their values don't need to be specified explicitly in the calculation components because the same calculation is assumed to apply in all cases.

We have extended this calculation system to allow independent calculations to be specified for different values within a given dimension. For example, the [`core_ferc1__yearly_utility_plant_summary_sched200`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-utility-plant-summary-sched200>) table contains records with a variety of different `utility_type` values (gas, electric, etc.). For many combinations of fact and `utility_type`, no more detailed information about the source of the data is available, but for some, and only in the case of electric utilities, much more detail can be found in the [`core_ferc1__yearly_plant_in_service_sched204`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-plant-in-service-sched204>) table. In order to use this additional information when it is available, we sometimes explicitly specify different calculations for different values of additional dimension columns.

This function uses the observed associations between `table_name`, `xbrl_factoid` and the other dimension columns compiled by [`_core_ferc1__table_dimensions`](<#pudl.transform.ferc1._core_ferc1__table_dimensions>) to fill in missing (previously implied) dimension values in the calculation components table.

This is often a broadcast merge because many tables contain many values within these dimension columns, so it is expected that new calculation component table will have many more records than the input calculation components table.

Any dimension that was already specified in the calculation fixes will be left unchanged. If no value of a particular dimension has ever been observed in association with a given combination of `table_name` and `xbrl_factoid` it will remain null.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df_w_xbrl_factoid` | `DataFrame` | a table with `table_name` and `xbrl_factoid` columns whose dimensions should be filled in. Typically calculation component records which have had some manual calculation fixes applied. | *required* |
| `table_dimensions_ferc1` | `DataFrame` | table with all observed values of [`other_dimensions`](<#pudl.transform.ferc1.other_dimensions>) for each `table_name` and `xbrl_factoid` | *required* |
| `dimensions` | `list[str]` | list of dimension columns to check. | *required* |
| `parent` | `bool` | boolean to indicate whether or not the dimensions to be added are the parental dimensions or the child dimensions. | `False` |

## `merge_xbrl_metadata(df, xbrl_metadata, params)`

Merge metadata based on params.

## `other_dimensions(table_names)`

Get a list of the other dimension columns across all of the transformers.

## `read_dbf_to_xbrl_map(dbf_table_names)`

Read the manually compiled DBF row to XBRL column mapping for a given table.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `dbf_table_names` | `list[str]` | The original names of the tables in the FERC Form 1 DBF database whose mapping to the XBRL data you want to extract. for example `f1_plant_in_srvce`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | DataFrame with columns `[sched_table_name, report_year, row_number, row_type, xbrl_factoid]` |

## `read_xbrl_calculation_fixes()`

Read in the table of calculation fixes.

## `reconcile_one_type_of_table_calculations(data, calculation_components, calc_idx, value_col, group_metric_checks, table_name, is_subdimension, calc_to_data_merge_validation='one_to_many')`

Calculate vales, run metric checks and add corrections.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `data` | `DataFrame` | exploded FERC data to apply the calculations to. Primary key should be `report_year`, `utility_id_ferc1`, `table_name`, `xbrl_factoid`, and whatever additional dimensions are relevant to the data. | *required* |
| `calculation_components` | `DataFrame` | Table defining the calculations, with each row defining a single component, including its weight. Groups of rows identified by `table_name_parent` and `xbrl_factoid_parent` indicate the values being calculated. | *required* |
| `calc_idx` | `list[str]` | primary key columns that uniquely identify a calculation component (not including the `_parent` columns). | *required* |
| `value_col` | `str` | label of the column in `data` that contains the values to apply the calculations to (typically `dollar_value` or `ending_balance`). | *required* |

## `reconcile_table_calculations(df, calculation_components, xbrl_metadata, xbrl_factoid_name, table_name, params)`

Ensure intra-table calculated values match reported values within a tolerance.

In addition to checking whether all reported "calculated" values match the output of our repaired calculations, this function adds a correction record to the dataframe that is included in the calculations so that after the fact the calculations match exactly. This is only done when the fraction of records that don't match within the tolerances of [`numpy.isclose`](<https://numpy.org/doc/stable/reference/generated/numpy.isclose.html#numpy.isclose>) is below a set threshold.

Note that only calculations which are off by a significant amount result in the creation of a correction record. Many calculations are off from the reported values by exactly one dollar, presumably due to rounding errors. These records typically do not fail the [`numpy.isclose`](<https://numpy.org/doc/stable/reference/generated/numpy.isclose.html#numpy.isclose>) test and so are not corrected.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | processed table containing data values to check. | *required* |
| `calculation_components` | `DataFrame` | processed calculation component metadata. | *required* |
| `xbrl_metadata` | `DataFrame` | A dataframe of fact-level metadata, required for inferring the sub-dimension total calculations. | *required* |
| `xbrl_factoid_name` | `str` | The name of the column which contains XBRL factoid values in the processed table. | *required* |
| `table_name` | `str` | name of the PUDL table whose data and metadata is being processed. This is necessary so we can ensure the metadata has the same structure as the calculation components, which at a minimum need both `table_name` and `xbrl_factoid` to identify them. | *required* |
| `params` | `ReconcileTableCalculations` | [`ReconcileTableCalculations`](<#pudl.transform.ferc1.ReconcileTableCalculations>) parameters. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A dataframe that includes new `*_correction` records with values that ensure the calculations all match to within the required tolerance. It will also contain columns created by the calculation checking process like `abs_diff` and `rel_diff`. |

## `remove_rare_utility_type_subdimensions_rows(df)`

Remove the rare, non-total utility types when all values are duplicated.

We remove the records of non-total utility\_type's for xbrl\_factoid's when almost all instances of that xbrl\_factoid show up with just a utility\_type of "total". We can only do this confidently because we also check that all of the dollar\_value in those records are exactly the same as the corresponding records with utility\_type of "total" or the non-total utility\_type's have null dollar\_value's.

This data isn't incorrect, it just interferes with how we process the calculations embedded within these tables. This is why we are applying this within [`_core_ferc1__table_dimensions`](<#pudl.transform.ferc1._core_ferc1__table_dimensions>) because that is what we use to build the calculation components table.

## `select_current_year_annual_records_duration_xbrl(df, table_name)`

Select for annual records within their report\_year.

Select only records that have a start\_date at beginning of the report\_year and have an end\_date at the end of the report\_year.

## `select_dbf_rows_by_category(processed_dbf, processed_xbrl, params)`

Select DBF rows with values listed or found in XBRL in a categorical-like column.

The XBRL data often breaks out sub-sections of DBF tables into their own table. These breakout tables are often messy, unstructured portions of a particular schedule or page on the FERC1 PDF. We often want to preserve some of the ways the XBRL data is segmented so we need to be able to select only portions of the DBF table to be concatenated with the XBRL data.

In mapping DBF data to XBRL data for the tables that rely on their `row_number` we map each row to its corresponding `xbrl_factoid`. The standard use of this transformer is to use the `column_name` that corresponds to the `xbrl_factoid` that was merged into the DBF data via [`align_row_numbers_dbf`](<#pudl.transform.ferc1.align_row_numbers_dbf>) and was converted into a column in the XBRL data via [`wide_to_tidy`](<#pudl.transform.ferc1.wide_to_tidy>).

Note: Often, the unstructured portion of the DBF table that (possibly) sums up into a single value in structured data has the same `xbrl_factoid` name in the XBRL tables. By convention, we are employing a pattern in the `dbf_to_xbrl.csv` map that involves adding an `_unstructed` suffix to the rows that correspond to the unstructured portion of the table. This enables a simple selection of the structured part of the table. When processing the unstructured table, you can either rename the XBRL data's factoid name to include an `_unstructed` suffix or you can specify the categories with `_unstructed` suffixes using the `additional_categories` parameter.

## `sort_xbrl_rows_by_order_number(df)`

Put the rows of each XBRL filing in the order the utility reported them.

The XBRL extractor does not preserve the order of the rows in a filing, e.g. the rows of the small plants table come out alphabetized by plant name. Some tables identify header, note and total rows, and the rows that belong together, by their position, so they need the order recorded in the `order_number` column. The total row of a filing goes last, because its `order_number` can repeat that of the first row, which would put it between a header and the plants below it. Rows with the same `order_number` keep their relative order, and rows without one go last, in their original order.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | XBRL data with `utility_id_ferc1_xbrl`, `report_year`, `order_number` and `generating_plant_statistics` columns. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The rows sorted by utility, year, total row and `order_number`, with a new index. |

## `table_to_column_to_check()`

Build a dictionary of table name (keys) to column\_to\_check from reconcile\_table\_calculations.

## `table_to_xbrl_factoid_name()`

Build a dictionary of table name (keys) to `xbrl_factoid` column name.

Only includes tables whose `merge_xbrl_metadata.on` param is set — not every FERC1 table participates in the XBRL metadata/calculation reconciliation, so `xbrl_factoid_name` is undefined for the rest.

## `unexpected_total_components(calc_comps, dimensions)`

Find unexpected components in within-fact total calculations.

This doesn't check anything about the calcs we get from the metadata, we are only looking at within-fact totals which we've added ourselves.

Finds calculation relationships where:

- child components that do not match with parent in non-total dimensions.

  - For example, if utility\_type\_parent is not "total", then utility\_type must be the same as utility\_type\_parent.
- child components, that share table\_name/xbrl\_factoid with their parent, that have "total" for any dimension - these should be represented by *their* child components

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `calc_comps` | `DataFrame` | calculation component join table | *required* |
| `dimensions` | `list[str]` | list of dimensions we resolved "total" values for | *required* |

## `unstack_balances_to_report_year_instant_xbrl(df, params, primary_key_cols)`

Turn start year end year rows into columns for each value type.

Called in [`Ferc1AbstractTableTransformer.process_instant_xbrl`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.process_instant_xbrl>).

Some instant tables report year-end data, with their datestamps in different years, but we want year-start and year-end data within a single report\_year (which is equivalent) stored in two separate columns for compatibility with the DBF data.

This function unstacks that table and adds the suffixes `_starting_balance` and `_ending_balance` to each of the columns. These can then be used as `value_types` in [`wide_to_tidy`](<#pudl.transform.ferc1.wide_to_tidy>) to normalize the table.

There are two checks in place:

First, it will make sure that there are not duplicate entries for a single year + other primary key fields. Ex: a row for 2020-12-31 and 2020-06-30 for entity\_id X means that the data isn't annually unique. We could just drop these mid-year values, but we might want to keep them or at least check that there is no funny business with the data.

We also check that there are no mid-year dates at all. If an entity reports a value from the middle of the year, we can't identify it as a start/end of year value.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `primary_key_cols` | `list[str]` | The columns that should be used to check for duplicated data, and also for unstacking the balance -- these are set to be the index before unstack is called. These are typically set by the wrapping method and generated automatically based on other class transformation parameters via [`Ferc1AbstractTableTransformer.source_table_primary_key`](<#pudl.transform.ferc1.Ferc1AbstractTableTransformer.source_table_primary_key>). | *required* |

## `update_dbf_to_xbrl_map(ferc1_engine)`

Regenerate the FERC 1 DBF+XBRL glue while retaining existing mappings.

Reads all rows that need to be mapped out of the `f1_row_lit_tbl` and appends columns containing any previously mapped values, returning the resulting dataframe.

## `wide_to_tidy(df, params)`

Reshape wide tables with FERC account columns to tidy format.

The XBRL table coming into this method could contain all the data from both the instant and duration tables in a wide format -- with one column for every combination of value type (e.g. additions, ending\_balance) and value category, which means \~500 columns for some tables.

We tidy this into a long table with one column for each of the value types in `params.value_types` and a new column named `xbrl_factoid` that contains categories that were previously the XBRL column name stems.

This allows aggregations of multiple `xbrl_factoid` categories in a columnar fashion such as aggregation across groups of rows to total up various hierarchical accounting categories (hydraulic turbines -\> hydraulic production plant -\> all production plant -\> all electric utility plant) though the categorical columns required for that aggregation are added later.

For table that have a internal relationship between the values in the `params.value_types`, such as the [`core_ferc1__yearly_plant_in_service_sched204`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-plant-in-service-sched204>) table, this also enables aggregation across columns to calculate the ending balance based on the starting balance and all of the reported changes.
