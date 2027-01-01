# `pudl.transform.phmsagas`

Classes & functions to process PHMSA natural gas data before loading into the PUDL DB.

## `INSTALL_DECADE_TOTAL_MISMATCHES = {'mains_miles': {'expected_mismatches': 43, 'tolerance': 0.001}, 'services': {'expected_mismatches': 162, 'tolerance': 0}}`

## `MELT_PATTERNS = {'_core_phmsagas__yearly_distribution_by_material': {'main_pattern': f"^main_({'|'.join(MATERIAL_TYPES_PHMSAGAS)})_miles$", 'services_pattern': f"^services_({'|'.join(MATERIAL_TYPES_PHMSAGAS)})$"}, '_core_phmsagas__yearly_distribution_by_install_decade': {'main_pattern': 'main_' + INSTALL_DECADE_PHMSAGAS + '_miles', 'services_pattern': 'services_' + INSTALL_DECADE_PHMSAGAS}, '_core_phmsagas__yearly_distribution_leaks': {'main_pattern': f"^(all_leaks|hazardous_leaks)_({'|'.join(LEAK_SOURCE_PHMSAGAS)})_mains$", 'services_pattern': f"^(all_leaks|hazardous_leaks)_({'|'.join(LEAK_SOURCE_PHMSAGAS)})_services$"}, '_core_phmsagas__yearly_distribution_by_material_and_size': {'main_pattern': f"^main_({'|'.join(MATERIAL_TYPES_PHMSAGAS)})_({'|'.join(MAIN_PIPE_SIZES_PHMSAGAS)})_miles$", 'services_pattern': f"^services_({'|'.join(MATERIAL_TYPES_PHMSAGAS)})_(.*)$"}, '_core_phmsagas__yearly_distribution_excavation_damages': {'damage_pattern': f"^excavation_damage_(?:{'|'.join(DAMAGE_TYPES_PHMSAGAS)})_({'|'.join(DAMAGE_SUB_TYPES_PHMSAGAS)})$"}}`

## `YEARLY_DISTRIBUTION_FILING_COLUMNS = ['report_id', 'log_number', 'operator_id_phmsa', 'report_date', 'operating_state', 'filing_date', 'initial_filing_date', 'filing_correction_date', 'report_filing_type', 'data_date', 'is_original_filing', 'is_correction_filing', 'form_revision_id', 'preparer_name', 'preparer_title', 'preparer_phone', 'preparer_fax', 'preparer_email']`

## `YEARLY_DISTRIBUTION_IDX_ISH = ['report_date', 'report_id', 'operator_id_phmsa', 'commodity', 'operating_state']`

## `YEARLY_DISTRIBUTION_MISC_COLUMNS = ['all_known_leaks_scheduled_for_repair_main', 'all_known_leaks_scheduled_for_repair', 'hazardous_leaks_mechanical_joint_failure', 'federal_land_leaks_repaired_or_scheduled', 'average_service_length_feet', 'excavation_tickets', 'services_efv_in_system', 'services_efv_installed', 'services_shutoff_valve_in_system', 'services_shutoff_valve_installed', 'unaccounted_for_gas_percent']`

## `YEARLY_DISTRIBUTION_OPERATORS_COLUMNS = {'columns_to_keep': ['filing_date', 'data_date', 'report_id', 'supplemental_report_id', 'report_date', 'operator_id_phmsa', 'operator_name_phmsa', 'operating_state', 'operator_type', 'commodity', 'office_street_address', 'office_city', 'office_state', 'office_zip', 'office_county', 'office_city_fips', 'office_county_fips', 'office_state_fips', 'operating_state_fips', 'headquarters_street_address', 'headquarters_city', 'headquarters_county', 'headquarters_state', 'headquarters_zip', 'additional_information', 'data_maturity'], 'columns_to_convert_to_ints': ['report_id', 'operator_id_phmsa'], 'capitalization_exclusion': ['operating_state', 'headquarters_state', 'office_state', 'preparer_email', 'additional_information']}`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_assert_install_decade_totals_match_expected(df)`

Assert known mismatch counts between reported and summed install decades.

## `_assign_cols_from_patterns(df, col_patterns, pattern_col)`

Add new columns based on regex patterns within an existing column.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | the dataframe with `pattern_col` | *required* |
| `col_patterns` | `dict` | dictionary with new column name (keys) and the regex pattern found within `pattern_col` to extract into the new column (values) | *required* |
| `pattern_col` | `str` | name of column to extract the patterns from. | *required* |

## `_check_all_raw_columns_being_transformed(raw_df)`

Check to ensure that we are transforming all of the raw columns.

Because we are using a lot of regex patterns to identify the columns to transform into various tables, we run this check to make sure the we are actually finding all of the raw columns. If a column is flagged here, check the column mapping and the patterns in MELT\_PATTERNS.

## `_check_and_drop_log_if_always_in_report_id(df)`

Check to ensure we can drop the log column w/o losing information.

The log column is only reported for a few years and we assume its duplicative because its just the suffix of report\_id. This function checks that assumption and then deletes the log column.

## `_core_phmsagas__yearly_distribution(raw_phmsagas__yearly_distribution)`

Clean up the raw yearly distribution table for future transforms.

This function mostly deduplicates the records on the core primary key.

## `_core_phmsagas__yearly_distribution_by_material(_core_phmsagas__yearly_distribution)`

Transform the \_core table of the miles of main and services by material.

## `_core_phmsagas__yearly_distribution_by_material_and_size(_core_phmsagas__yearly_distribution)`

Transform the \_core table of the miles of main and services by material type and size.

This table represents the bulk of the wide raw columns, which means it ends up being nearly 8 million records. This transform includes the standard `_melt_merge_main_services` as well as adding in a column describing the "other" material type (`main_other_material_detail`).

This table takes by far the longest to generate because of how large it is.

## `_core_phmsagas__yearly_distribution_excavation_damages(_core_phmsagas__yearly_distribution)`

Transform table of damages - broken out by type and sub-type.

## `_core_phmsagas__yearly_distribution_filings(_core_phmsagas__yearly_distribution)`

Transform information about filings (with PK report\_id).

## `_core_phmsagas__yearly_distribution_leaks(_core_phmsagas__yearly_distribution)`

Transform table of leaks - broken out by source and leak severity.

## `_core_phmsagas__yearly_distribution_misc(_core_phmsagas__yearly_distribution)`

Transform this distribution table of miscellaneous numeric values.

## `_dedupe_year_distribution_idx(raw_phmsagas__yearly_distribution)`

Remove the rare duplicates in the expected primary key.

There are 51 found records which have duplicate values for the expected primary key of this table. Many manipulations are much easier when we have a unique primary key - merges for instance! So we want to remove these duplicates.

On visual inspection, these duplicates either look mostly the same or have one record with most or all of the non-null or non-zero values. Therefore, we sort the total columns and then drop duplicates so we kept the records which have the most information. This is not the most robust method of de-duplicating but there are so few records compared to the \>90k total records.

Then there are a few extra fun records that are still duplicated. These all have the know null-like operator\_id\_phmsa of 0 so we are going to drop them.

## `_melt_col_pattern(df, filter_pattern, value_name, col_patterns)`

Melt a dataframe based on a filter regex pattern and assign pattern columns.

## `_melt_merge_main_services(cleaned_raw, main_pattern, services_pattern, col_patterns)`

Filter, melt, add columns then merge miles of main and service.

## `backfill_zero_operator_id_phmsa(df)`

Backfill some of the 0's in the operator\_id\_phmsa.

We are trying to backfill PHMSA's version of null operator\_id\_phmsa's which is 0. These 0's show up particularly in the pre-1990's years of data. It would be ideal to figure out ways to confidently replace all of the 0's, but for now we are only replacing 0's when the operator\_name\_phmsa is exactly the same.

## `core_phmsagas__yearly_distribution_by_install_decade(_core_phmsagas__yearly_distribution)`

Create core\_phmsagas\_\_yearly\_distribution\_by\_install\_decade.

## `core_phmsagas__yearly_distribution_operators(_core_phmsagas__yearly_distribution)`

Pull and transform the yearly distribution PHMSA data into operator-level data.

Transformations include:

- Standardize NAs.
- Strip blank spaces around string values.
- Convert specific columns to integers.
- Standardize address columns.
- Standardize phone and fax numbers.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `_core_phmsagas__yearly_distribution` | `DataFrame` | The cleaned distribution data that this table is derived from. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Transformed `core_phmsagas__yearly_distribution_operators` dataframe. |
