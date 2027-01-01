# `pudl.analysis.record_linkage.eia_ferc1_train`

Create spreadsheets for manually mapping FERC-EIA records and validate matches.

[`pudl.analysis.record_linkage.eia_ferc1_record_linkage`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/record_linkage/eia_ferc1_record_linkage.html#pudl.analysis.record_linkage.eia_ferc1_record_linkage>) uses machine learning to link records from FERC Form 1 with records from EIA. While this process is way more efficient and logical than a human, it requires a set of hand-compiled training data in order to do it's job.

The training data also serve as overrides for otherwise bad AI matches. There are several examples of plants that require human intuition to make sense of. For instance, sometimes FERC capacities lag behind by several years or are comprised of two or more EIA records.

This module creates an output spreadsheet, based on a certain utility, that makes the matching and machine-matched human validation process much easier. It also contains functions that will read those new/updated/validated matches from the spreadsheet, validate them, and incorporate them into the existing training data.

## `RELEVANT_COLS_PPE = ['record_id_eia', 'report_year', 'utility_id_pudl', 'utility_id_eia', 'utility_name_eia', 'operational_status_pudl', 'true_gran', 'plant_part', 'ownership_dupe', 'fraction_owned', 'plant_id_eia', 'plant_id_pudl', 'plant_name_ppe', 'generator_id', 'capacity_mw', 'capacity_factor', 'net_generation_mwh', 'installation_year', 'fuel_type_code_pudl', 'total_fuel_cost', 'total_mmbtu', 'fuel_cost_per_mmbtu', 'unit_heat_rate_mmbtu_per_mwh']`

## `RENAME_COLS_FERC1_EIA = {'new_1': 'verified', 'new_2': 'used_match_record', 'new_3': 'signature_1', 'new_4': 'signature_2', 'new_5': 'notes', 'new_6': 'record_id_override_1', 'new_7': 'record_id_override_2', 'new_8': 'record_id_override_3', 'new_9': 'best_match', 'record_id_ferc1': 'record_id_ferc1', 'record_id_eia': 'record_id_eia', 'true_gran': 'true_gran', 'report_year': 'report_year', 'match_type': 'match_type', 'plant_part': 'plant_part', 'ownership_record_type': 'ownership_record_type', 'utility_id_eia': 'utility_id_eia', 'utility_id_pudl': 'utility_id_pudl_ferc1', 'utility_name_ferc1': 'utility_name_ferc1', 'utility_name_eia': 'utility_name_eia', 'plant_id_pudl': 'plant_id_pudl_ferc1', 'unit_id_pudl': 'unit_id_pudl', 'generator_id': 'generator_id', 'plant_name_ferc1': 'plant_name_ferc1', 'plant_name_ppe': 'plant_name_eia', 'fuel_type_code_pudl_ferc1': 'fuel_type_code_pudl_ferc1', 'fuel_type_code_pudl_eia': 'fuel_type_code_pudl_eia', 'new_10': 'fuel_type_code_pudl_diff', 'net_generation_mwh_ferc1': 'net_generation_mwh_ferc1', 'net_generation_mwh_eia': 'net_generation_mwh_eia', 'new_11': 'net_generation_mwh_pct_diff', 'capacity_mw_ferc1': 'capacity_mw_ferc1', 'capacity_mw_eia': 'capacity_mw_eia', 'new_12': 'capacity_mw_pct_diff', 'capacity_factor_ferc1': 'capacity_factor_ferc1', 'capacity_factor_eia': 'capacity_factor_eia', 'new_13': 'capacity_factor_pct_diff', 'total_fuel_cost_ferc1': 'total_fuel_cost_ferc1', 'total_fuel_cost_eia': 'total_fuel_cost_eia', 'new_14': 'total_fuel_cost_pct_diff', 'total_mmbtu_ferc1': 'total_mmbtu_ferc1', 'total_mmbtu_eia': 'total_mmbtu_eia', 'new_15': 'total_mmbtu_pct_diff', 'fuel_cost_per_mmbtu_ferc1': 'fuel_cost_per_mmbtu_ferc1', 'fuel_cost_per_mmbtu_eia': 'fuel_cost_per_mmbtu_eia', 'new_16': 'fuel_cost_per_mmbtu_pct_diff', 'installation_year_ferc1': 'installation_year_ferc1', 'installation_year_eia': 'installation_year_eia', 'new_17': 'installation_year_diff'}`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_add_to_null_overrides(null_matches, current_null_overrides_path)`

Take record\_id\_ferc1 values verified to have no EIA match and add them to csv.

## `_add_to_one_to_many_overrides(one_to_many, current_one_to_many_path)`

Add record\_id\_ferc1 values verified to have multiple EIA matches to csv.

## `_add_to_training(new_overrides, path_to_current_training)`

Add the new overrides to the old override sheet.

## `_check_id_consistency(id_col, df, actual_ids, error_message)`

Check for rogue FERC or EIA ids that don't exist.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `id_col` | `str` | The name of either the ferc record id column: record\_id\_ferc1 or the eia record override column: record\_id\_eia\_override\_1. | *required* |
| `df` | `DataFrame` | A dataframe of intended overrides. | *required* |
| `actual_ids` | `list` | A list of the ferc or eia ids that are valid and come from either the ppe or official ferc-eia record linkage. | *required* |
| `error_message` | `str` | A short string to indicate the type of error you're checking for. This could be looking for values that aren't in the official list or values that are already in the training data. | *required* |

## `_get_util_year_subsets(inputs_dict, util_id_eia_list, years)`

Get utility and year subsets for each of the input dfs.

After generating the dictionary with all of the inputs tables loaded, we'll want to create subsets of each of those tables based on the utility and year inputs we're given. This function takes the input dict generated in \_generate\_input\_dfs() and outputs an updated version with df values pertaining to the utilities in util\_id\_eia\_list and years in years.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `inputs_dict` | `dict` | The output of running \_generation\_input\_dfs() | *required* |
| `util_id_eia_list` | `list` | A list of the utility\_id\_eia values you want to include in a single spreadsheet output. Generally this is a list of the subsidiaries that pertain to a single parent company. | *required* |
| `years` | `list` | A list of the years you'd like to add to the override sheets. | *required* |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `dict` | `dict` | A subset of the inputs\_dict that contains versions of the value dfs that pertain only to the utilities and years specified in util\_id\_eia\_list and years. |

## `_is_best_match(df, cap_pct_diff=6, net_gen_pct_diff=6, inst_year_diff=3)`

Fill the best\_match column with strings to show cap, net\_gen, inst\_year match.

The process of manually checking all of the FERC-EIA matches made by the machine learning algorithm is tedius. This function makes it easier to speed through the obviously good matches and pay more attention to those that are more questionable.

By default, a "best match" is comprised of a FERC-EIA match with a capacity percent difference of less than 6%, a net generation percent difference of less than 6%, and an installation year difference of less than 3 years.

## `_output_override_spreadsheet(util_year_subset_dict, util_name, output_dir_path)`

Output spreadsheet with tabs for ferc-eia, ppe, deprish for one utility.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `util_year_subset_dict` | `dict` | The output from \_get\_util\_year\_subsets() | *required* |
| `util_name` | `str` | A string indicating the name of the utility that you are creating an override sheet for. The string will be used as the suffix for the name of the excel file. Ex: for util\_name = "BHE", the file name will be BHE\_fix\_FERC-EIA\_overrides.xlsx. | *required* |
| `output_dir_path` | `str` | The relative path to the folder where you'd like to output the override spreadsheets that this function creates. | *required* |

## `_pct_diff(df, col)`

Calculate percent difference between EIA and FERC versions of a column.

## `_prep_deprish(deprish, utils_eia860)`

Prep depreciation data for use in override output sheet pre-utility subgroups.

## `_prep_eia_ferc1(eia_ferc1, utils_eia860)`

Prep FERC-EIA for use in override output sheet pre-utility subgroups.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `eia_ferc1` | `DataFrame` | The [`out_pudl__yearly_assn_eia_ferc1_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-pudl-yearly-assn-eia-ferc1-plant-parts>) table, associating EIA and FERC Form 1 plant records. | *required* |
| `utils_eia860` | `DataFrame` | The [`out_eia__yearly_utilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-utilities>) table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A version of the EIA-FERC1 plant association table that's been modified for the purposes of creating an manual mapping spreadsheet. |

## `check_if_already_in_training(training_data, validated_connections)`

Check whether any manually mapped records aren't yet in the training data.

This function is useful for instances where you've started the manual mapping process, taken an extended break, and need to check whether the data you've mapped has been integrated into the training data or not.

## `generate_all_override_spreadsheets(eia_ferc1, ppe, utils_eia860, util_dict, years, output_dir_path)`

Output override spreadsheets for all specified utilities and years.

These manual override files will be output to a folder called "overrides" in the output directory.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `eia_ferc1` | `DataFrame` | The [`out_pudl__yearly_assn_eia_ferc1_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-pudl-yearly-assn-eia-ferc1-plant-parts>) table as a dataframe, associating EIA and FERC Form 1 plant records. | *required* |
| `ppe` | `DataFrame` | The [`out_eia__yearly_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-plant-parts>) table as a dataframe. | *required* |
| `utils_eia860` | `DataFrame` | The [`out_eia__yearly_utilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-utilities>) table as a dataframe. | *required* |
| `util_dict` | `dict[str, list[int]]` | A dictionary with keys that are the names of utility parent companies and values that are lists of subsidiary utility\_id\_eia values. EIA values are used instead of PUDL in this case because PUDL values are subject to change. | *required* |
| `years` | `list[int]` | A list of the years you'd like to add to the override sheets. | *required* |
| `output_dir_path` | `str` | The relative path to the folder where you'd like to output the override spreadsheets that this function creates. | *required* |

## `get_multi_match_df(training_data)`

Process the verified and/or fixed matches and generate a list of 1:m matches.

Filter the dataframe to only include FERC records with more than one EIA match. Melt this dataframe to report all matched EIA records in the `record_id_eia_override_1` column.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `training_data` | `DataFrame` | A dataframe in the add\_to\_training directory that is ready to be validated and subsumed into the training data. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A dataframe of one\_to\_many matches formatted to fit into the existing validation framework. |

## `validate_and_add_to_training(ppe, eia_ferc1, input_dir_path, expect_override_overrides=False, allow_mismatched_utilities=True, one_to_many=True)`

Validate, combine, and add overrides to the training data.

Validating and combining the records so you only have to loop through the files once. Runs [`validate_override_fixes`](<#pudl.analysis.record_linkage.eia_ferc1_train.validate_override_fixes>) and [`_add_to_training`](<#pudl.analysis.record_linkage.eia_ferc1_train._add_to_training>).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `input_dir_path` | `str` | The path to the place where the matched files that you want to validate or integrate are. | *required* |
| `expect_override_overrides` | `bool` | This value is explicitly assigned at the top of the notebook. | `False` |
| `allow_mismatched_utilities` | `bool` | Whether you are allowed to have FERC-EIA matches from different utilities. | `True` |
| `one_to_many` | `bool` | If True, will also validate and save a CSV of one\_to\_many matches. | `True` |

## `validate_override_fixes(validated_connections, ppe, eia_ferc1, training_data, expect_override_overrides=False, allow_mismatched_utilities=True)`

Process the verified and/or fixed matches and look for human error.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `validated_connections` | `DataFrame` | A dataframe in the add\_to\_training directory that is ready to be added to be validated and subsumed into the training data. | *required* |
| `ppe` | `DataFrame` | The [`out_eia__yearly_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-plant-parts>) table as a dataframe. | *required* |
| `eia_ferc1` | `DataFrame` | The [`out_pudl__yearly_assn_eia_ferc1_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-pudl-yearly-assn-eia-ferc1-plant-parts>) table as a dataframe, associating EIA and FERC Form 1 plant records. | *required* |
| `training_data` | `DataFrame` | The current FERC-EIA training data | *required* |
| `expect_override_overrides` | `bool` | Whether you expect the tables to have overridden matches already in the training data. | `False` |
| `allow_mismatched_utilities` | `bool` | Whether you want to allow FERC and EIA record ids to come from different utilities. | `True` |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If there are EIA override id records that aren't in the original FERC-EIA connection. |
| `AssertionError` | If there are FERC record ids that aren't in the original FERC-EIA connection. |
| `AssertionError` | If there are EIA override ids that are duplicated throughout the override document. |
| `AssertionError` | If the utility id in the EIA override id doesn't match the pudl id corresponding with the FERC record. |
| `AssertionError` | If there are EIA override id records that don't correspond to the correct report year. |
| `AssertionError` | If you didn't expect to override overrides but the new training data implies an override to the existing training data. |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The validated FERC-EIA dataframe you're trying to add to the training data. |
