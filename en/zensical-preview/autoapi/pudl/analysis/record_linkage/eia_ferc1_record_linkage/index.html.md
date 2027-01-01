# `pudl.analysis.record_linkage.eia_ferc1_record_linkage`

Connect FERC1 plant tables to EIA's plant-parts with record linkage.

FERC plant records are reported very non-uniformly. In the same table there are records that are reported as whole plants, individual generators, and collections of prime movers. This means portions of EIA plants that correspond to a plant record in FERC Form 1 are heterogeneous, which complicates using the two data sets together.

The EIA plant data is much cleaner and more uniformly structured. The are generators with ids and plants with ids reported in *separate* tables. Several generator IDs are typically grouped under a single plant ID. In [`pudl.analysis.plant_parts_eia`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/plant_parts_eia.html#pudl.analysis.plant_parts_eia>), we create a large number of synthetic aggregated records representing many possible slices of a power plant which could in theory be what is actually reported in the FERC Form 1.

In this module we infer which of the many `plant_parts_eia` records is most likely to correspond to an actually reported FERC Form 1 plant record. This is done with `splink`, a Python package that implements Fellegi-Sunter's model of record linkage.

We train the parameters of the `splink` model using manually labeled training data that links together several thousand EIA and FERC plant records. This trained model is used to predict matches on the full dataset (see [`get_model_predictions`](<#pudl.analysis.record_linkage.eia_ferc1_record_linkage.get_model_predictions>)) using a threshold match probability to predict if records are a match or not.

The model can return multiple EIA match options for each FERC1 record, so we rank the matches and choose the one with the highest score. Any matches identified by the model which are in conflict with our training data are overwritten with the manually assigned associations (see [`override_bad_predictions`](<#pudl.analysis.record_linkage.eia_ferc1_record_linkage.override_bad_predictions>)). The final match results are the connections we keep as the matches between FERC1 plant records and EIA plant-parts.

## `EXTRA_COLS = ['report_year', 'plant_id_pudl', 'utility_id_pudl', 'plant_name_mphone', 'utility_name_mphone']`

## `ID_COL = ['record_id']`

## `MATCHING_COLS = ['plant_name', 'utility_name', 'fuel_type_code_pudl', 'installation_year', 'construction_year', 'capacity_mw', 'net_generation_mwh']`

## `U_ESTIMATION_SEED = 20260919`

Seed for the random sampling of record pairs used to estimate the `u` probabilities of the splink model.

## `col_cleaner = embed_dataframe.dataframe_cleaner_factory('col_cleaner', {'plant_name': embed_dataframe.ColumnVectorizer(transform_steps=[embed_dataframe.NameCleaner(company_cleaner=plant_name_cleaner, return_as_dframe=True)], columns=['plant_name']), 'utility_name': embed_dataframe.ColumnVectorizer(transform_steps=[embed_dataframe.NameCleaner(return_as_dframe=True)], columns=['utility_name']), 'fuel_type_code_pudl': embed_dataframe.ColumnVectorizer(transform_steps=[embed_dataframe.FuelTypeFiller(fuel_type_col='fuel_type_code_pudl', name_col='plant_name')], columns=['fuel_type_code_pudl', 'plant_name']), 'net_generation_mwh': embed_dataframe.ColumnVectorizer(transform_steps=[embed_dataframe.ColumnCleaner(cleaning_function='zero_to_null')], columns=['net_generation_mwh']), 'capacity_mw': embed_dataframe.ColumnVectorizer(transform_steps=[embed_dataframe.ColumnCleaner(cleaning_function='zero_to_null')], columns=['capacity_mw'])})`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `plant_name_cleaner = name_cleaner.CompanyNameCleaner(cleaning_rules_list=['remove_word_the_from_the_end', 'remove_word_the_from_the_beginning', 'replace_ampersand_by_AND', 'replace_hyphen_by_space', 'replace_underscore_by_space', 'remove_all_punctuation', 'remove_numbers', 'remove_math_symbols', 'add_space_before_opening_parentheses', 'add_space_after_closing_parentheses', 'remove_parentheses', 'remove_brackets', 'remove_curly_brackets', 'enforce_single_space_between_words'])`

## `_log_match_coverage(connects_ferc1_eia, experiment_tracker)`

## `add_null_overrides(connects_ferc1_eia)`

Override known null matches with pd.NA.

There is no way to indicate in the training data that certain FERC records have no proper EIA match. That is to say--you can't specify a blank match or tell the AI not to match a given record. Because we've gone through by hand and know for a fact that some FERC records have no EIA match (even when you aggregate generators), we have to add in these null matches after the fact.

This function reads in a list of record\_id\_ferc1 values that are known to have no corresponding EIA record match and makes sure they are mapped as NA in the final record linkage output. It also updates the match\_type field to indicate that this value has been overridden.

## `check_match_consistency(connects_ferc1_eia, train_df, experiment_tracker, match_set='all')`

Check how consistent FERC-EIA matches are with FERC-FERC matches.

We have two record linkage processes: one that links FERC plant records across time, and another that links FERC plant records to EIA plant-parts. This function checks that the two processes are as consistent with each other as we expect. Here "consistent" means that each FERC plant ID is associated with a single EIA plant parts ID across time. The reverse is not necessarily required -- a single EIA plant part ID may be associated with various FERC plant IDs across time.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `connects_ferc1_eia` | `DataFrame` | Matches of FERC1 to EIA. | *required* |
| `train_df` | `DataFrame` | training data. | *required* |
| `match_set` | `Literal['all', 'overrides']` | either `all` - to check all of the matches - or `overrides` - to check just the overrides. Default is `all`. The overrides are less consistent than all of the data, so this argument changes the consistency threshold for this check. | `'all'` |

## `ferc_to_eia(experiment_tracker, out_ferc1__yearly_all_plants, out_ferc1__yearly_steam_plants_fuel_by_plant_sched402, out_eia__yearly_plant_parts)`

Using splink model the connection between FERC1 plants and EIA plant-parts.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `out_ferc1__yearly_all_plants` | `DataFrame` | Table of all of the FERC1-reporting plants. | *required* |
| `out_ferc1__yearly_steam_plants_fuel_by_plant_sched402` | `DataFrame` | Table of the fuel reported aggregated to the FERC1 plant-level. | *required* |
| `out_eia__yearly_plant_parts` | `DataFrame` | The EIA plant parts list. | *required* |

## `get_best_matches(preds_df, inputs, experiment_tracker)`

Get the best EIA match for each FERC record and log performance metrics.

## `get_compiled_input_manager(plants_all_ferc1, fbp_ferc1, plant_parts_eia)`

Get [`InputManager`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/record_linkage/eia_ferc1_inputs.html#pudl.analysis.record_linkage.eia_ferc1_inputs.InputManager>) object with compiled inputs for model.

## `get_false_neg(pred_df, train_df)`

Get the number of matches from the training data where no prediction is made.

## `get_false_pos(pred_df, train_df)`

Get the number of incorrectly predicted matches.

## `get_full_records_with_overrides(best_match_df, inputs, experiment_tracker)`

Join full dataframe onto matches to make usable and get stats.

Override the predictions dataframe with the training data, so that all known bad predictions are corrected. Then join the EIA and FERC data on so that the matches are usable. Drop model parameter and match probability columns generated by splink. Log the coverage of the matches on the FERC input data.

## `get_input_dfs(inputs)`

Get EIA and FERC inputs for the model.

## `get_model_predictions(eia_df, ferc_df, train_df, experiment_tracker)`

Train splink model and output predicted matches.

## `get_training_data_df(inputs)`

Get the manually created training data.

## `get_true_pos(pred_df, train_df)`

Get the number of correctly predicted matches.

## `override_bad_predictions(match_df, train_df)`

Override incorrect predictions with the correct match from training data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `match_df` | `DataFrame` | A dataframe of the best matches with only one match for each FERC1 record. | *required* |
| `train_df` | `DataFrame` | A dataframe of the training data. | *required* |

## `prepare_for_matching(df, transformed_df)`

Prepare the input dataframes for matching with splink.

## `prettyify_best_matches(matches_best, plant_parts_eia_true, plants_ferc1, debug=False)`

Make the EIA-FERC best matches usable.

Use the ID columns from the best matches to merge together both EIA plant-parts data and FERC plant data. This removes the comparison vectors (the floats between 0 and 1 that compare the two columns from each dataset).
