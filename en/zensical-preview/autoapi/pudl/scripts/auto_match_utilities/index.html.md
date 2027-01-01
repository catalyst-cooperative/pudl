# `pudl.scripts.auto_match_utilities`

A CLI tool for matching FERC and EIA utilities.

## `UTILITY_NAME_CLEANER = name_cleaner.CompanyNameCleaner(cleaning_rules_list=['remove_word_the_from_the_end', 'remove_word_the_from_the_beginning', 'replace_ampersand_by_AND', 'replace_hyphen_by_space', 'replace_underscore_by_space', 'remove_punctuation_except_dot', 'replace_dot_with_nothing', 'remove_math_symbols', 'add_space_before_opening_parentheses', 'add_space_after_closing_parentheses', 'remove_parentheses', 'remove_brackets', 'remove_curly_brackets', 'enforce_single_space_between_words'], legal_term_location=2)`

## `logger = get_logger(__name__)`

## `GlueEntity = Literal['ferc1', 'eia']`

## `add_new_matches_to_dataframe(matches_new, existing_glue_df)`

Add new matches to existing hand-mapped dataframe.

We add new matches and assign them new PUDL utility IDs, following one of the following scenarios:

1\) If the PUDL utility ID already exists in another match, we keep that utility ID to avoid splitting up existing sets of matches. 2) If the PUDL utility ID doesn't show up anywhere else (i.e., this record was previously unmatched to any other utility), we create a new auto-incremented PUDL ID. 3) If the PUDL utility ID was previously matched to both another EIA and another FERC utility, this poses a challenge that needs to be resolved by hand and we raise a ValueError.

Once all PUDL utility IDs are assigned, we flag all records where multiple FERC and multiple EIA utilities are matched together. These are uncommon cases and benefit from manual review to ensure that no unexpected connections have been created.

## `assign_new_utility_ids(updates_df, existing_pudl_ids)`

Fill the blank PUDL utility IDs of new matches with newly allocated IDs.

Records with a blank PUDL ID have no linkage to other existing records and can be reassigned without impact. We group those records by their cleaned utility name, since that's the field we used to join them. Each group gets the next unused ID. Records that already have a PUDL ID keep it.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `updates_df` | `DataFrame` | The new matches. Must have `utility_id_pudl` (blank for records that need a new ID) and `cleaned_utility_name` columns. | *required* |
| `existing_pudl_ids` | `Series` | The PUDL utility IDs that are already in use. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A copy of `updates_df` with `utility_id_pudl` filled in. |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If any newly allocated ID is already in use. |

## `clean_utility_name(col)`

Apply standard cleaning steps to the utility name column.

## `drop_records_with_matches(entity, matches_new, existing_glue_df, matches_existing, unmatched_existing)`

Drop records in the original dataframe where matches have been found.

This takes the original existing\_glue\_df dataframe, and drops records which were previously unmatched and have been matched using the automated matching method. We do this in preparation for adding the new matches to the spreadsheet.

## `get_existing_glue_df()`

Read in the existing handmade glue spreadsheet.

## `get_false_matches()`

Read in the existing handmade false matches spreadsheet.

## `main(test_run)`

Match EIA and FERC utilities based on utility name alone.

## `match_utility_names(eia_df, ferc_df, false_matches)`

Match FERC and EIA utilities based on their utility names.

We note how many of these records are already matched to one another, and ignore these matches.

We also ignore matches contained in src/pudl/package\_data/glue/utility\_id\_pudl\_false\_matches.csv. These are matches that we have hand-labelled as incorrect.

## `write_updated_matches(test_run, dataframe)`

Write the updated matching spreadsheet to disk.
