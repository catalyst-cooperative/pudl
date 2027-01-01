# `pudl.analysis.record_linkage.classify_plants_ferc1`

Scikit-Learn classification pipeline for identifying related FERC 1 plant records.

Sadly FERC doesn't provide any kind of real IDs for the plants that report to them -- all we have is their names (a freeform string) and the data that is reported alongside them. This is often enough information to be able to recognize which records ought to be associated with each other year to year to create a continuous time series. However, we want to do that programmatically, which means using some clustering / categorization tools from scikit-learn

## `_CANONICAL_RECORD_ORDER = ['report_year', 'utility_id_ferc1', 'plant_name_ferc1', 'record_id']`

Columns that put FERC 1 steam records in a canonical order. `record_id` is the primary key, so it makes the order total and the resulting IDs reproducible.

## `_FUEL_COLS = ['coal_fraction_mmbtu', 'gas_fraction_mmbtu', 'nuclear_fraction_mmbtu', 'oil_fraction_mmbtu', 'waste_fraction_mmbtu']`

## `ferc_dataframe_embedder = embed_dataframe.dataframe_embedder_factory('ferc_embedder', {'plant_name': embed_dataframe.ColumnVectorizer(transform_steps=[embed_dataframe.NameCleaner(), embed_dataframe.TextVectorizer()], weight=2.0, columns=['plant_name_ferc1']), 'plant_type': embed_dataframe.ColumnVectorizer(transform_steps=[embed_dataframe.ColumnCleaner(cleaning_function='null_to_empty_str'), embed_dataframe.CategoricalVectorizer()], weight=2.0, columns=['plant_type']), 'construction_type': embed_dataframe.ColumnVectorizer(transform_steps=[embed_dataframe.ColumnCleaner(cleaning_function='null_to_empty_str'), embed_dataframe.CategoricalVectorizer()], columns=['construction_type']), 'capacity_mw': embed_dataframe.ColumnVectorizer(transform_steps=[embed_dataframe.ColumnCleaner(cleaning_function='null_to_zero'), embed_dataframe.NumericalVectorizer()], columns=['capacity_mw']), 'construction_year': embed_dataframe.ColumnVectorizer(transform_steps=[embed_dataframe.ColumnCleaner(cleaning_function='fix_int_na'), embed_dataframe.CategoricalVectorizer()], columns=['construction_year']), 'utility_id_ferc1': embed_dataframe.ColumnVectorizer(transform_steps=[embed_dataframe.CategoricalVectorizer()], columns=['utility_id_ferc1']), 'fuel_fractions': embed_dataframe.ColumnVectorizer(transform_steps=[embed_dataframe.ColumnCleaner(cleaning_function='null_to_zero'), embed_dataframe.NumericalVectorizer(), embed_dataframe.NumericalNormalizer()], columns=_FUEL_COLS)})`

## `_canonicalize_plant_ids(labeled_df)`

Replace arbitrary cluster labels with IDs that depend only on the clusters.

The labels assigned by the clustering models are numbered by the internals of the algorithm, so they get permuted by tiny changes in the inputs even when the plants they describe are identical. Instead, give every cluster the position of its earliest record when all records are sorted by [`_CANONICAL_RECORD_ORDER`](<#pudl.analysis.record_linkage.classify_plants_ferc1._CANONICAL_RECORD_ORDER>). Because that only depends on the members of a cluster, splitting, merging, or adding a plant does not change the IDs of unrelated plants, and diffs between runs highlight real changes to the clusters.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `labeled_df` | `DataFrame` | The records that were clustered, with their cluster label in a `record_label` column. Must also contain the columns in [`_CANONICAL_RECORD_ORDER`](<#pudl.analysis.record_linkage.classify_plants_ferc1._CANONICAL_RECORD_ORDER>). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `Series` | A series of plant IDs, indexed like `labeled_df`. |

## `assign_plant_ids(ferc1_steam_df, labeled_df)`

Add canonical `plant_id_ferc1` values to the steam table.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `ferc1_steam_df` | `DataFrame` | A DataFrame of the data from the FERC 1 Steam table. | *required* |
| `labeled_df` | `DataFrame` | The records that were clustered, with a `record_label` column giving each record's assigned cluster. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The steam dataframe with a `plant_id_ferc1` column added. |

## `ferc_to_ferc(experiment_tracker, core_ferc1__yearly_steam_plants_sched402, out_ferc1__yearly_steam_plants_fuel_by_plant_sched402)`

Assign IDs to the large steam plants.

## `merge_steam_fuel_dfs(ferc1_steam_df, fuel_fractions)`

Merge steam plants and fuel dfs to prepare inputs for ferc plant matching.
