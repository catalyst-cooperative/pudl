# `pudl.output.ferc1`

A collection of denormalized FERC assets and helper functions.

## `EXPLOSION_ARGS = [{'root_table': 'core_ferc1__yearly_income_statements_sched114', 'table_names': ['core_ferc1__yearly_income_statements_sched114', 'core_ferc1__yearly_depreciation_summary_sched336', 'core_ferc1__yearly_operating_expenses_sched320', 'core_ferc1__yearly_operating_revenues_sched300'], 'group_metric_checks': EXPLOSION_CALCULATION_TOLERANCES['core_ferc1__yearly_income_statements_sched114'], 'seed_nodes': [NodeId(table_name='core_ferc1__yearly_income_statements_sched114', xbrl_factoid='net_income_loss', utility_type='total', plant_status=pd.NA, plant_function=pd.NA)], 'off_by_facts': [], 'io_manager_key': 'parquet_io_manager'}, {'root_table': 'core_ferc1__yearly_balance_sheet_assets_sched110', 'table_names': ['core_ferc1__yearly_balance_sheet_assets_sched110', 'core_ferc1__yearly_utility_plant_summary_sched200', 'core_ferc1__yearly_plant_in_service_sched204', 'core_ferc1__yearly_depreciation_by_function_sched219'], 'group_metric_checks': EXPLOSION_CALCULATION_TOLERANCES['core_ferc1__yearly_balance_sheet_assets_sched110'], 'seed_nodes': [NodeId(table_name='core_ferc1__yearly_balance_sheet_assets_sched110', xbrl_factoid='assets_and_other_debits', utility_type='total', plant_status=pd.NA, plant_function=pd.NA)], 'off_by_facts': [OffByFactoid('core_ferc1__yearly_utility_plant_summary_sched200', 'utility_plant_in_service_classified_and_property_under_capital_leases', 'electric', pd.NA, pd.NA, 'core_ferc1__yearly_utility_plant_summary_sched200', 'utility_plant_in_service_completed_construction_not_classified', 'electric', pd.NA, pd.NA), OffByFactoid('core_ferc1__yearly_utility_plant_summary_sched200', 'utility_plant_in_service_classified_and_property_under_capital_leases', 'electric', pd.NA, pd.NA, 'core_ferc1__yearly_utility_plant_summary_sched200', 'utility_plant_in_service_property_under_capital_leases', 'electric', pd.NA, pd.NA), OffByFactoid('core_ferc1__yearly_utility_plant_summary_sched200', 'depreciation_utility_plant_in_service', 'electric', pd.NA, pd.NA, 'core_ferc1__yearly_utility_plant_summary_sched200', 'amortization_of_other_utility_plant_utility_plant_in_service', 'electric', pd.NA, pd.NA)], 'io_manager_key': 'parquet_io_manager'}, {'root_table': 'core_ferc1__yearly_balance_sheet_liabilities_sched110', 'table_names': ['core_ferc1__yearly_balance_sheet_liabilities_sched110', 'core_ferc1__yearly_retained_earnings_sched118'], 'group_metric_checks': EXPLOSION_CALCULATION_TOLERANCES['core_ferc1__yearly_balance_sheet_liabilities_sched110'], 'seed_nodes': [NodeId(table_name='core_ferc1__yearly_balance_sheet_liabilities_sched110', xbrl_factoid='liabilities_and_other_credits', utility_type='total', plant_status=pd.NA, plant_function=pd.NA)], 'off_by_facts': [], 'io_manager_key': 'parquet_io_manager'}]`

## `EXPLOSION_CALCULATION_TOLERANCES = {'core_ferc1__yearly_income_statements_sched114': GroupMetricChecks(groups_to_check=['ungrouped', 'report_year', 'xbrl_factoid', 'utility_id_ferc1'], group_metric_tolerances=GroupMetricTolerances(ungrouped=MetricTolerances(error_frequency=0.02, relative_error_magnitude=0.04, null_calculated_value_frequency=1.0), report_year=MetricTolerances(error_frequency=0.036, relative_error_magnitude=0.048, null_calculated_value_frequency=1.0), xbrl_factoid=MetricTolerances(error_frequency=0.35, relative_error_magnitude=0.17, null_calculated_value_frequency=1.0), utility_id_ferc1=MetricTolerances(error_frequency=0.13, relative_error_magnitude=0.42, null_calculated_value_frequency=1.0))), 'core_ferc1__yearly_balance_sheet_assets_sched110': GroupMetricChecks(groups_to_check=['ungrouped', 'report_year', 'xbrl_factoid', 'utility_id_ferc1'], group_metric_tolerances=GroupMetricTolerances(ungrouped=MetricTolerances(error_frequency=0.011, relative_error_magnitude=0.004, null_calculated_value_frequency=1.0), report_year=MetricTolerances(error_frequency=0.12, relative_error_magnitude=0.12, null_calculated_value_frequency=1.0), xbrl_factoid=MetricTolerances(error_frequency=0.41, relative_error_magnitude=0.22, null_calculated_value_frequency=1.0), utility_id_ferc1=MetricTolerances(error_frequency=0.27, relative_error_magnitude=0.4, null_calculated_value_frequency=1.0))), 'core_ferc1__yearly_balance_sheet_liabilities_sched110': GroupMetricChecks(groups_to_check=['ungrouped', 'report_year', 'xbrl_factoid', 'utility_id_ferc1'], group_metric_tolerances=GroupMetricTolerances(ungrouped=MetricTolerances(error_frequency=0.048, relative_error_magnitude=0.019, null_calculated_value_frequency=1.0), report_year=MetricTolerances(error_frequency=0.048, relative_error_magnitude=0.05, null_calculated_value_frequency=1.0), xbrl_factoid=MetricTolerances(error_frequency=0.65, relative_error_magnitude=0.17, null_calculated_value_frequency=1.0), utility_id_ferc1=MetricTolerances(error_frequency=0.063, relative_error_magnitude=0.16, null_calculated_value_frequency=1.0)))}`

## `MANUAL_DBF_METADATA_FIXES = {'less_noncurrent_portion_of_allowances': {'dbf2020_row_number': 53, 'dbf2020_table_name': 'f1_comp_balance_db', 'dbf2020_row_literal': '(Less) Noncurrent Portion of Allowances'}, 'less_derivative_instrument_assets_long_term': {'dbf2020_row_number': 64, 'dbf2020_table_name': 'f1_comp_balance_db', 'dbf2020_row_literal': '(Less) Long-Term Portion of Derivative Instrument Assets (175)'}, 'less_derivative_instrument_assets_hedges_long_term': {'dbf2020_row_number': 66, 'dbf2020_table_name': 'f1_comp_balance_db', 'dbf2020_row_literal': '(Less) Long-Term Portion of Derivative Instrument Assets - Hedges (176)'}, 'less_long_term_portion_of_derivative_instrument_liabilities': {'dbf2020_row_number': 51, 'dbf2020_table_name': 'f1_bal_sheet_cr', 'dbf2020_row_literal': '(Less) Long-Term Portion of Derivative Instrument Liabilities'}, 'less_long_term_portion_of_derivative_instrument_liabilities_hedges': {'dbf2020_row_number': 53, 'dbf2020_table_name': 'f1_bal_sheet_cr', 'dbf2020_row_literal': '(Less) Long-Term Portion of Derivative Instrument Liabilities-Hedges'}, 'other_miscellaneous_operating_revenues': {'dbf2020_row_number': 25, 'dbf2020_table_name': 'f1_elctrc_oper_rev', 'dbf2020_row_literal': ''}, 'amortization_limited_term_electric_plant': {'dbf2020_row_number': pd.NA, 'dbf2020_table_name': 'f1_dacs_epda', 'dbf2020_row_literal': 'Amortization of Limited Term Electric Plant (Account 404) (d)'}, 'amortization_other_electric_plant': {'dbf2020_row_number': pd.NA, 'dbf2020_table_name': 'f1_dacs_epda', 'dbf2020_row_literal': 'Amortization of Other Electric Plant (Acc 405) (e)'}, 'depreciation_amortization_total': {'dbf2020_row_number': pd.NA, 'dbf2020_table_name': 'f1_dacs_epda', 'dbf2020_row_literal': 'Total (f)'}, 'depreciation_expense': {'dbf2020_row_number': pd.NA, 'dbf2020_table_name': 'f1_dacs_epda', 'dbf2020_row_literal': 'Depreciation Expense (Account 403) (b)'}, 'depreciation_expense_asset_retirement': {'dbf2020_row_number': pd.NA, 'dbf2020_table_name': 'f1_dacs_epda', 'dbf2020_row_literal': 'Depreciation Expense for Asset Retirement Costs (Account 403.1) (c)'}}`

Manually compiled metadata from DBF-only or PUDL-generated xbrl\_factios.

Note: the factoids beginning with "less" here could be removed after a transition of expectations from assuming the calculation components in any given explosion is a tree structure to being a dag. These xbrl\_factoids were added in `transform.ferc1` and could be removed upon this transition.

## `_idx_checks = [make_idx_check(spec) for spec in check_specs]`

## `_tag_checks = [make_check_tag_propagation(spec) for spec in check_specs_detailed_tables_tags] + [make_check_correction_tags(spec) for spec in check_specs_detailed_tables_tags]`

## `check_specs = [Ferc1DetailedCheckSpec(name='out_ferc1__yearly_rate_base_check_spec', asset='out_ferc1__yearly_rate_base', idx=['report_year', 'utility_id_ferc1', 'xbrl_factoid', 'utility_type', 'plant_function', 'plant_status', 'table_name', 'is_disaggregated_utility_type']), Ferc1DetailedCheckSpec(name='out_ferc1__yearly_detailed_balance_sheet_assets_check_spec', asset='out_ferc1__yearly_detailed_balance_sheet_assets', idx=['report_year', 'utility_id_ferc1', 'xbrl_factoid', 'utility_type', 'plant_function', 'plant_status']), Ferc1DetailedCheckSpec(name='out_ferc1__yearly_detailed_balance_sheet_liabilitiess_check_spec', asset='out_ferc1__yearly_detailed_balance_sheet_liabilities', idx=['report_year', 'utility_id_ferc1', 'xbrl_factoid', 'utility_type']), Ferc1DetailedCheckSpec(name='out_ferc1__yearly_detailed_income_statements_check_spec', asset='out_ferc1__yearly_detailed_income_statements', idx=['report_year', 'utility_id_ferc1', 'xbrl_factoid', 'utility_type', 'plant_function'])]`

## `check_specs_detailed_tables_tags = [{'asset': 'out_ferc1__yearly_detailed_balance_sheet_assets', 'tag_columns': ['in_rate_base', 'utility_type']}, {'asset': 'out_ferc1__yearly_detailed_balance_sheet_liabilities', 'tag_columns': ['in_rate_base']}]`

## `exploded_ferc1_assets = create_exploded_table_assets()`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `out_ferc1_assets = [ferc1_output_asset_factory(table) for table in ['yearly_purchased_power_and_exchanges_sched326', 'yearly_plant_in_service_sched204', 'yearly_balance_sheet_assets_sched110', 'yearly_balance_sheet_liabilities_sched110', 'yearly_cash_flows_sched120', 'yearly_depreciation_summary_sched336', 'yearly_depreciation_factors_sched336', 'yearly_energy_dispositions_sched401', 'yearly_energy_sources_sched401', 'yearly_operating_expenses_sched320', 'yearly_operating_revenues_sched300', 'yearly_depreciation_changes_sched219', 'yearly_depreciation_by_function_sched219', 'yearly_sales_by_rate_schedules_sched304', 'yearly_income_statements_sched114', 'yearly_other_regulatory_assets_sched232', 'yearly_other_regulatory_liabilities_sched278', 'yearly_retained_earnings_sched118', 'yearly_transmission_lines_sched422', 'yearly_utility_plant_summary_sched200']]`

## `Exploder`

Get unique, granular datapoints from a set of related, nested FERC1 tables.

The controlling method of this class which executes its primary function is [`boom`](<#pudl.output.ferc1.Exploder.boom>).

### `calc_idx`

Primary key columns for calculations in this explosion.

### `calculation_components_xbrl_ferc1 = calculation_components_xbrl_ferc1`

### `calculation_forest`

Construct a calculation forest based on class attributes.

### `dimensions`

Get all of the column names for the other dimensions.

### `exploded_calcs`

Remove any calculation components that aren't relevant to the explosion.

At the end of this process several things should be true:

- Only parents with table\_name in the explosion tables should be retained.
- All calculations in which *any* components were outside of the tables in the explosion should be turned into leaves -- i.e. they should be replaced with a single calculation component filled with NA values.
- Every remaining calculation component must also appear as a parent (if it is a leaf, then it will have a single null calculation component)
- There should be no records where only one of table\_name or xbrl\_factoid are null. They should either both or neither be null.
- table\_name\_parent and xbrl\_factoid\_parent should be non-null.

### `exploded_meta`

Combine a set of interrelated tables' metadata for use in [`Exploder`](<#pudl.output.ferc1.Exploder>).

Any calculations containing components that are part of tables outside the set of exploded tables will be converted to reported values with an empty calculation. Then we verify that all referenced calculation components actually appear as their own records within the concatenated metadata dataframe.

### `exploded_pks`

Get the joint primary keys of the exploded tables.

### `group_metric_checks = group_metric_checks`

### `metadata_xbrl_ferc1 = metadata_xbrl_ferc1`

### `off_by_facts = off_by_facts`

### `root_table = root_table`

### `seed_nodes = seed_nodes`

### `table_names = table_names`

### `tags = tags`

### `value_col`

Get the value column for the exploded tables.

### `add_sizable_minority_corrections(calculated_df)`

Identify and fix the utilities that report calcs off-by one other fact.

We noticed that there are a sizable minority of utilities that report some calculated values with a different set of child subcomponents. Our tooling for these calculation expects all utilities to report in the same manner. So we have identified the handful of worst calculable `xbrl_factoid` offenders in `self.off_by_facts`. This method identifies data corrections for those `self.off_by_facts` and adds them into the exploded data table.

The data corrections are identified by calculating the absolute difference between the reported value and calculable value from the standard set of subcomponents (via [`pudl.transform.ferc1.calculate_values_from_components`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/ferc1.html#pudl.transform.ferc1.calculate_values_from_components>)) and finding the child factoids that have (approximately) the same value as the absolute difference. This indicates that the calculable parent factoid is off by that corresponding child fact.

We merge candidates on the report\_year and utility\_id\_ferc1 keys restricting the candidate pool to a single utility-year. Then we compare the reported values with [`numpy.isclose`](<https://numpy.org/doc/stable/reference/generated/numpy.isclose.html#numpy.isclose>) using an absolute tolerance of $5. `np.isclose`'s default *relative* tolerance is far too loose at the scale of these balances (hundreds of thousands to billions of dollars).

The $5 absolute tolerance is empirically informed, and not related to the noise from floating point values. Across the full candidate pool, we find additional unique matches increase relatively rapidly up to a delta of \~$5, and then level off between $5 and a few thousand dollars. At larger deltas unrelated pairs of records start matching. Every candidate with a delta up to $5 pairs a large-magnitude value (tens of thousands to billions of dollars) with a small absolute gap, consistent with a rounding or trivial reporting difference between the two reported schedules, not a coincidental collision. Up to deltas of even thousands of dollars, no not-close row ever matches more than one off-by candidate, which would be the expected signature of spurious matches if they occurred.

Relatedly, [`add_sizable_minority_corrections_to_calcs`](<#pudl.output.ferc1.Exploder.add_sizable_minority_corrections_to_calcs>) adds these `self.off_by_facts` to `self.exploded_calcs`.

### `add_sizable_minority_corrections_to_calcs(exploded_calcs)`

Add correction calculation records for the sizable fuck up utilities.

### `boom(tables_to_explode)`

Explode a set of nested tables.

There are seven main stages of this process:

1. Prep all of the individual tables for explosion (via [`prep_table_to_explode`](<#pudl.output.ferc1.Exploder.prep_table_to_explode>)).
2. Concatenate all of the tables together (via [`initial_explosion_concatenation`](<#pudl.output.ferc1.Exploder.initial_explosion_concatenation>)).
3. Manage specific calculated values when a sizable minority of utilities report in a non-standard way (via [`add_sizable_minority_corrections`](<#pudl.output.ferc1.Exploder.add_sizable_minority_corrections>)).
4. Reconcile the inter-table calculations (via [`reconcile_intertable_calculations`](<#pudl.output.ferc1.Exploder.reconcile_intertable_calculations>))
5. Annotate the data with additional metadata (via [`XbrlCalculationForestFerc1.annotated_forest`](<#pudl.output.ferc1.XbrlCalculationForestFerc1.annotated_forest>)).
6. Identify the most granular `xbrl_factoids` (via [`XbrlCalculationForestFerc1.leafy_meta`](<#pudl.output.ferc1.XbrlCalculationForestFerc1.leafy_meta>)).
7. Reconcile a calculation of least granular records using the most granular records (i.e. the seed to leaves calculation) (not yet implemented).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `tables_to_explode` | `dict[str, DataFrame]` | dictionary of table name (key) to transformed table (value). | *required* |

### `calculate_intertable_non_total_calculations(exploded)`

Calculate the inter-table non-total calculable xbrl\_factoids.

### `initial_explosion_concatenation(tables_to_explode)`

Concatenate all of the tables for the explosion.

Merge in some basic pieces of the each table's metadata and add `table_name`. At this point in the explosion, there will be a lot of duplicaiton in the output.

### `prep_table_to_explode(table_name, table_df)`

Assign table name and rename factoid column in preparation for explosion.

### `reconcile_intertable_calculations(exploded)`

Generate calculated values for inter-table calculated factoids.

This function sums components of calculations for a given factoid when the components originate entirely or partially outside of the table. It also accounts for components that only sum to a factoid within a particular dimension (e.g., for an electric utility or for plants whose plant\_function is "in\_service"). This returns a dataframe with a "calculated\_value" column.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `exploded` | `DataFrame` | concatenated tables for table explosion. | *required* |

## `ExplosionArgs`

Bases: `TypedDict`

Keyword arguments for [`exploded_table_asset_factory`](<#pudl.output.ferc1.exploded_table_asset_factory>).

### `group_metric_checks`

### `io_manager_key`

### `off_by_facts`

### `root_table`

### `seed_nodes`

### `table_names`

## `Ferc1DetailedCheckSpec`

Define some simple checks that can run on FERC 1 assets.

### `asset`

### `idx`

### `name`

## `NodeId`

Bases: `NamedTuple`

The primary keys which identify a node in a calculation tree.

Since NodeId is just a [`NamedTuple`](<https://docs.python.org/3/library/typing.html#typing.NamedTuple>) a list of NodeId instances can also be used to index into a [`pandas.DataFrame`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame>) that uses these fields as its index. This is convenient since many `networkx` functions and methods return iterable containers of graph nodes, which can be turned into lists and used directly to index into dataframes.

The additional dimensions (`utility_type`, `plant_status`, and `plant_function`) each have a small number of allowable values, which we could further impose as constraints on the values here using Pydantic if we wanted.

### `plant_function`

### `plant_status`

### `table_name`

### `utility_type`

### `xbrl_factoid`

## `OffByFactoid`

Bases: `NamedTuple`

A calculated factoid which is off by one other factoid.

A factoid where a sizeable majority of utilities are using a non-standard and non-reported calculation to generate it. These calculated factoids are either missing one factoid, or include an additional factoid not included in the FERC metadata. Thus, the calculations are 'off by' this factoid.

### `plant_function`

### `plant_function_off_by`

### `plant_status`

### `plant_status_off_by`

### `table_name`

### `table_name_off_by`

### `utility_type`

### `utility_type_off_by`

### `xbrl_factoid`

### `xbrl_factoid_off_by`

## `XbrlCalculationForestFerc1`

Bases: `BaseModel`

A class for manipulating groups of hierarchically nested XBRL calculations.

We expect that the facts reported in less granular FERC tables like [`core_ferc1__yearly_income_statements_sched114`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-income-statements-sched114>) and [`core_ferc1__yearly_balance_sheet_assets_sched110`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-balance-sheet-assets-sched110>) should be calculable from many individually reported granular values, based on the calculations encoded in the XBRL Metadata, and that these relationships should have a hierarchical tree structure. Several individual values from the less granular tables will appear as root nodes, and the leaves in the tree structure are the individually reported non-calculated values that make them up (i.e. the most granular values). Because the less granular tables have several distinct values in them, composed of disjunct sets of reported values, we have a forest (a group of several trees) rather than a single tree.

The information required to build a calculation forest is most readily found in the [`Exploder.exploded_calcs`](<#pudl.output.ferc1.Exploder.exploded_calcs>). Seed nodes can be used to indicate which nodes should be the root(s) of the tree(s) we want to built.This can be used to prune irrelevant portions of the overall forest out of the exploded metadata. If no seeds are provided, then all of the nodes referenced in the exploded\_calcs input dataframe will be used as seeds.

This class makes heavy use of `networkx` to manage the graph that we build from calculation relationships and relies heavily on `networkx` terminology.

### `annotated_forest`

Annotate the calculation forest with node calculation weights and tags.

The annotated forest should have exactly the same structure as the forest, but with additional data associated with each of the nodes. This method also does some error checking to try and ensure that the weights and tags that are being associated with the forest are internally self-consistent.

We check whether there are multiple different weights associated with the same node in the calculation components. There are a few instances where this is expected, but if there a lot of conflicting weights something is probably wrong.

We check whether any of the nodes that were orphaned (never connected to the graph) or that were pruned in the course of enforcing a forest structure had manually assigned tags (e.g. indicating whether they contribute to rate base). If they do, then the final exploded data table may not capture all of the manually assigned metadata, and we either need to edit the metadata, or figure out why those nodes aren't being included in the final calculation forest.

### `calc_cols = list(NodeId._fields)`

### `edge_attrs`

Construct a dictionary of edge attributes for application to the forest.

The only edge attribute is the calculation component weight.

### `exploded_calcs = pd.DataFrame()`

### `forest`

A pruned version of the seeded digraph that should be one or more trees.

This method contains any special logic that's required to convert the [`seeded_digraph`](<#pudl.output.ferc1.XbrlCalculationForestFerc1.seeded_digraph>) into a collection of trees. The main issue we currently have to deal with is passthrough calculations that we've added to avoid having duplicated calculations in the graph.

In practice this method will probably return a single tree rather than a forest, but a forest with several root nodes might also be appropriate, since the root table may or may not have a top level summary value that includes all underlying calculated values of interest.

### `forest_as_table`

Construct a tabular representation of the calculation forest.

Each generation of nodes, starting with the root(s) of the calculation forest, make up a set of columns in the table. Each set of columns is merged onto

### `forest_leaves`

All leaf nodes in the pruned forest.

### `forest_roots`

Find all roots in the pruned calculation forest.

### `full_digraph`

A digraph of all calculations described by the exploded metadata.

### `full_digraph_leaves`

All leaf nodes in the full digraph.

### `full_digraph_roots`

Find all roots in the full digraph described by the exploded metadata.

### `group_metric_checks = GroupMetricChecks()`

### `leafy_meta`

Identify leaf facts and compile their metadata.

- identify the root and leaf nodes of those minimal trees
- adjust the weights associated with the leaf nodes to equal the product of the weights of all their ancestors.
- Set leaf node tags to be the union of all the tags associated with all of their ancestors.

Leafy metadata in the output dataframe includes:

- The ID of the leaf node itself (this is the index).
- The ID of the root node the leaf is descended from.
- What tags the leaf has inherited from its ancestors.
- The leaf node's xbrl\_factoid\_original
- The weight associated with the leaf, in relation to its root.

### `model_config = ConfigDict(arbitrary_types_allowed=True, ignored_types=(cached_property,))`

### `node_attrs`

Construct a dictionary of node attributes for application to the forest.

Note attributes consist of the manually assigned tags.

### `orphans`

Identify all nodes that appear in the exploded\_calcs but not in the full digraph.

Because we removed the metadata and are now building the tree entirely based on the exploded\_calcs, this should now never produce any orphans and is a bit redundant.

### `parent_cols`

Construct parent\_cols based on the provided calc\_cols.

### `pruned`

List of all nodes that appear in the DAG but not in the pruned forest.

### `root_calculations`

Produce a calculation components dataframe containing only roots and leaves.

This dataframe has a format similar to exploded\_calcs and can be used with the exploded data to verify that the root values can still be correctly calculated from the leaf values.

### `seeded_digraph`

A digraph of all calculations that contribute to the seed values.

Prune the full digraph to contain only those nodes in the [`full_digraph`](<#pudl.output.ferc1.XbrlCalculationForestFerc1.full_digraph>) that are descendants of the seed nodes -- i.e. that are reachable along the directed edges, and thus contribute to the values reported to the XBRL facts associated with the seed nodes.

We compile a list of all the [`NodeId`](<#pudl.output.ferc1.NodeId>) values that should be included in the pruned graph, and then use that list to select a subset of the exploded metadata to pass to [`exploded_calcs_to_digraph`](<#pudl.output.ferc1.XbrlCalculationForestFerc1.exploded_calcs_to_digraph>), so that all of the associated metadata is also added to the pruned graph.

### `seeded_digraph_leaves`

All leaf nodes in the seeded digraph.

### `seeded_digraph_roots`

Find all roots in the seeded digraph.

### `seeds = []`

### `table_names`

Produce the list of tables involved in this explosion.

### `tags = pd.DataFrame()`

### `_add_layers_to_forest_as_table(df)`

Recursively add additional layers of nodes from the forest to the table.

Given a dataframe with one or more set of columns with names corresponding to the components of a NodeId with suffixes of the form \_layerN, identify the children of the nodes in the set of columns with the largest N, and merge them onto the table, recursively until there are no more children to add. Creating a tabular representation of the calculation forest that can be inspected in Excel.

Include inter-layer calculation weights and tags associated with the nodes pre propagation.

### `_get_path_weight(path, graph)`

Multiply all weights along a path together.

### `calc_parents_notna()`

Ensure that parent table\_name and xbrl\_factoid columns are non-null.

### `calcs_have_required_cols()`

Ensure exploded calculations include all required columns.

### `check_conflicting_tags(annotated_forest)`

Check for conflicts between ancestor and descendant tags.

This check should be applied before we have propagated tags via [`propagate_node_attributes`](<#pudl.output.ferc1.XbrlCalculationForestFerc1.propagate_node_attributes>) so we can check conflicts within the tags that we've manually compiled.These kinds of conflicts are probably due to errors in the tagging metadata, and should be investigated.

### `check_lost_tags(lost_nodes)`

Check whether any of the input lost nodes were also tagged nodes.

It is not necessarily a problem if there are "lost" tags. This is mostly here as a debugging tool.

### `exploded_calcs_to_digraph(exploded_calcs)`

Construct [`networkx.DiGraph`](<https://networkx.org/documentation/stable/reference/classes/digraph.html#networkx.DiGraph>) of all calculations in exploded\_calcs.

First we construct a directed graph based on the calculation components. The "parent" or "source" nodes are the results of the calculations, and the "child" or "target" nodes are the individual calculation components. The structure of the directed graph is determined entirely by the primary key columns in the calculation components table.

Then we compile a dictionary of node attributes, based on the individual calculation components in the exploded calcs dataframe.

### `leafy_data(exploded_data, value_col)`

Use the calculation forest to prune the exploded dataframe.

- Drop all rows that don't correspond to either root or leaf facts.
- Verify that the reported root values can still be generated by calculations that only refer to leaf values. (not yet implemented)
- Merge the leafy metadata onto the exploded data, keeping only those rows which refer to the leaf facts.
- Use the leaf weights to adjust the reported data values.

TODO: This method could either live here, or in the Exploder class, which would also have access to exploded\_meta, exploded\_data, and the calculation forest. - Still need to validate the root node calculations.

### `leaves(graph)`

Identify all leaf nodes in a digraph.

### `plot(graph)`

Visualize various stages of the calculation forest.

### `plot_graph(graph)`

Visualize a CalculationForest graph.

### `plot_nodes(nodes)`

Plot a list of nodes based on edges found in exploded\_calcs.

### `propagate_node_attributes(annotated_forest)`

Propagate tags.

Propagate tag values root-ward, leaf-wards & to the \_correction nodes. We propagate the tags root-ward first because we primarily manually compiled tags for the leaf nodes, so we want to send the values for the leafy tags root-ward first before trying to send tags leaf-ward.

### `prune_unrooted(graph)`

Prune those parts of the input graph that aren't reachable from the roots.

Build a table of exploded calculations that includes only those nodes that are part of the input graph, and that are reachable from the roots of the calculation forest. Then use that set of exploded calculations to construct a new graph.

This is complicated by the fact that some nodes may have already been pruned from the input graph, and so when selecting both parent and child nodes from the calculations, we need to make sure that they are present in the input graph, as well as the complete set of calculation components.

### `roots(graph)`

Identify all root nodes in a digraph.

### `seeds_within_bounds()`

Ensure that all seeds are present within exploded\_calcs index.

For some reason this validator is being run before exploded\_calcs has been added to the values dictionary, which doesn't make sense, since "seeds" is defined after exploded\_calcs in the model.

### `single_valued_tags(v, info)`

Ensure all tags have unique values.

### `stepchildren(graph)`

Find all nodes in the graph that have more than one parent.

### `stepparents(graph)`

Find all nodes in the graph with children having more than one parent.

### `tags_cols_notnull(v)`

Ensure all tags have non-null table\_name and xbrl\_factoid.

### `tags_have_required_cols(v, info)`

Ensure tagging dataframe contains all required index columns.

### `unique_associations()`

Ensure parent-child associations in exploded calculations are unique.

## `_aggregatable_dimension_tags(_core_ferc1__table_dimensions, dimension)`

## `_get_tags(file_name, _core_ferc1__table_dimensions)`

Grab tags from a stored CSV file and apply [`make_xbrl_factoid_dimensions_explicit`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/ferc1.html#pudl.transform.ferc1.make_xbrl_factoid_dimensions_explicit>).

## `_out_ferc1__detailed_tags(_core_ferc1__table_dimensions)`

Grab the stored tables of tags and add inferred dimension.

## `_out_ferc1__yearly_plants_utilities(core_pudl__assn_ferc1_pudl_plants, core_pudl__assn_ferc1_pudl_utilities, core_pudl__assn_ferc1_dbf_pudl_utilities, core_pudl__assn_ferc1_xbrl_pudl_utilities)`

A denormalized table containing FERC plant and utility names and IDs.

## `_propagate_tag(annotated_forest, tag_name, propagation_direction)`

Set the tag for nodes when all of its successors or predecessorshave same tag.

This function returns an updated annotated\_forest with tags updated for nodes when all down the tree when all children or parents of a node share the same tag.

## `_propagate_tags_to_corrections(annotated_forest)`

## `add_mean_cap_additions(steam_df)`

Add mean capital additions over lifetime of plant.

## `calc_annual_capital_additions_ferc1(steam_df, window=3)`

Calculate annual capital additions for FERC1 steam records.

Convert the `capex_total` column into annual capital additions. The `capex_total` column is the cumulative capital poured into the plant over time. This function takes the annual difference should generate the annual capital additions. It also want generates a rolling average, to smooth out the big annual fluctuations.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `steam_df` | `DataFrame` | result of `prep_plants_ferc()` | *required* |
| `window` | `int` | number of years for window to generate rolling average. Argument for [`pudl.helpers.generate_rolling_avg`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.generate_rolling_avg>) | `3` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Augemented version of steam\_df with two additional columns: `capex_annual_addition` and `capex_annual_addition_rolling`. |

## `check_for_correction_xbrl_factoids_with_tag(df, propagated_tag)`

Check if any correction records have tags.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | table to check. This should be either the [`out_ferc1__yearly_rate_base`](<#pudl.output.ferc1.out_ferc1__yearly_rate_base>), `exploded_balance_sheet_assets_ferc1` or `exploded_balance_sheet_liabilities_ferc1`. The `exploded_income_statement_ferc1` table does not currently have propagated tags. | *required* |
| `propagated_tag` | `Literal['in_rate_base']` | name of tag. Currently `in_rate_base` is the only propagated tag. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If there are zero correction `xbrl_factoids` in `df` with tags. |

## `check_tag_propagation_compared_to_compiled_tags(df, propagated_tag, _out_ferc1__explosion_tags)`

Check if tags got propagated.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | table to check. This should be either the [`out_ferc1__yearly_rate_base`](<#pudl.output.ferc1.out_ferc1__yearly_rate_base>), `exploded_balance_sheet_assets_ferc1` or `exploded_balance_sheet_liabilities_ferc1`. The `exploded_income_statement_ferc1` table does not currently have propagated tags. | *required* |
| `propagated_tag` | `Literal['in_rate_base']` | name of tag. Currently `in_rate_base` is the only propagated tag. | *required* |
| `_out_ferc1__explosion_tags` | `DataFrame` | manually compiled tags. This table includes tags from many of the explosion tables so we will filter it before checking if the tag was propagated. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If there are more manually compiled tags for the `xbrl_factoids` in `df` than found in `_out_ferc1__explosion_tags`. |
| `AssertionError` | If there are more manually compiled tags for the correction `xbrl_factoids` in `df` than found in `_out_ferc1__explosion_tags`. |

## `create_exploded_table_assets()`

Create a list of exploded FERC Form 1 assets.

Returns:

| Type | Description |
| --- | --- |
| `list[AssetsDefinition]` | A list of `AssetsDefinition` objects where each asset is an exploded FERC Form 1 table. |

## `disaggregate_null_or_total_tag(rate_base_df, tag_col)`

Disaggregate records with an null or total value in the `tag_col`.

We have records in the rate base table with total and/or null values for key tag columns which we want to separate into component parts because the null or total values does not convey a level of detail we want for the rate base table. This is done in two steps:

- [`get_column_value_ratio`](<#pudl.output.ferc1.get_column_value_ratio>): for each `report_year` and `utility_id_ferc1`, get a ratio of all of the `ending_balance` for all of the non-null and non-total tags.
- use this ratio to disaggregate the `ending_balance` from records with total and null tag values across the other tag values.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `rate_base_df` | `DataFrame` | full table of rate base data. | *required* |
| `tag_col` | `str` | column with the tags that contains null or total values to be disaggregated. | *required* |

## `exploded_table_asset_factory(root_table, table_names, seed_nodes, group_metric_checks, off_by_facts, io_manager_key=None)`

Create an exploded table based on a set of related input tables.

## `ferc1_output_asset_factory(table_name)`

Define an output asset for the FERC1 table by adding in utility IDs.

## `get_column_value_ratio(rate_base_df, ratio_idx, column)`

Calculate the percentage of the `ending_balance` within each value in the column.

Make ratio column with a 0-1 value of the sum of `ending_balance` in each of the values in `column` within each `ratio_idx`.

In practice, this was built to be used within [`disaggregate_null_or_total_tag`](<#pudl.output.ferc1.disaggregate_null_or_total_tag>). For each `report_year`, `utility_id_ferc1` and value within the `tag_col` this function will calculate the ratio of `ending_balance`. For example, if the tag column is `utility_type` and utility X has values of electric and gas, this function will calculate what ratio of that utility's annual `ending_balance` is electric and gas.

## `get_core_ferc1_asset_description(asset_name)`

Get the asset description portion of a core FERC FORM 1 asset.

This is useful when programmatically constructing output assets from core assets using asset factories.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `asset_name` | `str` | The name of the core asset. | *required* |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `asset_description` | `str` | The asset description portion of the asset name. |

## `make_check_correction_tags(spec)`

Check the propagation of tags.

## `make_check_tag_propagation(spec)`

Check the propagation of tags.

## `make_idx_check(spec)`

Turn the Ferc1DetailedCheckSpec into an actual Dagster asset check.

## `nodes_to_df(calc_forest, nodes)`

Construct a dataframe from a list of nodes, including their annotations.

NodeIds that are not present in the calculation forest will be ignored.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `calc_forest` | `DiGraph[NodeId]` | A calculation forest made of nodes with "weight" and "tags" data. | *required* |
| `nodes` | `list[NodeId]` | List of [`NodeId`](<#pudl.output.ferc1.NodeId>) values to extract from the calculation forest. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A tabular dataframe representation of the nodes, including their tags, extracted from the calculation forest. |

## `out_ferc1__yearly_all_plants(out_ferc1__yearly_steam_plants_sched402, out_ferc1__yearly_small_plants_sched410, out_ferc1__yearly_hydroelectric_plants_sched406, out_ferc1__yearly_pumped_storage_plants_sched408)`

Combine the steam, small generators, hydro, and pumped storage tables.

While this table may have many purposes, the main one is to prepare it for integration with the EIA Master Unit List (MUL). All subtables included in this output table must have pudl ids. Table prepping involves ensuring that the individual tables can merge correctly (like columns have the same name) both with each other and the EIA MUL.

## `out_ferc1__yearly_hydroelectric_plants_sched406(core_ferc1__yearly_hydroelectric_plants_sched406, _out_ferc1__yearly_plants_utilities)`

Pull a useful dataframe related to the FERC Form 1 hydro plants.

## `out_ferc1__yearly_pumped_storage_plants_sched408(core_ferc1__yearly_pumped_storage_plants_sched408, _out_ferc1__yearly_plants_utilities)`

Pull a dataframe of FERC Form 1 Pumped Storage plant data.

## `out_ferc1__yearly_rate_base(out_ferc1__yearly_detailed_balance_sheet_assets, out_ferc1__yearly_detailed_balance_sheet_liabilities, core_ferc1__yearly_operating_expenses_sched320, core_pudl__assn_ferc1_pudl_utilities)`

Make a table of granular utility rate base data.

This table contains granular data consisting of what utilities can include in their rate bases. This information comes from two core inputs: `out_ferc1__yearly_detailed_balance_sheet_assets` and `out_ferc1__yearly_detailed_balance_sheet_liabilities`. These two detailed tables are generated from seven different core\_ferc1\_\* accounting tables with nested calculations. We chose only the most granular data from these tables. See [`Exploder`](<#pudl.output.ferc1.Exploder>) for more details.

This rate base table also contains one new "cash\_working\_capital" xbrl\_factoid from [`core_ferc1__yearly_operating_expenses_sched320`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-operating-expenses-sched320>) via [`prep_cash_working_capital`](<#pudl.output.ferc1.prep_cash_working_capital>).

We also disaggregate records that have nulls or totals in two of the key columns: `utility_type` and `in_rate_base` via [`disaggregate_null_or_total_tag`](<#pudl.output.ferc1.disaggregate_null_or_total_tag>).

## `out_ferc1__yearly_small_plants_sched410(core_ferc1__yearly_small_plants_sched410, _out_ferc1__yearly_plants_utilities)`

Pull a useful dataframe related to the FERC Form 1 small plants.

## `out_ferc1__yearly_steam_plants_fuel_by_plant_sched402(context, core_ferc1__yearly_steam_plants_fuel_sched402, _out_ferc1__yearly_plants_utilities)`

Summarize FERC fuel data by plant for output.

This is mostly a wrapper around [`pudl.analysis.fuel_by_plant.fuel_by_plant_ferc1`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/fuel_by_plant.html#pudl.analysis.fuel_by_plant.fuel_by_plant_ferc1>) which calculates some summary values on a per-plant basis (as indicated by `utility_id_ferc1` and `plant_name_ferc1`) related to fuel consumption.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `context` |  | Dagster context object | *required* |
| `core_ferc1__yearly_steam_plants_fuel_sched402` | `DataFrame` | Normalized FERC fuel table. | *required* |
| `_out_ferc1__yearly_plants_utilities` | `DataFrame` | Denormalized table of FERC1 plant & utility IDs. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A DataFrame with fuel use summarized by plant. |

## `out_ferc1__yearly_steam_plants_fuel_sched402(core_ferc1__yearly_steam_plants_fuel_sched402, _out_ferc1__yearly_plants_utilities)`

Pull a useful dataframe related to FERC Form 1 fuel information.

This function pulls the FERC Form 1 fuel data, and joins in the name of the reporting utility, as well as the PUDL IDs for that utility and the plant, allowing integration with other PUDL tables. Useful derived values include:

- `fuel_consumed_mmbtu` (total fuel heat content consumed)
- `fuel_consumed_total_cost` (total cost of that fuel)

## `out_ferc1__yearly_steam_plants_sched402(_out_ferc1__yearly_plants_utilities, _out_ferc1__yearly_steam_plants_sched402_with_plant_ids)`

Select and joins some useful fields from the FERC Form 1 steam table.

Select the FERC Form 1 steam plant table entries, add in the reporting utility's name, and the PUDL ID for the plant and utility for readability and integration with other tables that have PUDL IDs. Also calculates `capacity_factor` (based on `net_generation_mwh` & `capacity_mw`)

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `_out_ferc1__yearly_plants_utilities` | `DataFrame` | Denormalized dataframe of FERC Form 1 plants and utilities data. | *required* |
| `_out_ferc1__yearly_steam_plants_sched402_with_plant_ids` | `DataFrame` | The FERC Form 1 steam table with imputed plant IDs to group plants across report years. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A DataFrame containing useful fields from the FERC Form 1 steam table. |

## `prep_cash_working_capital(core_ferc1__yearly_operating_expenses_sched320)`

Extract a new `cash_working_capital` `xbrl_factoid` for the rate base table.

In standard ratemaking processes, utilities are allowed to include working capital - sometimes referred to as cash on hand or cash reverves - in their rate base. A standard ratemaking process considers the available rate-baseable working capital to be one eighth of the average operations and maintenance expense. This function grabs that expense and calculated this new `xbrl_factoid` in preparation to concatenate it with the rest of the assets and liabilities from the detailed rate base data.

`cash_working_capital` is a new `xbrl_factiod` because it is not reported in the FERC1 data, but it is included in rate base so we had to calculate it.

## `replace_dimension_columns_with_aggregatable(df)`

Replace the dimension columns with their aggregatable counterparts.
