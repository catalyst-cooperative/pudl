# `pudl.dagster.assets.core.unmapped_ids`

Dagster assets identifying FERC1/EIA plant & utility IDs missing manual mapping.

FERC Form 1 and EIA plants and utilities are linked together using a manually curated ID mapping spreadsheet (see [`pudl.glue.ferc1_eia`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/glue/ferc1_eia.html#pudl.glue.ferc1_eia>)). As new years of data are added, new plants and utilities show up that haven't been manually mapped yet. The assets defined here identify those unmapped IDs so they can be reviewed and added to the mapping spreadsheet -- see [PUDL ID Mapping](<https://docs.catalyst.coop/pudl/en/latest/dev/pudl_id_mapping.html>) for the overall process.

We expect these assets to always be empty in a healthy ETL run; the asset checks registered against them in [`pudl.dagster.asset_checks`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/asset_checks.html#pudl.dagster.asset_checks>) fail the run if any of them contain rows. Each is also written out as a CSV under `$PUDL_OUTPUT` so the unmapped IDs are easy to find and use when updating the mapping spreadsheet.

These CSVs are development-only artifacts: they should show up in the raw build outputs on `builds.catalyst.coop`, but must never reach the public S3/GCS buckets or Zenodo releases. `pudl.deploy.pudl.prepare_outputs_for_distribution` excludes them from public distribution by matching the `missing_*.csv` filename pattern, so every output asset name defined here must keep that `missing_` prefix.

## `UNMAPPED_ID_ASSET_NAMES = ('missing_plant_id_pudl_in_plants_ferc1', 'missing_plants_in_plants_ferc1', 'missing_plants_in_plants_eia', 'missing_utility_id_pudl_in_utilities_ferc1', 'missing_utility_id_ferc1_in_utilities_ferc1_dbf', 'missing_utility_id_ferc1_in_utilities_ferc1_xbrl', 'missing_utility_id_ferc1_in_plants_ferc1', 'missing_utility_id_ferc1_xbrl_in_raw_xbrl', 'missing_utility_id_ferc1_dbf_in_raw_dbf', 'missing_utility_id_eia_in_utilities_eia')`

Names of every unmapped-ID output asset, for use in [`pudl.dagster.asset_checks`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/asset_checks.html#pudl.dagster.asset_checks>).

## `_eia923_plant_id_tables = glue_ferc1_eia.get_core_eia923_plant_id_tables()`

## `_generic_ferc1_plant_transform_assets = [ferc1_transform_asset_factory(table_name, partial(glue_ferc1_eia.GenericPlantFerc1TableTransformer, table_id=TableIdFerc1(table_name)), convert_dtypes=False, name=f'_ferc1_generic__{table_name}', io_manager_key='io_manager') for table_name in glue_ferc1_eia.GENERIC_FERC1_PLANT_TABLES]`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_eia923_plant_ids(**eia923_dfs)`

All `plant_id_eia` values that appear in the core EIA-923 tables.

## `_lower_strings(df)`

Lower-case all string values so case differences don't break ID matching.

## `_plants_ferc1_raw(**generic_plant_tables)`

All raw FERC1 plants across DBF & XBRL, compiled for manual ID mapping.

## `_util_ids_ferc1_raw_dbf(context)`

Utility IDs reported in the raw FERC1 DBF database, for manual ID mapping.

## `_util_ids_ferc1_raw_xbrl(context)`

Utility IDs reported in the raw FERC1 XBRL database, for manual ID mapping.

## `_write_unmapped_ids_csv(context, name, df)`

Write an unmapped-IDs dataframe to `$PUDL_OUTPUT` as a CSV for manual mapping.

## `unmapped_plants(context, core_pudl__entity_plants_pudl, core_pudl__assn_ferc1_pudl_plants, core_pudl__assn_eia_pudl_plants, _plants_ferc1_raw, out_eia__yearly_plants, out_eia__yearly_generators)`

Identify FERC1 & EIA plants that appear in the data but aren't PUDL-mapped.

## `unmapped_utilities(context, core_pudl__entity_utilities_pudl, core_pudl__assn_ferc1_pudl_utilities, core_pudl__assn_ferc1_dbf_pudl_utilities, core_pudl__assn_ferc1_xbrl_pudl_utilities, core_pudl__assn_ferc1_pudl_plants, core_pudl__assn_eia_pudl_utilities, _util_ids_ferc1_raw_dbf, _util_ids_ferc1_raw_xbrl, out_eia__yearly_utilities, out_eia__yearly_generators, _eia923_plant_ids, core_eia860__scd_generators)`

Identify FERC1 & EIA utilities that appear in the data but aren't PUDL-mapped.
