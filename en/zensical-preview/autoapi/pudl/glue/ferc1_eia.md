# `pudl.glue.ferc1_eia`

Extract and transform glue tables between FERC Form 1 and EIA 860/923.

FERC1 and EIA report on many of the same plants and utilities, but have no embedded connection. We have combed through the FERC and EIA plants and utilities to generate id's which can connect these datasets. The resulting fields in the PUDL tables are `plant_id_pudl` and `utility_id_pudl`, respectively. This was done by hand in a spreadsheet which is in the `package_data/glue` directory. When mapping plants, we considered a plant a co-located collection of electricity generation equipment. If a coal plant was converted to a natural gas unit, our aim was to consider this the same plant. This module simply reads in the mapping spreadsheet and converts it to a dictionary of dataframes.

Because these mappings were done by hand and for every one of FERC Form 1's thousands of reported plants, we know there are probably some incorrect or incomplete mappings. If you see a `plant_id_pudl` or `utility_id_pudl` mapping that you think is incorrect, please open an issue on our Github!

Note that the PUDL IDs may change over time. They are not guaranteed to be stable. If you need to find a particular plant or utility reliably, you should use its `plant_id_eia`, `utility_id_eia`, or `utility_id_ferc1`.

Another note about these id's: these id's map our definition of plants, which is not the most granular level of plant unit. The generators are typically the smaller, more interesting unit. FERC does not typically report in units (although it sometimes does), but it does often break up gas units from coal units. EIA reports on the generator and boiler level. When trying to use these PUDL id's, consider the granularity that you desire and the potential implications of using a co-located set of plant infrastructure as an id.

## `GENERIC_FERC1_PLANT_TABLES = ('core_ferc1__yearly_hydroelectric_plants_sched406', 'core_ferc1__yearly_small_plants_sched410', 'core_ferc1__yearly_pumped_storage_plants_sched408', 'core_ferc1__yearly_steam_plants_sched402', 'core_ferc1__yearly_steam_plants_fuel_sched402')`

FERC1 tables used to compile the full raw list of FERC1 plants for ID mapping.

Transformed using [`GenericPlantFerc1TableTransformer`](<#pudl.glue.ferc1_eia.GenericPlantFerc1TableTransformer>) rather than the real per-table transformers, since plants that haven't been manually assigned a `plant_id_pudl` yet would otherwise fail the real transformers' FK/validity checks.

## `MAX_LOST_PLANTS_EIA = 50`

## `MAX_LOST_UTILS_EIA = 10`

## `MIN_PLANT_CAPACITY_MW = 5.0`

## `PUDL_ID_MAP_XLSX = PUDL_PACKAGE_DATA_PATH / 'glue' / 'pudl_id_mapping.xlsx'`

Path to the PUDL ID mapping sheet with the plant map.

## `UTIL_ID_FERC_MAP_CSV = PUDL_PACKAGE_DATA_PATH / 'glue' / 'utility_id_ferc1.csv'`

Path to the PUDL-assign FERC1 utility ID mapping CSV.

## `UTIL_ID_PUDL_MAP_CSV = PUDL_PACKAGE_DATA_PATH / 'glue' / 'utility_id_pudl.csv'`

Path to the PUDL utility ID mapping CSV.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `GenericPlantFerc1TableTransformer`

Bases: `Ferc1AbstractTableTransformer`

Generic plant table transformer.

Intended for use in compiling all plant names for manual ID mapping.

### `table_id = table_id`

### `drop_invalid_rows(df, params=None)`

Add required valid columns before running standard drop\_invalid\_rows.

This parent classes' method drops the whole df if all of the `require_valid_columns` don't exist in the df. For the glue tests only, we add in empty required columns because we know that the real ETL adds columns during the full transform step.

### `transform(raw_dbf_dfs, raw_xbrl_dfs)`

Only apply the generic `transform_start`.

### `transform_main(df)`

Basic name normalization and dropping of invalid rows.

## `compile_plants_ferc1_raw(plant_dfs)`

Compile a full list of raw FERC1 plants for manual ID mapping.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `plant_dfs` | `list[DataFrame]` | one dataframe per table in [`GENERIC_FERC1_PLANT_TABLES`](<#pudl.glue.ferc1_eia.GENERIC_FERC1_PLANT_TABLES>), each produced by [`GenericPlantFerc1TableTransformer`](<#pudl.glue.ferc1_eia.GenericPlantFerc1TableTransformer>). | *required* |

## `get_core_eia923_plant_id_tables()`

Get the names of core\_eia923 tables that contain plant\_id\_eia.

This is a purely metadata-based lookup (no data is read) so it can be used at Dagster asset-definition time to build a dynamic set of upstream dependencies.

## `get_core_eia923_plant_ids(eia923_dfs)`

Compile Plant IDs for all plants that appear in core EIA-923 tables.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `eia923_dfs` | `dict[str, DataFrame]` | mapping of table name to DataFrame for every table named by [`get_core_eia923_plant_id_tables`](<#pudl.glue.ferc1_eia.get_core_eia923_plant_id_tables>). | *required* |

## `get_mapped_plants_eia()`

Get a list of all EIA plants that have been assigned PUDL Plant IDs.

Read in the list of already mapped EIA plants from the FERC 1 / EIA plant and utility mapping spreadsheet kept in the package\_data.

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A DataFrame listing the plant\_id\_eia and plant\_name\_eia values for every EIA plant which has already been assigned a PUDL Plant ID. |

## `get_missing_ids(ids_left, ids_right, id_cols)`

Identify IDs that are missing from the left df but show up in the right df.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `ids_left` | `DataFrame` | table which contains `id_cols` to be used as left table in join. | *required* |
| `ids_right` | `DataFrame` | table which contains `id_cols` to be used as left table in join. | *required* |
| `id_cols` | `list[str]` | list of ID column(s) | *required* |

Returns:

| Type | Description |
| --- | --- |
| `Index` | index of unique values in `id_cols` that exist in `ids_right` but not `ids_left`. |

## `get_plant_map()`

Read in the manual FERC to EIA plant mapping data.

## `get_util_ids_eia_unmapped(out_eia__yearly_utilities, out_eia__yearly_generators, utilities_eia_mapped, eia923_plant_ids, util_recent_cap)`

Get a list of all the EIA Utilities in the PUDL DB without PUDL IDs.

Identify any EIA Utility that appears in the data but does not have a utility\_id\_pudl associated with it in our ID mapping spreadsheet. Label some of those utilities for potential linkage to FERC 1 utilities, but only if they have plants which report data somewhere in the EIA-923 data tables. For those utilities that do have plants reporting in EIA-923, sum up the total capacity of all of their plants and include that in the output dataframe so that we can effectively prioritize mapping them.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `out_eia__yearly_utilities` | `DataFrame` | the output EIA utilities table. | *required* |
| `out_eia__yearly_generators` | `DataFrame` | the output EIA generators table. | *required* |
| `utilities_eia_mapped` | `DataFrame` | the core\_pudl\_\_assn\_eia\_pudl\_utilities glue table. | *required* |
| `eia923_plant_ids` | `set` | set of all plant\_id\_eia values that appear in the core EIA-923 tables, from [`get_core_eia923_plant_ids`](<#pudl.glue.ferc1_eia.get_core_eia923_plant_ids>). | *required* |
| `util_recent_cap` | `Series` | total generation capacity by utility in the most recent reported year, from [`get_utility_most_recent_capacity`](<#pudl.glue.ferc1_eia.get_utility_most_recent_capacity>). | *required* |

## `get_util_ids_ferc1_raw_dbf(ferc1_engine_dbf)`

Grab the utility ids (reported as `respondent_id`) in the FERC1 DBF database.

## `get_util_ids_ferc1_raw_xbrl(ferc1_engine_xbrl)`

Grab the utility ids (reported as `entity_id`) in the FERC1 XBRL database.

## `get_utility_map_ferc1()`

Read in the manual XBRL to DBF FERC1 utility mapping data.

## `get_utility_map_pudl()`

Read in the manual FERC to EIA utility mapping data.

## `get_utility_most_recent_capacity(core_eia860__scd_generators)`

Calculate total generation capacity by utility in most recent reported year.

## `glue(ferc1=False, eia=False)`

Generates a dictionary of dataframes for glue tables between FERC1, EIA.

That data is primarily stored in the plant\_output and utility\_output tabs of package\_data/glue/pudl\_id\_mapping.xlsx in the repository. There are a total of seven relations described in this data:

```text
- utilities: Unique id and name for each utility for use across the
  PUDL DB.
- plants: Unique id and name for each plant for use across the PUDL DB.
- core_pudl__assn_eia_pudl_utilities: EIA operator ids and names attached to a PUDL
  utility id.
- core_pudl__assn_eia_pudl_plants: EIA plant ids and names attached to a PUDL plant id.
- utilities_ferc: FERC respondent ids & names attached to a PUDL
  utility id.
- plants_ferc: A combination of FERC plant names and respondent ids,
  associated with a PUDL plant ID. This is necessary because FERC does
  not provide plant ids, so the unique plant identifier is a
  combination of the respondent id and plant name.
- core_pudl__assn_utilities_plants: An association table which describes which plants
  have relationships with what utilities. If a record exists in this
  table then combination of PUDL utility id & PUDL plant id does have
  an association of some kind. The nature of that association is
  somewhat fluid, and more scrutiny will likely be required for use in
  analysis.
```

Presently, the 'glue' tables are a very basic piece of infrastructure for the PUDL DB, because they contain the primary key fields for utilities and plants in FERC1.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `ferc1` | `bool` | Are we ingesting FERC Form 1 data? | `False` |
| `eia` | `bool` | Are we ingesting EIA data? | `False` |

Returns:

| Type | Description |
| --- | --- |
|  | A dictionary of glue table DataFrames. |

## `label_missing_ids_for_manual_mapping(missing_ids, label_df)`

Label unmapped IDs for manual mapping.

## `label_plants_eia(out_eia__yearly_plants, out_eia__yearly_generators)`

Label plants with columns helpful in manual mapping.

## `label_utilities_ferc1_dbf(core_pudl__assn_ferc1_dbf_pudl_utilities, util_ids_ferc1_raw_dbf)`

Get the DBF FERC1 utilities with their names.

## `label_utilities_ferc1_xbrl(core_pudl__assn_ferc1_xbrl_pudl_utilities, util_ids_ferc1_raw_xbrl)`

Get the XBRL FERC1 utilities with their names.
