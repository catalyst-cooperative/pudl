# `pudl.analysis.service_territory`

Compile historical utility and balancing area territories.

Use the mapping of utilities to counties, and balancing areas to utilities, available within the EIA 861, in conjunction with the US Census geometries for counties, to infer the historical spatial extent of utility and balancing area territories. Output the resulting geometries for use in other applications.

## `CALC_CRS = 'ESRI:102003'`

## `MAP_CRS = 'EPSG:3857'`

## `_ENTITY_TYPES = ['balancing_authority', 'utility']`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `service_territory_eia861_assets = [service_territory_asset_factory(entity_type=entity, io_manager_key='parquet_io_manager') for entity in _ENTITY_TYPES]`

## `_save_geoparquet(gdf, entity_type, dissolve, limit_by_state, output_dir=None)`

Save utility or balancing authority service territory geometries to GeoParquet.

In order to prevent the geometry data from exceeding the 2GB maximum size of an Arrow object, we need to keep the row groups small. Sort the dataframe by the primary key columns to minimize the number of values in any row group. Output filename is constructed based on input arguments.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gdf` | `GeoDataFrame` | GeoDataframe containing utility or balancing authority geometries. | *required* |
| `entity_type` | `Literal['utility', 'balancing_authority']` | string indicating whether we're outputting utility or balancing authority geometries. | *required* |
| `dissolve` | `bool` | Whether the individual county geometries making up the service territories have been merged together. Used to construct filename. | *required* |
| `limit_by_state` | `bool` | Whether service territories have been limited to include only counties in states where the utilities reported sales. Used to construct filename. | *required* |
| `output_dir` | `Path \| None` | Path to the directory where the GeoParquet file will be written. | `None` |

## `add_geometries(df, census_gdf, dissolve=False, dissolve_by=None)`

Merge census geometries into dataframe on county\_id\_fips, optionally dissolving.

Merge the US Census county-level geospatial information into the DataFrame df based on the the column county\_id\_fips (in df), which corresponds to the column GEOID10 in census\_gdf. Also bring in the population and area of the counties, summing as necessary in the case of dissolved geometries.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | A DataFrame containing a county\_id\_fips column. | *required* |
| `census_gdf` | `GeoDataFrame` | A GeoDataFrame based on the US Census demographic profile (DP1) data at county resolution, with the original column names as published by US Census. | *required* |
| `dissolve` | `bool` | If True, dissolve individual county geometries into larger service territories. | `False` |
| `dissolve_by` | `list[str] \| None` | The columns to group by in the dissolve. For example, dissolve\_by=\["report\_date", "utility\_id\_eia"\] might provide annual utility service territories, while \["report\_date", "balancing\_authority\_id\_eia"\] would provide annual balancing authority territories. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `GeoDataFrame` | A GeoDataFrame with the merged census geometries. |

## `compile_geoms(core_eia861__yearly_balancing_authority, core_eia861__assn_balancing_authority, out_eia__yearly_utilities, core_eia861__yearly_service_territory, core_eia861__assn_utility, census_counties, entity_type, save_format, output_dir=None, dissolve=False, limit_by_state=True, years=[])`

Compile all available utility or balancing authority geometries.

Returns a geoparquet file, geopandas GeoDataFrame or a pandas DataFrame with the geometry column removed depending on the value of the save\_format parameter. By default, this returns only counties with observed EIA 861 data for a utility or balancing authority, with geometries available at the county level.

## `get_territory_fips(ids, assn, assn_col, core_eia861__yearly_service_territory, limit_by_state=True)`

Compile county FIPS codes associated with an entity's service territory.

For each entity identified by ids, look up the set of counties associated with that entity on an annual basis. Optionally limit the set of counties to those within states where the selected entities reported activity elsewhere within the EIA 861 data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `ids` | `Iterable[int]` | A collection of EIA utility or balancing authority IDs. | *required* |
| `assn` | `DataFrame` | Association table, relating `report_date`, `state`, and `utility_id_eia` to each other, as well as the column indicated by `assn_col` -- if it's not `utility_id_eia`. | *required* |
| `assn_col` | `str` | Label of the dataframe column in `assn` that contains the ID of the entities of interest. Should probably be either `balancing_authority_id_eia` or `utility_id_eia`. | *required* |
| `core_eia861__yearly_service_territory` | `DataFrame` | The EIA 861 Service Territory table. | *required* |
| `limit_by_state` | `bool` | Whether to require that the counties associated with the balancing authority are inside a state that has also been seen in association with the balancing authority and the utility whose service territory contains the county. | `True` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A table associating the entity IDs with a collection of counties annually, identifying counties both by name and county\_id\_fips (both state and state\_id\_fips are included for clarity). |

## `get_territory_geometries(ids, assn, assn_col, core_eia861__yearly_service_territory, census_gdf, limit_by_state=True, dissolve=False)`

Compile service territory geometries based on county\_id\_fips.

Calls `get_territory_fips` to generate the list of counties associated with each entity identified by `ids`, and then merges in the corresponding county geometries from the US Census DP1 data passed in via `census_gdf`.

Optionally dissolve all of the county level geometries into a single geometry for each combination of entity and year.

> [!NOTE]
>
> Dissolving geometires is a costly operation, and may take half an hour or more if you are processing all entities for all years. Dissolving also means that all the per-county information will be lost, rendering the output inappropriate for use in many analyses. Dissolving is mostly useful for generating visualizations.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `ids` | `Iterable[int]` | A collection of EIA balancing authority IDs. | *required* |
| `assn` | `DataFrame` | Association table, relating `report_date`, `state`, and `utility_id_eia` to each other, as well as the column indicated by `assn_col` -- if it's not `utility_id_eia`. | *required* |
| `assn_col` | `str` | Label of the dataframe column in `assn` that contains the ID of the entities of interest. Should probably be either `balancing_authority_id_eia` or `utility_id_eia`. | *required* |
| `core_eia861__yearly_service_territory` | `DataFrame` | The EIA 861 Service Territory table. | *required* |
| `census_gdf` | `GeoDataFrame` | The US Census DP1 county-level geometries. | *required* |
| `limit_by_state` | `bool` | Whether to require that the counties associated with the balancing authority are inside a state that has also been seen in association with the balancing authority and the utility whose service territory contains the county. | `True` |
| `dissolve` | `bool` | If False, each record in the compiled territory will correspond to a single county, with a county-level geometry, and there will be many records enumerating all the counties associated with a given balancing\_authority\_id\_eia in each year. If dissolve=True, all of the county-level geometries for each utility in each year will be merged together ("dissolved") resulting in a single geometry and record for each balancing\_authority-year. | `False` |

Returns:

| Type | Description |
| --- | --- |
| `GeoDataFrame` | A GeoDataFrame with service territory geometries for each entity. |

## `plot_all_territories(gdf, report_date, respondent_type=('balancing_authority', 'utility'), color='black', alpha=0.25)`

Plot all of the planning areas of a given type for a given report date.

> [!NOTE]
>
> **Todo**
>
> This function needs to be made more general purpose, and less entangled with the FERC 714 data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gdf` | `GeoDataFrame` | GeoDataFrame containing planning area geometries, organized by `respondent_id_ferc714` and `report_date`. | *required* |
| `report_date` | `str` | A string representing a datetime that indicates what year's planning areas should be displayed. | *required* |
| `respondent_type` | `str \| Iterable[str]` | Type of respondent whose planning areas should be displayed. Either "utility" or "balancing\_authority" or an iterable collection containing both. | `('balancing_authority', 'utility')` |
| `color` | `str` | Color to use for the planning areas. | `'black'` |
| `alpha` | `float` | Transparency to use for the planning areas. | `0.25` |

Returns:

| Type | Description |
| --- | --- |
|  | matplotlib.axes.Axes |

## `plot_historical_territory(gdf, id_col, id_val)`

Plot all the historical geometries defined for the specified entity.

This is useful for exploring how a particular entity's service territory has evolved over time, or for identifying individual missing or inaccurate territories.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gdf` | `GeoDataFrame` | A geodataframe containing geometries pertaining electricity planning areas. Can be broken down by county FIPS code, or have a single record containing a geometry for each combination of report\_date and the column being used to select planning areas (see below). | *required* |
| `id_col` | `str` | The label of a column in gdf that identifies the planning area to be visualized, like `utility_id_eia`, `balancing_authority_id_eia`, or `balancing_authority_code_eia`. | *required* |
| `id_val` | `str \| int` | The ID of the entity whose territory should be plotted. | *required* |

## `service_territory_asset_factory(entity_type, io_manager_key=None)`

Build asset definitions for balancing authority and utility territories.

## `utility_ids_all_eia(out_eia__yearly_utilities, core_eia861__yearly_service_territory)`

Compile IDs and Names of all known EIA Utilities.

Grab all EIA utility names and IDs from both the EIA 861 Service Territory table and the EIA 860 Utility entity table. This is a temporary function that's only needed because we haven't integrated the EIA 861 information into the entity harvesting process and PUDL database yet.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `out_eia__yearly_utilities` | `DataFrame` | De-normalized EIA 860 utility attributes table. | *required* |
| `core_eia861__yearly_service_territory` | `DataFrame` | Normalized EIA 861 Service Territory table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A DataFrame having 2 columns `utility_id_eia` and `utility_name_eia`. |
