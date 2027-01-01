# `pudl.output.ferc714`

Functions & classes for compiling derived aspects of the FERC Form 714 data.

For a narrative overview of the timeseries imputation process, see the documentation at [Timeseries Imputation](<https://docs.catalyst.coop/pudl/en/latest/methodology/timeseries_imputation.html>)

## `BA_FIXES = BaFixMap.model_validate({2006: [{'id': 59504, 'source_year': 2014, 'exclude_states': ['NE']}, {'id': 11249, 'source_year': 2014}, {'id': 14725, 'source_year': 2011}, {'id': 17718, 'source_year': 2010}, {'id': 13407, 'source_year': 2009}], 2007: [{'id': 59504, 'source_year': 2014, 'exclude_states': ['NE']}, {'id': 11249, 'source_year': 2014}, {'id': 14725, 'source_year': 2011}, {'id': 17718, 'source_year': 2010}, {'id': 13407, 'source_year': 2009}], 2008: [{'id': 59504, 'source_year': 2014, 'exclude_states': ['NE']}, {'id': 11249, 'source_year': 2014}, {'id': 14725, 'source_year': 2011}, {'id': 17718, 'source_year': 2010}, {'id': 13407, 'source_year': 2009}], 2009: [{'id': 56669, 'source_year': 2011}, {'id': 59504, 'source_year': 2014, 'exclude_states': ['NE']}, {'id': 11249, 'source_year': 2014}, {'id': 829, 'source_year': 2008}, {'id': 14725, 'source_year': 2011}, {'id': 17718, 'source_year': 2010}], 2010: [{'id': 56669, 'source_year': 2011}, {'id': 59504, 'source_year': 2014}, {'id': 11249, 'source_year': 2014}, {'id': 829, 'source_year': 2008}, {'id': 14725, 'source_year': 2011}], 2011: [{'id': 59504, 'source_year': 2014}, {'id': 11249, 'source_year': 2014}, {'id': 829, 'source_year': 2008}], 2012: [{'id': 59504, 'source_year': 2014}, {'id': 11249, 'source_year': 2014}, {'id': 16534, 'source_year': 2013}, {'id': 829, 'source_year': 2008}], 2013: [{'id': 59504, 'source_year': 2014}, {'id': 11249, 'source_year': 2014}, {'id': 12506, 'source_year': 2012}, {'id': 829, 'source_year': 2008}], 2014: [{'id': 13407, 'source_year': 2013}], 2015: [{'id': 13407, 'source_year': 2013}], 2016: [{'id': 13407, 'source_year': 2013}], 2017: [{'id': 13407, 'source_year': 2013}], 2018: [{'id': 13407, 'source_year': 2013}], 2019: [{'id': 13407, 'source_year': 2013}]})`

Explicit year-to-year repair instructions for EIA-861 balancing authority data.

Each key is a target year that requires a manual repair for one or more balancing authorities. Each value is a list of [`BaFix`](<#pudl.output.ferc714.BaFix>) entries describing which BA to repair and which single `source_year` should be treated as the authoritative template for that specific target year.

The fixes are consumed by three functions: [`filled_core_eia861__yearly_balancing_authority`](<#pudl.output.ferc714.filled_core_eia861__yearly_balancing_authority>), [`filled_core_eia861__assn_balancing_authority`](<#pudl.output.ferc714.filled_core_eia861__assn_balancing_authority>), and [`filled_core_eia861__yearly_service_territory`](<#pudl.output.ferc714.filled_core_eia861__yearly_service_territory>). They all use the same explicit `source_year -> target_year` mappings, but apply them differently:

- `filled_core_eia861__yearly_balancing_authority` fills missing BA id rows for a target year without overwriting any existing target rows.
- `filled_core_eia861__assn_balancing_authority` replaces the target-year BA-utility association rows with rows copied from `source_year`.
- `filled_core_eia861__yearly_service_territory` limits itself to the utility-state-year combinations implicated by those explicit fixes and copies county coverage from the nearest available relevant year when needed.

This is not a forward-fill or backward-fill across all years. Data from one year is only applied to another year when a `source_year -> target_year` pair is listed here.

All three functions silently skip a target year that is not present in the available EIA-861 data, and log a warning when the target year is present but the `source_year` required for the repair is not.

To add a new fix: identify the target year(s), the affected BA's `balancing_authority_id_eia`, and a `source_year` whose data is correct. If certain states should be excluded from the copy, add `exclude_states`.

## `UTILITIES = [{'id': 14328, 'reassign': True}, {'id': 16609, 'reassign': True}, {'id': 4922, 'reassign': True}, {'id': 4254}]`

Balancing authorities to treat as utilities in associations from EIA 861.

The changes are applied locally to EIA 861 tables.

- `id` (int): EIA balancing authority (BA) identifier (`balancing_authority_id_eia`). Rows for `id` are removed from `core_eia861__yearly_balancing_authority`.
- `reassign` (Optional\[bool\]): Whether to reassign utilities to parent BAs. Rows for `id` as BA in `core_eia861__assn_balancing_authority` are removed. Utilities assigned to `id` for a given year are reassigned to the BAs for which `id` is an associated utility.
- `replace` (Optional\[bool\]): Whether to remove rows where `id` is a utility in `core_eia861__assn_balancing_authority`. Applies only if `reassign=True`.

## `imputed_hourly_planning_area_demand_assets = impute_timeseries_asset_factory(input_asset_name='core_ferc714__hourly_planning_area_demand', output_asset_name='out_ferc714__hourly_planning_area_demand', years_from_context=lambda context: context.resources.global_data_config.pudl.ferc714.years, value_col='demand_mwh', imputed_value_col='demand_imputed_pudl_mwh', id_col='respondent_id_ferc714', op_tags={'dagster/priority': 10}, settings=ImputeTimeseriesSettings(min_data_fraction=0.7))`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `BaFix`

Bases: `BaseModel`

A single BA data repair entry for one target year.

- `id`: EIA balancing authority identifier (`balancing_authority_id_eia`).
- `source_year`: The year whose data is used as a template for the repair.
- `exclude_states`: Optional list of two-letter state codes. Utility associations for utilities in these states are omitted when copying from `source_year`.

### `exclude_states = []`

### `id`

### `model_config = {'frozen': True, 'extra': 'forbid'}`

### `source_year`

## `BaFixMap`

Bases: `RootModel[dict[int, list[BaFix]]]`

Validated mapping of target years to lists of [`BaFix`](<#pudl.output.ferc714.BaFix>) repair entries.

Raises `pydantic.ValidationError` for malformed entries (wrong types, unknown keys) and `ValueError` for cross-entry constraint violations: duplicate BA IDs within the same target year, and self-referential fixes where `source_year == target_year`. Instantiated once at module load as the [`BA_FIXES`](<#pudl.output.ferc714.BA_FIXES>) constant.

### `_check_structure()`

### `items()`

Iterate over (target\_year, fixes) pairs, delegating to the root dict.

## `_apply_exclude_states(ref, fix, target_year)`

Filter source rows by exclude\_states, raising if all rows are eliminated.

An empty result after filtering means the exclude\_states list is broader than the actual data, which would silently drop all associations for the (BA, target\_year) pair. That is almost certainly an erroneous specification.

## `_out_ferc714__annualized_respondents(context, core_ferc714__respondent_id)`

Broadcast respondent data across all years with reported demand.

The FERC 714 Respondent IDs and names are reported in their own table, without any reference to individual years, but much of the information we are associating with them varies annually. This method creates an annualized version of the respondent table, with each respondent having an entry corresponding to every year for which FERC 714 has been processed. This means that many of the respondents will end up having entries for years in which they reported no demand, and that's fine. They can be filtered later.

## `_out_ferc714__categorized_respondents(context, core_ferc714__respondent_id, out_eia__yearly_utilities, core_eia861__yearly_service_territory, core_eia861__yearly_balancing_authority, _out_ferc714__annualized_respondents)`

Annualized respondents with `respondent_type` assigned if possible.

Categorize each respondent as either a `utility` or a `balancing_authority` using the parameters stored in the instance of the class. While categorization can also be done without annualizing, this function annualizes as well, since we are adding the `respondent_type` in order to be able to compile service territories for the respondent, which vary annually.

## `_out_ferc714__georeferenced_counties(out_ferc714__respondents_with_fips, out_censusdp1tract__counties)`

Annual respondents with all associated county-level geometries.

Given the county FIPS codes associated with each respondent in each year, pull in associated geometries from the US Census DP1 dataset, so we can do spatial analyses. This keeps each county record independent -- so there will be many records for each respondent in each year. This is fast, and still good for mapping, and retains all of the FIPS IDs so you can also still do ID based analyses.

## `categorize_eia_code(eia_codes, ba_ids, util_ids, priority='balancing_authority')`

Categorize FERC 714 `eia_codes` as either balancing authority or utility IDs.

Most FERC 714 respondent IDs are associated with an `eia_code` which refers to either a `balancing_authority_id_eia` or a `utility_id_eia` but no indication as to which type of ID each one is. This is further complicated by the fact that EIA uses the same numerical ID to refer to the same entity in most but not all cases, when that entity acts as both a utility and as a balancing authority.

This function associates a `respondent_type` of `utility`, `balancing_authority` or `pandas.NA` with each input `eia_code` using the following rules:

- If a `eia_code` appears only in `util_ids` the `respondent_type` will be `utility`.
- If `eia_code` appears only in `ba_ids` the `respondent_type` will be assigned `balancing_authority`.
- If `eia_code` appears in neither set of IDs, `respondent_type` will be assigned `pandas.NA`.
- If `eia_code` appears in both sets of IDs, then whichever `respondent_type` has been selected with the `priority` flag will be assigned.

Note that the vast majority of `balancing_authority_id_eia` values also show up as `utility_id_eia` values, but only a small subset of the `utility_id_eia` values are associated with balancing authorities. If you use `priority="utility"` you should probably also be specifically compiling the list of Utility IDs because you know they should take precedence. If you use utility priority with all utility IDs

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `eia_codes` | `Series` | A collection of IDs which may be either associated with EIA balancing authorities or utilities, to be categorized. | *required* |
| `ba_ids` | `Series` | A collection of IDs which should be interpreted as belonging to EIA Balancing Authorities. | *required* |
| `util_ids` | `Series` | A collection of IDs which should be interpreted as belonging to EIA Utilities. | *required* |
| `priority` | `str` | Which respondent\_type to give priority to if the eia\_code shows up in both util\_ids and ba\_ids. Must be one of "utility" or "balancing\_authority". The default is "balancing\_authority". | `'balancing_authority'` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A DataFrame containing 2 columns: `eia_code` and `respondent_type`. |

## `filled_core_eia861__assn_balancing_authority(core_eia861__assn_balancing_authority)`

Modified core\_eia861\_\_assn\_balancing\_authority table.

Applies the explicit year-to-year repairs described in [`BA_FIXES`](<#pudl.output.ferc714.BA_FIXES>) to the BA-utility association table.

For each `source_year -> target_year` mapping, replaces all existing rows for the `(BA, target_year)` pair with rows copied from the source year, optionally filtered by [`BaFix.exclude_states`](<#pudl.output.ferc714.BaFix.exclude_states>). This is an explicit year-to-year rewrite of known-bad associations, not a general forward-fill or backward-fill across a range of years.

Silently skips target years absent from the data; logs a warning when the target year is present but the source year is not, or when that BA has no source-year rows to copy. In those cases the target-year rows are left unchanged because the repair cannot be applied correctly. Also removes balancing authorities listed in [`UTILITIES`](<#pudl.output.ferc714.UTILITIES>) and, when `reassign=True`, re-parents their child utilities to the grandparent BAs.

## `filled_core_eia861__yearly_balancing_authority(core_eia861__yearly_balancing_authority)`

Modified core\_eia861\_\_yearly\_balancing\_authority table.

Applies the explicit year-to-year repairs described in [`BA_FIXES`](<#pudl.output.ferc714.BA_FIXES>) to the BA identity table.

Each entry in [`BA_FIXES`](<#pudl.output.ferc714.BA_FIXES>) names one `source_year` and one `target_year` for a given balancing authority. If that BA already has a row for the target year, nothing changes. Otherwise, its source-year row is copied and relabeled with the target year's date. No other years are affected, and no values are interpolated or extrapolated.

Silently skips any target year absent from the data. Logs a warning and skips if the target year is present but the source year, or the specific BA row within that source year, is not. Also removes balancing authorities that are manually categorised as utilities via [`UTILITIES`](<#pudl.output.ferc714.UTILITIES>).

## `filled_core_eia861__yearly_service_territory(filled_assn, core_eia861__yearly_service_territory)`

Modified core\_eia861\_\_yearly\_service\_territory table.

Applies county-level service territory repairs implied by [`BA_FIXES`](<#pudl.output.ferc714.BA_FIXES>).

Selects utility-state-year combinations that are relevant to the explicit `source_year -> target_year` BA repairs in [`BA_FIXES`](<#pudl.output.ferc714.BA_FIXES>), covering both the listed target years and the source years used to repair them. It then merges those rows with the service territory to obtain county FIPS data, drops utility-state pairs that have no county data in *any* explicitly implicated year, and copies county rows onto missing years from the closest other explicitly implicated year for that same utility-state pair.

This is not a traditional forward-fill or backward-fill across all years in the dataset. County rows are only copied between years when those years are explicitly implicated by the `source_year -> target_year` mappings in [`BA_FIXES`](<#pudl.output.ferc714.BA_FIXES>), and the copy is only used to support those explicit repairs.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `filled_assn` | `DataFrame` | The already-repaired BA-utility association table, as returned by [`filled_core_eia861__assn_balancing_authority`](<#pudl.output.ferc714.filled_core_eia861__assn_balancing_authority>). | *required* |
| `core_eia861__yearly_service_territory` | `DataFrame` | The raw service territory table. | *required* |

## `out_ferc714__georeferenced_respondents(out_ferc714__respondents_with_fips, out_ferc714__summarized_demand, out_censusdp1tract__counties)`

Annual respondents with a single all-encompassing geometry for each year.

Given the county FIPS codes associated with each responent in each year, compile a geometry for the respondent's entire service territory annually. This results in just a single record per respondent per year, but is computationally expensive and you lose the information about what all counties are associated with the respondent in that year. But it's useful for merging in other annual data like total demand, so you can see which respondent-years have both reported demand and decent geometries, calculate their areas to see if something changed from year to year, etc.

## `out_ferc714__respondents_with_fips(context, _out_ferc714__categorized_respondents, core_eia861__assn_balancing_authority, core_eia861__yearly_service_territory, core_eia861__assn_utility)`

Annual respondents with the county FIPS IDs for their service territories.

Given the `respondent_type` associated with each respondent (either `utility` or `balancing_authority`) compile a list of counties that are part of their service territory on an annual basis, and merge those into the annualized respondent table. This results in a very long dataframe, since there are thousands of counties and many of them are served by more than one entity.

Currently respondents categorized as `utility` will include any county that appears in the `core_eia861__yearly_service_territory` table in association with that utility ID in each year, while for `balancing_authority` respondents, some counties can be excluded based on state (if `limit_by_state==True`).

## `out_ferc714__summarized_demand(_out_ferc714__annualized_respondents, out_ferc714__hourly_planning_area_demand, _out_ferc714__categorized_respondents, _out_ferc714__georeferenced_counties)`

Compile annualized, categorized respondents and summarize values.

Calculated summary values include:

- Total reported electricity demand per respondent (`demand_annual_mwh`)
- Reported per-capita electrcity demand (`demand_annual_per_capita_mwh`)
- Population density (`population_density_km2`)
- Demand density (`demand_density_mwh_km2`)

These metrics are helpful identifying suspicious changes in the compiled annual geometries for the planning areas.
