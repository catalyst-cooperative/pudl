# `pudl.analysis.state_demand`

Estimate historical hourly state-level electricity demand.

Using hourly electricity demand reported at the balancing authority and utility level in the FERC 714, and service territories for utilities and balancing authorities inferred from the counties served by each utility, and the utilities that make up each balancing authority in the EIA 861, estimate the total hourly electricity demand for each US state.

This analysis uses the total electricity sales by state reported in the EIA 861 as a scaling factor to ensure that the magnitude of electricity sales is roughly correct, and obtains the shape of the demand curve from the hourly planning area demand reported in the FERC 714.

The compilation of historical service territories based on the EIA 861 data is somewhat manual and could certainly be improved, but overall the results seem reasonable. Additional predictive spatial variables will be required to obtain more granular electricity demand estimates (e.g. at the county level).

## `STATES = [{'name': str(x.subdivision_name), 'code': str(x.subdivision_code), 'fips': str(x.state_id_fips)} for x in POLITICAL_SUBDIVISIONS.itertuples() if x.state_id_fips is not pd.NA]`

## `census_counties(out_censusdp1tract__counties)`

Load county attributes.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `out_censusdp1tract__counties` | `GeoDataFrame` | The county layer of the Census DP1 geodatabase. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Dataframe with columns `county_id_fips` and `population`. |

## `county_assignments_ferc714(out_ferc714__respondents_with_fips)`

Load FERC 714 county assignments.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `out_ferc714__respondents_with_fips` |  | From `pudl.output.ferc714`, FERC 714 respondents with county FIPS IDs. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Dataframe with columns `respondent_id_ferc714`, report `year` (int), and `county_id_fips`. |

## `lookup_state(state)`

Lookup US state by state identifier.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `state` | `str \| int` | State name, two-letter abbreviation, or FIPS code. String matching is case-insensitive. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `dict` | State identifiers. |

Examples:

```pycon
>>> lookup_state('alabama')
{'name': 'Alabama', 'code': 'AL', 'fips': '01'}
>>> lookup_state('AL')
{'name': 'Alabama', 'code': 'AL', 'fips': '01'}
>>> lookup_state(1)
{'name': 'Alabama', 'code': 'AL', 'fips': '01'}
```

## `out_ferc714__hourly_estimated_state_demand(context, out_ferc714__hourly_planning_area_demand, out_censusdp1tract__counties, out_ferc714__respondents_with_fips, core_eia861__yearly_sales=None)`

Estimate hourly electricity demand by state.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `out_ferc714__hourly_planning_area_demand` | `LazyFrame` | Hourly demand timeseries, with imputed demand. | *required* |
| `out_censusdp1tract__counties` | `GeoDataFrame` | The county layer of the Census DP1 shapefile. | *required* |
| `out_ferc714__respondents_with_fips` | `DataFrame` | Annual respondents with the county FIPS IDs for their service territories. | *required* |
| `core_eia861__yearly_sales` | `DataFrame \| None` | EIA 861 sales data. If provided, the predicted hourly demand is scaled to match these totals. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | LazyFrame with columns `state_id_fips`, `datetime_utc`, `demand_mwh`, and (if `state_totals` was provided) `scaled_demand_mwh`. |

## `total_state_sales_eia861(core_eia861__yearly_sales)`

Read and format EIA 861 sales by state and year.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `core_eia861__yearly_sales` |  | Electricity sales data from EIA 861. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Dataframe with columns `state_id_fips`, `year`, `demand_mwh`. |
