# `pudl.transform.eiaaeo`

Transform raw AEO tables into normalized assets.

Raw AEO tables often contain many different types of data which are split out along different dimensions. For example, one table may contain generation split out by fuel type as well as prices split out by service category.

As a result, we need to split these large tables into smaller tables that have more uniform data, which we do by filtering the large table to its relevant subsets, and then transforming some human-readable string fields into useful metadata fields.

## `BASE_AEO_CATEGORIES = {'model_case_eiaaeo': 23, 'projection_year': 30, 'electricity_market_module_region_eiaaeo': 26}`

## `_checks = [make_check(spec) for spec in check_specs]`

## `check_specs = [AeoCheckSpec(name='gen_in_electric_sector_by_tech', asset='core_eiaaeo__yearly_projected_generation_in_electric_sector_by_technology', category_counts=BASE_AEO_CATEGORIES | {'technology_description_eiaaeo': 16}), AeoCheckSpec(name='gen_in_electric_sector_by_tech', asset='core_eiaaeo__yearly_projected_generation_in_end_use_sectors_by_fuel_type', category_counts=BASE_AEO_CATEGORIES | {'fuel_type_eiaaeo': 6}), AeoCheckSpec(name='electricity_sales', asset='core_eiaaeo__yearly_projected_electric_sales', category_counts=BASE_AEO_CATEGORIES | {'customer_class': 4}), AeoCheckSpec(name='electricity_sales', asset='core_eiaaeo__yearly_projected_fuel_cost_in_electric_sector_by_type', category_counts=BASE_AEO_CATEGORIES | {'fuel_type_eiaaeo': 4})]`

## `AeoCheckSpec`

Define some simple checks that can run on any AEO asset.

### `asset`

### `category_counts`

### `name`

## `__sanitize_string(series)`

## `_collect_totals(df, total_colname='dimension')`

Various columns have different names for their "total" fact.

This combines them into one "total" dimension.

## `core_eiaaeo__yearly_projected_electric_sales(raw_eiaaeo__electric_power_projections_regional)`

Projected electricity sales by customer class.

## `core_eiaaeo__yearly_projected_energy_use_by_sector_and_type(raw_eiaaeo__energy_consumption_by_sector_and_source)`

Projected energy use for commercial, electric power, industrial, residential, and transportation sectors.

The "Energy Use" series in Table 2 which track figures by sector do not always define each type of usage the same way across sectors. There is detailed information about what is included or excluded in each usage type for each sector in the footnotes of the EIA's online AEO data browser:

[https://www.eia.gov/outlooks/aeo/data/browser/\#/?id=2-AEO2023](<https://www.eia.gov/outlooks/aeo/data/browser/#/?id=2-AEO2023>)

The data browser also gives some visibility into the tricky system of subtotals within the Energy Use series. To identify and map subtotal usage types, look for the following features in the data browser display: subtotal series are displayed indented, and include all lines above them which are one level out, up to the next indented line. Delivered Energy and Total are special cases which include those plus all subtotals above. In this way, "Delivered Energy" includes purchased electricity, renewable energy, and an array of fuels based on sector, and explicitly excludes electricity-related losses.

AEO Energy Use figures are variously referred to as delivered energy, energy consumption, energy use, and energy demand, depending on which usage types are being discussed, and which org and which document is describing them. In PUDL we say energy use or energy consumption.

## `core_eiaaeo__yearly_projected_fuel_cost_in_electric_sector_by_type(raw_eiaaeo__electric_power_projections_regional)`

Projected fuel cost for the electric power sector.

Includes 2022, 2024, 2025, and nominal US dollars per million BTU.

In future report years, the base year for the real cost will change, so we store that base year as well.

## `core_eiaaeo__yearly_projected_generation_in_electric_sector_by_technology(raw_eiaaeo__electric_power_projections_regional)`

Projected net summer generation capacity and additions/retirements.

## `core_eiaaeo__yearly_projected_generation_in_end_use_sectors_by_fuel_type(raw_eiaaeo__electric_power_projections_regional)`

Projected generation capacity + gross generation in end-use sectors.

This includes data that's reported by fuel type and ignores data that's only reported at the system-wide level, such as total generation, sales to grid, and generation for own use. Those three facts are reported in core\_eiaaeo\_\_yearly\_projected\_generation\_in\_end\_use\_sectors instead.

## `filter_enrich_sanitize(raw_df, relevant_series_names)`

Basic cleaning steps common to all AEO tables.

1. Filter the AEO rows based on the series name
2. Break the series name and category names into useful fields
3. Sanitize strings & turn data values into a numeric field
4. Make some defensive checks about data from multiple sources that *should* agree.

## `get_category_info(category_name)`

Break human-readable category name into machine-readable fields.

Fortunately the only field we're pulling out of the category so far is the region, which is the last of two comma-separated fields.

## `get_series_info(series_name)`

Break human-readable series name into machine-readable fields.

The series name contains several comma-separated fields: the variable, the region, the case, and the report year.

The variable then contains its own colon-separated fields: a general topic, a less general subtopic, and specific variable name. It may also contain a fourth field for a specific dimension such as fuel type.

## `make_check(spec)`

Turn the AeoCheckSpec into an actual Dagster asset check.

## `series_sum_ratio(summands, total)`

Find how well multiple columns sum to another column.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `summands` | `DataFrame` | the columns that should sum to total | *required* |
| `total` | `Series` | the target total column | *required* |

Returns:

| Type | Description |
| --- | --- |
| `float` | the ratio of values in `total` that are np.isclose() to the sum of `summands`. |

## `subtotals_match_reported_totals_ratio(df, pk, fact_columns, dimension_column)`

When subtotals and totals are reported in the same column, check their sums.

Group by some key, then check that within each group the non-`"total"` values sum up to the corresponding `"total"` value.

Checks the list of fact columns to in aggregate, but if you want to check that *each* column sums up correctly, individually, you can call this function once per column.

TODO 2024-05-06: it may make sense to pass the threshold into this function, which would clean up the call sites.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | the dataframe to investigate | *required* |
| `pk` | `list[str]` | the key to group facts by | *required* |
| `fact_columns` | `list[str]` | the columns containing facts you'd like to sum | *required* |
| `dimension_column` | `str` | the column which tells you if a fact is a sub-total or a total. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `float` | The ratio of reported totals that are np.isclose() to the sum of their component parts. |

## `unstack(df, eventual_pk)`

Unstack the values by the various variable names provided.
