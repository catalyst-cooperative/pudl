# `pudl.transform.eiaapi`

Clean and normalize EIA bulk electricity data.

EIA's bulk electricity data contains \>750,000 timeseries. These timeseries contain a variety of measures (fuel amount and cost are just two) across multiple levels of aggregation, from individual plants to national averages.

The data is formatted as a single \>1GB text file of line-delimited JSON with one line per timeseries. Each JSON structure has two nested levels: the top level contains metadata describing the series and the second level (under the "data" heading) contains an array of timestamp/value pairs. This structure leads to a natural normalization into two tables: one of metadata and one of timeseries. That is the format delivered by the extract module.

The transform module parses a compound primary key out of long string IDs ("series\_id"). The rest of the metadata is not very valuable so is not transformed or returned.

The EIA aggregates are related to their component categories via a set of association tables defined in pudl.metadata.dfs. For example, the "all\_coal" fuel aggregate is linked to all the coal-related energy\_source\_code values: BIT, SUB, LIG, and WC. Similar relationships are defined for aggregates over fuel, sector, geography, and time.

## `_extract_keys_from_series_id(raw_df)`

Parse primary key codes from EIA series\_id.

These codes comprise the compound primary key that uniquely identifies a data series: (metric, fuel, region, sector, frequency).

## `_map_key_codes_to_readable_values(compound_keys)`

## `_transform_timeseries(raw_ts)`

Transform raw timeseries.

Transform to tidy format and replace the obscure series\_id with a readable compound primary key.

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A dataframe with compound key ("fuel\_agg", "geo\_agg", "sector\_agg", "temporal\_agg", "report\_date") and two value columns: "fuel\_received\_mmbtu", "fuel\_cost\_per\_mmbtu" |

## `transform(raw_dfs)`

Transform raw EIA bulk electricity aggregates.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_dfs` | `dict[str, DataFrame]` | raw timeseries dataframe | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Transformed timeseries dataframe with compound key: ("fuel\_agg", "geo\_agg", "sector\_agg", "temporal\_agg", "report\_date") and two value columns: "fuel\_received\_mmbtu", "fuel\_cost\_per\_mmbtu" |
