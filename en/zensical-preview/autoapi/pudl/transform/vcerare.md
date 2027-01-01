# `pudl.transform.vcerare`

Transformations of the Vibrant Clean Energy Resource Adequacy Renewable Energy (RARE) Power Dataset.

Wind and solar profiles are extracted separately, but concatenated into a single table in this module, as they have exactly the same structure.

## `HOURLY_ID_COLS = ['hour_of_year', 'report_year']`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_add_time_cols(lf, lf_name, year)`

Add aligned `datetime_utc` and integer `hour_of_year` columns.

The `datetime_utc` column matters for merging with other data; the integer `hour_of_year` (1-8760) matters for modeling; `report_year` is handy for filtering, so all three are kept.

Older vintages publish an integer `hour_of_year` and we reconstruct `datetime_utc` from it. Vintages from 2024 on publish an hourly datetime column (arriving as `hour_of_year`) and we derive the integer `hour_of_year` from that instead.

On leap years December 31st is excluded so that every year has exactly 8760 hours. Older vintages already omit it; newer ones may include it, so it is clipped here based on whether `year` is a leap year.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | One capacity factor table, already stacked, with `report_year` and `hour_of_year` columns. | *required* |
| `lf_name` | `str` | Short table label, used for logging. | *required* |
| `year` | `int` | The report year of this table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | The table with `datetime_utc` (datetime) and `hour_of_year` (Int32, 1-8760) columns, clipped to 8760 hours on leap years. |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | For `year >= 2024`, if the incoming `hour_of_year` column is not a datetime column as expected. |

## `_check_for_valid_counties(lf, clean_fips_df, lf_name)`

Check that every place name in the data appears in the FIPS mapping table.

Runs on the wide raw table so the place names can be read straight from the schema (they are the non-identifier column names), avoiding a data scan.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | A wide raw capacity factor table with one column per place name plus the `HOURLY_ID_COLS` identifier columns. | *required* |
| `clean_fips_df` | `DataFrame` | The cleaned lat/lon/FIPS table, whose `county_state_names` column is the set of expected place names. | *required* |
| `lf_name` | `str` | Short table label, used for logging and the error message. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | `lf` unchanged; this is a validation pass-through. |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If the data contains any place name that is not present in `clean_fips_df`. |

## `_clip_unexpected_2016_pv_capacity(lf, lf_name, year)`

Clip a known set of out-of-bounds 2016 solar PV capacity factors.

The 2016 solar PV data contains exactly 365 hourly capacity factor values that exceed the 110% maximum documented in the data's read-me. Per correspondence with the data provider these should be capped at 110%. This only touches the `solar_pv` table for `year == 2016`; every other table/year combination passes through unchanged.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | A stacked capacity factor table. | *required* |
| `lf_name` | `str` | Short table label; the clip only applies when this is `"solar_pv"`. | *required* |
| `year` | `int` | Report year; the clip only applies when this is 2016. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | The table with `capacity_factor_solar_pv` values above 1.10 clipped to 1.10 for 2016 solar PV; otherwise `lf` unchanged. |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If the number of 2016 solar PV values exceeding 1.10 is not exactly 365, which would mean the data has changed and needs review. |

## `_drop_city_cols(lf, lf_name)`

Drop the two Virginia independent-city rows from a capacity factor table.

`bedford_city_virginia` and `clifton_forge_city_virginia` are reported by VCE RARE but are not counties, and are excluded from the output.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | A stacked capacity factor table with a `county_state_names` column. | *required* |
| `lf_name` | `str` | Short table label, used for logging. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | The table with the two independent-city rows removed. |

## `_make_cap_fac_frac(lf, lf_name)`

Convert the capacity factor column from a percentage to a fraction.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | A stacked capacity factor table with a `capacity_factor_<lf_name>` column expressed as a percentage (0-100). | *required* |
| `lf_name` | `str` | Short table label; selects the value column and is used for logging. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | The table with `capacity_factor_<lf_name>` divided by 100. |

## `_prep_lat_long_fips_df(raw_vcerare__lat_lon_fips)`

Prep the lat\_long\_fips table to merge into the capacity factor tables.

Prep entails making sure the formatting and column names match those in the capacity factor tables, adding 0s to the beginning of FIPS codes with 4 values, and making separate county/subregion and state columns. Instead of pulling state from the county\_state column, we use the first two digits of the county FIPS ID to pull in state code values from the census data stored in POLITICAL\_SUBDIVISIONS.

The county portion of the county\_state column does not map directly to FIPS ID. Some of the county names are actually subregions like cities or lakes. For this reason we've named the column place\_name and it should be considered part of the primary key. There are several instances of multiple subregions that map to a single county\_id\_fips value.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_vcerare__lat_lon_fips` | `DataFrame` | The raw VCE RARE lat/lon/FIPS mapping table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The prepped table with `county_state_names`, `county_id_fips` (nulled for lakes), `place_name`, `latitude`, `longitude`, and `state` columns. |

## `_spot_fix_great_lakes_capacity_factor(lf, lf_name)`

Normalize the misspelled Lake Huron place name in a capacity factor table.

VCE RARE spells Lake Huron as `lake_hurron_michigan` in the raw capacity factor data, where each place name is a column. This is the same fix `_spot_fix_great_lakes_fips` applies to the lat/lon/FIPS table; both are needed because the misspelling appears in both raw sources and the two tables are joined on `county_state_names` in `merge_all_vce_tables`. It runs before `_check_for_valid_counties` so the corrected name matches the FIPS table.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | A wide raw capacity factor table with one column per place name. | *required* |
| `lf_name` | `str` | Label for the table, used only for logging by the caller. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | The LazyFrame with any `lake_hurron_michigan` column renamed to `lake_huron_michigan`. |

## `_spot_fix_great_lakes_fips(sr)`

Normalize the misspelled Lake Huron place name in the lat/lon/FIPS table.

VCE RARE spells Lake Huron as `lake_hurron_michigan` in the raw `county_state_names` values of the lat/lon/FIPS mapping table. This must be fixed so those values line up with the (separately fixed) capacity factor tables when they are joined on `county_state_names` in `merge_all_vce_tables`. See `_spot_fix_great_lakes_capacity_factor` for the equivalent fix applied to the capacity factor data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `sr` | `Series` | The `county_state_names` Series from the raw lat/lon/FIPS table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `Series` | The Series with `lake_hurron_michigan` replaced by `lake_huron_michigan`. |

## `_stack_cap_fac_df(lf, lf_name)`

Reshape one wide capacity factor table from county columns to county rows.

Each raw capacity factor table has one column per county/subregion. This unpivots those into a single `county_state_names` column (cast to Categorical) plus a `capacity_factor_<lf_name>` value column, keeping `hour_of_year` and `report_year` as identifiers. Applying this per table rather than to the concatenated table keeps peak memory down.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | One raw capacity factor table, wide, with `hour_of_year` and `report_year` columns plus one column per county/subregion. | *required* |
| `lf_name` | `str` | Short table label (e.g. `"solar_pv"`); names the value column and is used for logging. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | The table in long form with columns `hour_of_year`, `report_year`, `county_state_names`, and `capacity_factor_<lf_name>`. |

## `_standardize_census_names(vce_fips_df, census_pep_data)`

Make sure that the VCE place names correspond to the latest census vintage.

This function solves a problem of slight inconsistencies between Census PEP data and the county names provided by VCE RARE. We join the latest version of the Census PEP data onto the VCE RARE lat lon FIPS dataframe by FIPS ID, and then we take the Census PEP version of the county name wherever these values differ.

Because the county\_state\_name column corresponds to the column names of each spreadsheet, we avoid altering it and only update the place\_name column. In the final dataframe, we join all the dataframes on the original county\_state\_name value and drop this column, leaving only an updated place\_name value in the final output.

The function returns the cleaned VCE FIPS dataframe with updated place\_name, as compared to the original VCE RARE values. Lakes and city names are not updated, as lakes don't have comparable values in the Census PEP data and we drop the city values.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `vce_fips_df` | `DataFrame` | The prepped VCE RARE lat/lon/FIPS table from `_prep_lat_long_fips_df`. | *required* |
| `census_pep_data` | `DataFrame` | The latest-vintage state-county-level rows of `_core_censuspep__yearly_geocodes`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | `vce_fips_df` with `place_name` replaced by the Census PEP county name wherever the two differ, and the original VCE `place_name` column dropped. |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If more than 74 place names would be replaced, suggesting the Census data or VCE names have shifted and need manual review. |

## `merge_all_vce_tables(transformed_tables, vce_fips_table, table_name, year)`

Merge the cleaned VCE capacity factor tables into the final `out` table.

Full-joins the three `_core_vcerare__*` tables on the hourly key, fills the solar PV capacity factor with 0 where wind-only rows introduced nulls, joins the lat/lon/FIPS metadata on `county_state_names`, sorts, and writes the result to a partitioned parquet file for `year`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `transformed_tables` | `dict[str, ParquetData]` | The `_core_vcerare__*` -\> `ParquetData` mapping returned by `one_year_hourly_available_capacity_factor`. | *required* |
| `vce_fips_table` | `ParquetData` | `ParquetData` for the cleaned lat/lon/FIPS table. Must carry an `index` column (see the note at the `.drop` call below). | *required* |
| `table_name` | `str` | Name of the partitioned output table to write. | *required* |
| `year` | `int` | The report year being merged. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `ParquetData` | The `ParquetData` describing the written `table_name` partition for `year`. |

## `one_year_hourly_available_capacity_factor(year, fips_df_census, raw_vcerare__fixed_solar_pv_lat_upv, raw_vcerare__offshore_wind_power_140m, raw_vcerare__onshore_wind_power_100m)`

Transform one year of raw VCE RARE capacity factor tables to parquet.

Runs the same stack-and-clean pipeline over each of the three raw capacity factor tables (solar PV, offshore wind, onshore wind) separately rather than on a single concatenated table, to keep peak memory down, and writes each result to a partitioned `_core_vcerare__*` parquet file.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `year` | `int` | The report year being processed. | *required* |
| `fips_df_census` | `DataFrame` | The cleaned lat/lon/FIPS table, used to validate place names. | *required* |
| `raw_vcerare__fixed_solar_pv_lat_upv` | `LazyFrame` | Raw solar PV capacity factors for `year`. | *required* |
| `raw_vcerare__offshore_wind_power_140m` | `LazyFrame` | Raw offshore wind capacity factors for `year`. | *required* |
| `raw_vcerare__onshore_wind_power_100m` | `LazyFrame` | Raw onshore wind capacity factors for `year`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `dict[str, ParquetData]` | A dict mapping each `_core_vcerare__<table>` name to the `ParquetData` describing its written partition for `year`. |

## `out_vcerare__hourly_available_capacity_factor(context, raw_vcerare__fixed_solar_pv_lat_upv, raw_vcerare__offshore_wind_power_140m, raw_vcerare__onshore_wind_power_100m, raw_vcerare__lat_lon_fips, _core_censuspep__yearly_geocodes)`

Transform raw Vibrant Clean Energy renewable generation profiles.

Concatenates the solar and wind capacity factors into a single table and turns the columns for each county or subregion into a single place\_name column. One year of data is processed at a time to limit peak memory usage, with each year written to its own partition of the output parquet file.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `context` |  | The Dagster asset execution context. | *required* |
| `raw_vcerare__fixed_solar_pv_lat_upv` | `dict[int, ParquetData]` | Year -\> `ParquetData` mapping of raw solar PV capacity factors. | *required* |
| `raw_vcerare__offshore_wind_power_140m` | `dict[int, ParquetData]` | Year -\> `ParquetData` mapping of raw offshore wind capacity factors. | *required* |
| `raw_vcerare__onshore_wind_power_100m` | `dict[int, ParquetData]` | Year -\> `ParquetData` mapping of raw onshore wind capacity factors. | *required* |
| `raw_vcerare__lat_lon_fips` | `DataFrame` | The raw VCE RARE lat/lon/FIPS mapping table. | *required* |
| `_core_censuspep__yearly_geocodes` | `DataFrame` | Census PEP geocodes, used to standardize county place names to the latest vintage. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | A LazyFrame scanning every written year partition of the merged `out_vcerare__hourly_available_capacity_factor` table. |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If the latest available Census PEP vintage predates the most recent VCE RARE report year. |
