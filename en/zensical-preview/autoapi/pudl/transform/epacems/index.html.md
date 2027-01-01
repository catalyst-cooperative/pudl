# `pudl.transform.epacems`

Module to perform data cleaning functions on EPA CEMS data tables.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_core_epacems__emissions_unit_ids(core_epacems__hourly_emissions)`

Make unique annual plant\_id\_eia and emissions\_unit\_id\_epa.

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | dataframe with unique set of: "plant\_id\_eia", "year" and "emissions\_unit\_id\_epa" |

## `_load_plant_utc_offset(core_eia__entity_plants)`

Load the UTC offset for each EIA plant.

CEMS times don't change for DST, so we get the UTC offset by using the offset for the plants' timezones in January.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `core_eia__entity_plants` | `DataFrame` | EIA plants DataFrame. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Polars DataFrame of applicable timezones taken from the core\_eia\_\_entity\_plants table. |

## `_partitioned_path(pudl_paths)`

## `_validate_crosswalk_uniqueness(crosswalk_df)`

Validate that crosswalk has unique plant\_id\_eia values per EPA plant/unit.

This validation is done separately to avoid materializing the LazyFrame during transformation.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `crosswalk_df` | `DataFrame` | A polars DataFrame of the core\_epa\_\_assn\_eia\_epacamd table. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If crosswalk has multiple plant\_id\_eia values for a single EPA identifier. |

## `convert_to_utc(lf, plant_utc_offset)`

Convert CEMS datetime data to UTC timezones.

Transformations include:

- Account for timezone differences with offset from UTC.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | CEMS hourly data for one year-state as a Polars LazyFrame. | *required* |
| `plant_utc_offset` | `LazyFrame` | Associated plant UTC offsets as a Polars LazyFrame. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | The same data, with an op\_datetime\_utc column added and the op\_date and op\_hour columns removed. |

## `core_epacems__hourly_emissions(context, _core_epa__assn_eia_epacamd_unique, core_eia__entity_plants)`

Extract EPA CEMS data by quarter and write to partitioned Parquet files.

## `harmonize_eia_epa_orispl(lf, crosswalk_lf)`

Harmonize the ORISPL code to match the EIA data.

The EIA plant IDs and CEMS ORISPL codes almost match, but not quite. EPA has compiled a crosswalk that maps one set of IDs to the other. The crosswalk is integrated into the PUDL db.

This function merges the crosswalk with the cems data thus adding the official plant\_id\_eia column to CEMS. In cases where there is no plant\_id\_eia value for a given plant\_id\_epa (i.e., this plant isn't in the crosswalk yet), we use fillna() to add the plant\_id\_epa value to the plant\_id\_eia column. Because the plant\_id\_epa is almost always correct this is reasonable.

EIA IDs are more correct so use the crosswalk to fix any erronious EPA IDs and get rid of that column to avoid confusion.

[https://github.com/USEPA/camd-eia-crosswalk](<https://github.com/USEPA/camd-eia-crosswalk>)

Note that this transformation needs to be run *before* convert\_to\_utc, because convert\_to\_utc uses the plant ID to look up timezones.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | A CEMS hourly LazyFrame for one year-month-state. | *required* |
| `crosswalk_lf` | `LazyFrame` | The core\_epa\_\_assn\_eia\_epacamd table as a Polars LazyFrame. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | The same data, with the ORISPL plant codes corrected to match the EIA plant IDs. |

## `transform_epacems(raw_lf, core_epa__assn_eia_epacamd, plant_utc_offset)`

Transform EPA CEMS hourly data and ready it for export to Parquet.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_lf` | `LazyFrame` | LazyFrame pointing to raw EPA CEMS data. | *required* |
| `core_epa__assn_eia_epacamd` | `DataFrame` | EPA-EIA crosswalk DataFrame. | *required* |
| `plant_utc_offset` | `DataFrame` | UTC offset of each plant. See [`_load_plant_utc_offset`](<#pudl.transform.epacems._load_plant_utc_offset>). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | A single year\_quarter of EPA CEMS data |
