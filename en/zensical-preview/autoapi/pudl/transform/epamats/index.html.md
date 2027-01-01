# `pudl.transform.epamats`

Module to perform data cleaning functions on EPA MATS data tables.

Several transformation steps are identical to those used for EPA CEMS data (crosswalk-based plant ID harmonization, UTC conversion, plant UTC offset loading, and crosswalk validation), so they are imported directly from `pudl.transform.epacems` rather than duplicated here.

## `HF_COLUMNS = ['hf_output_rate_lb_per_mwh', 'hf_input_rate_lb_per_mmbtu', 'hf_mass_lbs', 'hf_mass_measurement_code']`

HF emissions columns in the raw MATS data.

MATS does not require reporting of hydrogen fluoride (HF) emissions, so these columns are expected to be entirely null. They are dropped from the core table; see [`_validate_and_drop_hf_columns`](<#pudl.transform.epamats._validate_and_drop_hf_columns>).

## `MATS_MEASUREMENT_CODES = {'MEASURE': 'Measured', 'UNAVAIL': 'Unavailable', 'UPDOWN': 'Startup or Shutdown'}`

Mapping from raw MATS measurement codes to canonical values.

RAW values seen in the data: `Measured`, `Startup or Shutdown`, `Unavailable`, `Manually Calculated`, `MEASURE`, `UNAVAIL`, `UPDOWN`, or empty string.

## `MEASUREMENT_CODE_COLS = ['hg_mass_measurement_code', 'hcl_mass_measurement_code', 'hf_mass_measurement_code']`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_map_measurement_codes(lf)`

Map non-canonical measurement codes to canonical values.

Codes not in the mapping (e.g. `Measured`, `Manually Calculated`) are left unchanged. Empty strings are set to null.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | MATS hourly data as a Polars LazyFrame. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | The same data with measurement codes normalized. |

## `_replace_missing_placeholders(lf)`

Convert EPA's -1 placeholder for missing values into null.

EPA hourly emissions data reports -1 when gross load is unknown, rather than leaving it blank. Standardize these as NA like other missing data so downstream users don't have to special-case them.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | MATS hourly data as a Polars LazyFrame. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | The same data with -1 placeholders replaced by null. |

## `_validate_and_drop_hf_columns(lf)`

Assert all HF columns are null, then drop them from the data.

MATS does not require reporting of hourly hydrogen fluoride (HF) emissions, and currently all four HF columns are entirely null in the raw data. Rather than carrying them through the core table, we assert that they're empty and then drop them. If EPA ever starts reporting HF emissions, this assertion will fail loudly and we can decide whether to keep the columns.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | MATS hourly data as a Polars LazyFrame. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | The same data, without the four all-null HF columns. |

## `core_epamats__hourly_emissions(context, raw_epamats__hourly_emissions, _core_epa__assn_eia_epacamd_unique, core_eia__entity_plants)`

Transform raw EPA MATS hourly emissions data and write to Parquet.

## `transform_epamats(raw_lf, core_epa__assn_eia_epacamd, plant_utc_offset)`

Transform EPA MATS hourly data and ready it for export to Parquet.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_lf` | `LazyFrame` | LazyFrame pointing to raw EPA MATS data. | *required* |
| `core_epa__assn_eia_epacamd` | `DataFrame` | EPA-EIA crosswalk DataFrame. | *required* |
| `plant_utc_offset` | `DataFrame` | Plant UTC offset DataFrame. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | A transformed LazyFrame of EPA MATS data. |
