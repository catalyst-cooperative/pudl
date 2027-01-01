# `pudl.transform.eia176`

Module to perform data cleaning functions on EIA176 data tables.

## `CONTINUATION_LINES_ALLOWED_NON_SUBDIVISION_CODES = {'operating_state': {'FX', 'MX'}, 'reference_state': {'AC', 'AG', 'AT', 'AU', 'BA', 'BB', 'BE', 'BF', 'BG', 'BL', 'C2', 'C4', 'CN', 'CL', 'DR', 'EG', 'EL', 'ES', 'FI', 'FR', 'FX', 'GM', 'GQ', 'GR', 'HA', 'HR', 'I2', 'II', 'IS', 'IT', 'JA', 'JD', 'JM', 'KR', 'KU', 'LH', 'M6', 'MR', 'MX', 'MY', 'NG', 'NO', 'OM', 'OO', 'PK', 'PL', 'PM', 'PT', 'QR', 'RP', 'RU', 'SG', 'SN', 'TH', 'TD', 'TU', 'TW', 'UA', 'UK', 'XX', 'YE'}}`

## `DROP_OPERATING_STATES = ('fed. gulf of mexico', 'mexico', 'other')`

## `MAX_NATIONAL_ADJUSTMENT_RECORDS = 29`

## `NATIONAL_ADJUSTMENT_STATE_CODES = frozenset({'BL', 'FX', 'MX', 'OO'})`

## `OTHER_DISPOSITION_TYPE_MAP = {'del_items_from_2001_form': ['del items from 2001 form'], 'franchise_gas': ['franchise gas'], 'gas_holders': ['gas holders'], 'leaks_condensate': ['leaks condensate'], 'line_pressure': ['line pressure'], 'lost_leaks_condensate': ['lost leaks condensate'], 'migration': ['migration'], 'natural_gas': ['natural gas'], 'other': ['other'], 'plant_fuel': ['plant fuel'], 'plant_thermal_reduction': ['plant ptr (extraction los'], 'propane_air': ['propane air'], 'rail_or_barge': ['rail or barge'], 'refinery_gas': ['refinery gas'], 'truck': ['truck'], 'unknown': ['no label - bad code', 'no label - bad code 9001', 'no label - bad code 9006', *UNKNOWN_TYPES], 'vented_flared': ['vented flared']}`

## `SUPPLEMENTAL_GASEOUS_FUEL_TYPE_MAP = {'air_injection': ['air injection', 'air injections'], 'biomass': ['biomass'], 'biomass_gas': ['biomass gas'], 'blast_furnace_gas': ['blast furnance'], 'coke_oven_gas': ['coke oven', 'coke oven gas'], 'gas_holders': ['gas holders'], 'leaks_condensate': ['leaks condensate'], 'line_pressure': ['line pressure', 'line pressure chan'], 'manufactured_gas': ['manufactured gas'], 'natural_gas': ['natural gas'], 'other': ['other'], 'propane_air': ['propane air'], 'refinery_gas': ['refinery gas'], 'truck': ['truck'], 'unknown': ['no label - bad cod', 'no label - bad code 9004', 'no label - bad code 9090', *UNKNOWN_TYPES], 'vented_flared': ['vented flared']}`

## `UNKNOWN_TYPES = ('', '.', '0', 'na', 'nan', 'n/a', 'n.a.', 'none', 'not applicable', 'not available')`

## `logger = get_logger(__name__)`

## `name_cleaner = CompanyNameCleaner()`

## `_compare_eia176_continuation_line_total(df, raw_eia176__continuation_text_lines, *, line, value_col, continuation_col)`

Compare a wide EIA-176 value column against summed continuation-line values.

## `_core_eia176__numeric_data(raw_eia176__numeric_data)`

Process EIA 176 custom report data into company and aggregate outputs.

Take raw dataframe produced by querying all forms from the EIA 176 custom report and return two wide tables with primary keys and one column per variable.

One table with data for each year and company, one with state- and US-level aggregates per year.

## `_find_continuation_line_total_mismatches(detail_records, _core_eia176__yearly_company_data, company_total_column)`

Compare detailed continuation line totals with reported company-level totals.

## `_get_continuation_code_type(continuation_code, core_pudl__codes_subdivisions)`

Classify EIA-176 continuation codes as subnational or national/other codes.

## `_normalize_operating_states(core_pudl__codes_subdivisions, df, column='operating_state')`

Map full state names to their postal abbreviations.

This uses the latest year of Census PEP data as the reference. If a full state name is not included in this data, it is set to NA.

## `_subdivision_code_map(core_pudl__codes_subdivisions)`

Map subdivision names and codes to canonical two-letter codes.

## `core_eia176__yearly_company_characteristics(raw_eia176__operation_types_and_sector_items, _core_eia176__yearly_company_data)`

Produce annual company-level operational and ownership characteristics (EIA-176).

Combines boolean operation-type and ownership-type columns from `raw_eia176__operation_types_and_sector_items` with numeric and boolean fields from `_core_eia176__yearly_company_data`.

One row per `(report_year, operator_id_eia)`.

Processing:

- Select all `is_*` boolean columns and `other_ownership_description` from the raw operation types table. The `operating_state` column in that table already contains two-letter postal codes.
- Left-join company-level numeric and boolean fields from the company data table.
- Drop national-level adjustment records (operating\_state in `NATIONAL_ADJUSTMENT_STATE_CODES`): these represent cross-border totals, not state-level operator data.
- Convert `"X"`-encoded columns to boolean (`True` where marked, `False` otherwise).
- Replace the `1.0` float artifact in `other_ownership_description` (present in 2012-2015 LNG terminal records) with `pd.NA`, then apply `simplify_strings()`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia176__operation_types_and_sector_items` | `DataFrame` | Raw EIA-176 operation types and sector items table; primary source for all `is_*` columns and `operating_state`. | *required* |
| `_core_eia176__yearly_company_data` | `DataFrame` | Wide company-level EIA-176 data; provides numeric and boolean company fields. | *required* |

## `core_eia176__yearly_gas_disposition(_core_eia176__yearly_company_data, core_pudl__codes_subdivisions, raw_eia176__continuation_text_lines)`

Produce company-level gas disposition (EIA176, Lines 9.0 and 12.0-20.0).

## `core_eia176__yearly_gas_disposition_by_consumer(_core_eia176__yearly_company_data, core_pudl__codes_subdivisions)`

Produce annual company-level gas disposition by consumer class (EIA-176).

Transforms company-level EIA-176 data into a normalized table with one row per ("report\_year", "operator\_id\_eia", "operating\_state", "customer\_class", "revenue\_class") and three value columns: "consumers", "revenue", and "volume\_mcf".

Processing:

- Select sales and transport metrics for residential, commercial, industrial, electric\_power, vehicle\_fuel, and other.
- Validate that `sales_volume + transport_volume == total volume` per customer class.
- Normalize `operating_state` to two-letter subdivision codes via `core_pudl__codes_subdivisions`; drop rows with unknown states (these rows must contain zeros across value columns).
- Drop rows where all of `consumers`/`revenue`/`volume_mcf` are NULL.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `_core_eia176__yearly_company_data` | `DataFrame` | Wide company-level EIA-176 data with per-metric columns. | *required* |
| `core_pudl__codes_subdivisions` | `DataFrame` | Mapping from `subdivision_name` to `subdivision_code` used to normalize `operating_state`. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If component volumes don’t sum to totals, or if rows with unknown `operating_state` contain non-zero values. |

**Notes**

- `volume_mcf` is thousand cubic feet (MCF).
- `consumers` is a count; `revenue` is nominal USD as reported.
- `customer_class` and `revenue_class` are returned as categoricals.

## `core_eia176__yearly_gas_disposition_other(raw_eia176__continuation_text_lines, core_pudl__codes_subdivisions, _core_eia176__yearly_company_data)`

Produce detailed annual gas disposition to other uses (EIA-176, Line 18.4).

## `core_eia176__yearly_gas_exports(raw_eia176__continuation_text_lines, core_pudl__codes_subdivisions, _core_eia176__yearly_company_data)`

Produce detailed annual out-of-state gas deliveries (EIA-176, Line 14.0).

## `core_eia176__yearly_gas_imports(raw_eia176__continuation_text_lines, core_pudl__codes_subdivisions, _core_eia176__yearly_company_data)`

Produce company-level detailed annual gas imports (EIA-176, Line 3.0).

## `core_eia176__yearly_gas_supply(_core_eia176__yearly_company_data, core_pudl__codes_subdivisions, raw_eia176__continuation_text_lines)`

Produce company-level natural and supplemental gas supply (EIA176, Lines 1.0-7.0).

## `core_eia176__yearly_liquefied_natural_gas_inventory(_core_eia176__yearly_company_data, core_pudl__codes_subdivisions)`

Operator's LNG storage volume and capacity (EIA176, lines 8.0-8.2).

## `core_eia176__yearly_supplemental_gaseous_fuel_supplies(raw_eia176__continuation_text_lines, core_pudl__codes_subdivisions, _core_eia176__yearly_company_data)`

Produce detailed annual supplemental gaseous fuel supplies (EIA-176, Line 6.0).

## `get_wide_table(long_table, primary_key)`

Take a 'long' or entity-attribute-value table and return a wide table with one column per attribute/variable.

## `normalize_continuation_line_location_codes(df, core_pudl__codes_subdivisions, column)`

Validate and normalize EIA-176 continuation line location codes.

Values matching `core_pudl__codes_subdivisions` by name or code are converted to canonical two-letter state, province, or territory codes. Known EIA continuation line codes that are not state, province, or territory codes are allowed through unchanged so unexpected values still fail loudly. These allowed values are raw EIA `REF_CODE` values, not standardized ISO country codes.

## `validate_totals(_core_eia176__yearly_company_data, _core_eia176__yearly_aggregate_data)`

Compare reported and calculated totals for different geographical aggregates.

EIA reports an adjustment company at the area-level, so these values are expected to be identical. Once we validate this, we can preserve the detailed data and discard the aggregate data to remove duplicate information.
