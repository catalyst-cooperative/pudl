# `pudl.transform.eia923`

Module to perform data cleaning functions on EIA923 data tables.

## `COALMINE_COUNTRY_CODES = {'AU': 'AUS', 'CL': 'COL', 'CN': 'CAN', 'IS': 'IDN', 'PL': 'POL', 'RS': 'RUS', 'UK': 'GBR', 'VZ': 'VEN', 'OT': 'other_country', 'IM': 'unknown'}`

A mapping of EIA foreign coal mine country codes to 3-letter ISO-3166-1 codes.

The EIA-923 lists the US state of origin for coal deliveries using standard 2-letter US state abbreviations. However, foreign countries are also included as "states" in this category and because some of them have 2-letter abbreviation collisions with US states, their coding is non-standard.

Instead of using the provided non-standard codes, we convert to the ISO-3166-1 three letter country codes: [https://en.wikipedia.org/wiki/ISO\_3166-1\_alpha-3](<https://en.wikipedia.org/wiki/ISO_3166-1_alpha-3>)

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_aggregate_duplicate_boiler_fuel_keys(boiler_fuel_df)`

Combine boiler\_fuel rows with duplicate keys by aggregating them.

core\_eia923\_\_monthly\_boiler\_fuel contains a few records with duplicate keys, mostly caused by CA and CT parts of combined cycle plants being mapped to the same boiler ID. This is most likely a data entry error. See GitHub issue [\#852](<https://github.com/catalyst-cooperative/pudl/issues/852> "GitHub Issue: catalyst-cooperative/pudl #852")

One solution (implemented here) is to simply aggregate those records together. This is cheap and easy compared to the more thorough solution of making surrogate boiler IDs. Aggregation was preferred to purity due to the low volume of affected records (4.5% of combined cycle plants).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `boiler_fuel_df` | `DataFrame` | the boiler\_fuel dataframe | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A copy of boiler\_fuel dataframe with duplicates removed and aggregates appended. |

## `_aggregate_generation_fuel_duplicates(gen_fuel, nuclear=False)`

Aggregate remaining duplicate generation fuels.

There are a handful of plants (\< 100) whose prime\_mover\_code can't be imputed or duplicates exist in the raw table. We resolve these be aggregate the variable fields.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_fuel` | `DataFrame` | generation fuels dataframe. | *required* |
| `nuclear` | `bool` | adds nuclear\_unit\_id to list of natural key fields. | `False` |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `gen_fuel` | `DataFrame` | generation fuels dataframe without duplicates in natural key fields. |

## `_backfill_nuclear_unit_id(nuc_fuel)`

Backfill 2001 and 2002 nuclear\_unit\_id for plants with one nuclear unit.

2001 and 2002 core\_eia923\_\_monthly\_generation\_fuel records do not include nuclear\_unit\_id which is required for the primary key of nuclear\_unit\_fuel\_eia923. We backfill this field for plants with one nuclear unit. nuclear\_unit\_id is filled with 'UNK' if the nuclear\_unit\_id can't be recovered.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `nuc_fuel` | `DataFrame` | nuclear fuels dataframe. | *required* |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `nuc_fuel` | `DataFrame` | nuclear fuels dataframe with backfilled nuclear\_unit\_id field. |

## `_backfill_prime_mover_code(gen_fuel)`

Backfill 2001 and 2002 prime\_mover\_code for plants with one prime mover.

2001 and 2002 core\_eia923\_\_monthly\_generation\_fuel records do not include prime\_mover\_code which is required for the primary key. We backfill this field for plants with one prime mover. prime\_mover\_code is set to 'UNK' if future plants have multiple prime movers.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_fuel` | `DataFrame` | generation fuels dataframe. | *required* |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `gen_fuel` | `DataFrame` | generation fuels dataframe with backfilled prime\_mover\_code field. |

## `_build_emissions_control_dates(raw_value, year, month, day, min_valid_year, max_valid_year)`

Validate date parts and build parsed timestamps.

This helper centralizes range checks and date construction so all recognized input formats (full date, month/year, compact monthyear, year-only) use the same validation rules:

- month `00` is coerced to January
- years must be in `[min_valid_year, max_valid_year]`
- invalid calendar dates (e.g. day 32) raise

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_value` | `Series` | Original raw date strings, used to report readable error messages. | *required* |
| `year` | `Series` | Parsed year components. | *required* |
| `month` | `Series` | Parsed month components. | *required* |
| `day` | `Series` | Parsed day components. | *required* |
| `min_valid_year` | `int` | Lower accepted year bound. | *required* |
| `max_valid_year` | `int` | Upper accepted year bound. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `Series` | Parsed timestamps for valid date parts. |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If year/month/day parts violate expected constraints. |

## `_clean_emissions_control_dates(col, min_valid_year, max_valid_year, spot_fixes=None)`

Parse raw EIA-923 emissions-control date strings into datetimes.

Supported formats include:

- compact month-year: `012024`
- delimited month-year: `01-2024`, `1/20`
- full dates: `1/11/07`
- year-only values: `1990` (treated as January 1st)

Known non-date sentinel tokens (e.g. `na`, `CEM`) are converted to `NaT`.

Parsing is intentionally strict. Any value that is not explicitly recognized and validated will raise `ValueError` so future upstream format changes surface during ETL/testing rather than silently becoming bad timestamps.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `col` | `Series` | Raw date-like values to clean. | *required* |
| `spot_fixes` | `dict[str, Timestamp] \| None` | Optional table-specific mapping of raw string values to corrected timestamps. If provided, these mappings are applied before pattern parsing. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `Series` | A `datetime64[ns]` Series containing parsed timestamps and `NaT` for known missing/sentinel values. |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If characters, structure, or date parts violate parsing assumptions. |

## `_clean_gen_fuel_energy_sources(gen_fuel)`

Clean the generator\_fuel\_eia923.energy\_source\_code field specifically.

Transformations include:

- Remap MSW to biogenic and non biogenic fuel types.
- Fill missing energy\_source\_code using most common code for each AER fuel codes.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_fuel` | `DataFrame` | generation fuels dataframe. | *required* |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `gen_fuel` | `DataFrame` | generation fuels dataframe with cleaned energy\_source\_code field. |

## `_coalmine_cleanup(cmi_df, _core_censuspep__yearly_geocodes)`

Clean up the core\_eia923\_\_entity\_coalmine table.

This function does most of the core\_eia923\_\_entity\_coalmine table transformation. It is separate from the coalmine() transform function because of the peculiar way that we are normalizing the [`core_eia923__fuel_receipts_costs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-fuel-receipts-costs>) table.

All of the coalmine information is originally coming from the EIA fuel\_receipts\_costs spreadsheet, but it really belongs in its own table. We strip it out of FRC, and create that separate table, but then we need to refer to that table through a foreign key. To do so, we actually merge the entire contents of the coalmine table into FRC, including the surrogate key, and then drop the data fields.

For this to work, we need to have exactly the same coalmine data fields in both the new coalmine table, and the FRC table. To ensure that's true, we isolate the transformations here in this function, and apply them to the coalmine columns in both the FRC table and the coalmine table.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `cmi_df` | `DataFrame` | Coal mine information table (e.g. mine name, county, state) | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A cleaned DataFrame containing coalmine information. |

## `_core_eia923__boiler_fuel(raw_eia923__boiler_fuel)`

Transforms the core\_eia923\_\_monthly\_boiler\_fuel table.

Transformations include:

- Remove fields implicated elsewhere.
- Drop values with plant and boiler id values of NA.
- Replace . values with NA.
- Create a fuel\_type\_code\_pudl field that organizes fuel types into clean, distinguishable categories.
- Combine year and month columns into a single date column.
- Drop duplicate rows with NA or 0 in all value columns.

Eventually we should truncate this table by the last year-month that was integrated. Right now all months get integrated for a given year, regardless of whether there's data for them.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia923__boiler_fuel` | `DataFrame` | The raw `raw_eia923__boiler_fuel` dataframe. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Cleaned `core_eia923__monthly_boiler_fuel` dataframe ready for harvesting. |

## `_core_eia923__coalmine(raw_eia923__fuel_receipts_costs, _core_censuspep__yearly_geocodes)`

Transforms the raw\_eia923\_\_fuel\_receipts\_costs table.

Transformations include:

- Remove fields implicated elsewhere.
- Drop duplicates with MSHA ID.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia923__fuel_receipts_costs` | `DataFrame` | raw precursor to the [`core_eia923__fuel_receipts_costs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-fuel-receipts-costs>) table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Cleaned `_core_eia923__coalmine` dataframe ready for harvesting. |

## `_core_eia923__energy_storage(raw_eia923__energy_storage)`

Transforms the eia923\_energy\_storage table.

Transformations include:

- Replace . values with NA.
- Clean up `fuel_unit` strings.
- Make wide monthly columns into tall monthly columns.
- Convert date to month.
- Encode relevant columns.

Other cleaning that could be done:

- Come up with an encoder for `fuel_unit` (tricky because different between FERC and EIA).

## `_core_eia923__fuel_receipts_costs(raw_eia923__fuel_receipts_costs, _core_eia923__coalmine, _core_censuspep__yearly_geocodes)`

Transforms the eia923\_\_fuel\_receipts\_costs dataframe.

Transformations include:

- Remove fields implicated elsewhere.
- Replace . values with NA.
- Standardize codes values.
- Fix dates.
- Replace invalid mercury content values with NA.

Fuel cost is reported in cents per mmbtu. Converts cents to dollars.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia923__fuel_receipts_costs` | `DataFrame` | The raw `raw_eia923__fuel_receipts_costs` dataframe. | *required* |
| `_core_eia923__coalmine` | `DataFrame` | The cleaned pre-harvest EIA 923 coal mine dataframe. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Cleaned `eia923__fuel_receipts_costs` dataframe ready for harvesting. |

## `_core_eia923__generation(raw_eia923__generator)`

Transforms the EIA 923 generation table.

Transformations include:

- Drop rows with NA for generator id.
- Remove fields implicated elsewhere.
- Replace . values with NA.
- Drop generator-date row duplicates (all have no data).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia923__generator` | `DataFrame` | The raw `raw_eia923__generator` dataframe. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Cleaned `_core_eia923__generation` dataframe ready for harvesting. |

## `_core_eia923__monthly_cooling_system_information(raw_eia923__cooling_system_information)`

Transforms the eia923\_\_cooling\_system\_information dataframe.

Applies typical NA conversion and date conversion.

As of 2024-02-28: 2008 and 2009 only have annual rates, but the "\_rate\_gallons\_per\_minute" values are otherwise monthly; we leave them NA for 2008-2009 to avoid confusion.

As of 2024-02-28: In 2008 and 2009 the rate columns are labeled as "0.1 cubic feet per second"; In 2013 they change it to gallons/min.

If taken to mean that the earlier unit is literally deci-cubic-feet per second, we find that all these rates jump 10x when we hit the 2013 data; so we interpret "0.1 cubic feet per second" to mean "cubic feet per second, with precision of 0.1 cfs."

## `_core_eia923__pre_generation_fuel(raw_eia923__generation_fuel)`

Transforms the raw\_eia923\_\_generation\_fuel table.

Transformations include:

- Remove fields implicated elsewhere.
- Replace . values with NA.
- Create a fuel\_type\_code\_pudl field that organizes fuel types into clean, distinguishable categories.
- Combine year and month columns into a single date column.
- Clean and impute fuel\_type field.
- Backfill missing prime\_mover\_codes
- Create a separate generation\_fuel\_nuclear table.
- Aggregate records with duplicate natural keys.
- Drop duplicate fields where only difference is energy\_source\_code and 0 consumption data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia923__generation_fuel` | `DataFrame` | The raw `raw_eia923__generation_fuel` dataframe. | *required* |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `_core_eia923__generation_fuel` |  | Cleaned `eia923__generation_fuel` dataframe ready for harvesting. \_core\_eia923\_\_generation\_fuel\_nuclear: Cleaned `eia923__generation_fuel_nuclear` dataframe ready for harvesting. |

## `_core_eia923__yearly_byproduct_disposition(raw_eia923__byproduct_disposition)`

Transforms the eia923\_\_byproduct\_disposition table.

Transformations include:

- Replace . values with NA
- Drop rows with NA byproduct\_description. This also removes all duplicates based on report\_date, plant\_id\_eia, and byproduct\_description
- Convert 1000 tons to tons (avoiding steam sales, which are reported in MMBtu)
- Create a byproducts\_unit column based on the byproduct\_disposition

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia923__byproduct_disposition` | `DataFrame` | The raw `raw_eia923__byproduct_disposition` dataframe. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Cleaned `core_eia923__byproduct_disposition` dataframe ready for harvesting. |

## `_core_eia923__yearly_byproduct_expenses_and_revenues(raw_eia923__byproduct_expenses_and_revenues)`

Transforms the eia923\_\_byproduct\_expenses\_and\_revenues table.

Transformations include:

- Standardize NA values
- Convert integer year to datetime
- Convert 1000 dollars (opex and revenue columns) to dollars

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia923__byproduct_expenses_and_revenues` | `DataFrame` | The raw `raw_eia923__byproduct_expenses_and_revenues` dataframe. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Cleaned `_core_eia923__yearly_byproduct_expenses_and_revenues` dataframe ready for harvesting. |

## `_core_eia923__yearly_emissions_control(raw_eia923__emissions_control)`

Transforms the eia923\_\_emissions\_control table.

Transformations include:

- Standardize NA values
- Convert units from thousands of tons to tons
- Clean and standardize format of month-year date string columns

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia923__emissions_control` | `DataFrame` | The raw `raw_eia923__emissions_control` dataframe. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Cleaned `_core_eia923__yearly_emissions_control` dataframe ready for harvesting. |

## `_core_eia923__yearly_fgd_operation_maintenance(raw_eia923__fgd_operation_maintenance)`

Transforms the \_core\_eia923\_\_yearly\_fgd\_operation\_maintenance table.

Transformations include:

- Drop values with plant and boiler id values of NA.
- Replace . values with NA.
- Convert thousands of dollars to dollars.
- Fix datetimes for SO2 test dates.
- Ensure a unique primary key and drop some duplicated rows.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia923__fgd_operation_maintenance` | `DataFrame` | The raw `raw_eia923__fgd_operation_maintenance` dataframe. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Cleaned `_core_eia923__yearly_fgd_operation_maintenance` dataframe ready for harvesting. |

## `_core_eia923__yearly_fuel_stocks(raw_eia923__stocks)`

Transform the EIA-923 fossil-fuel stocks table.

The raw table reports end-of-month coal, petroleum liquids and petroleum coke stocks by census division / state, with one wide record per region and year (twelve columns per fuel). This transform:

- standardizes null values,
- drops the `early_release` flag (dropped from all EIA-923 tables),
- reshapes the wide monthly stock columns into tall monthly records via [`_yearly_to_monthly_records`](<#pudl.transform.eia923._yearly_to_monthly_records>), keeping one column per fuel type,
- builds a `report_date` from `report_year` and the reshaped month,
- strips the `census_division_and_state` labels (the raw values contain trailing whitespace), and
- converts the reported thousand-unit stock quantities to base units (short tons of coal, barrels of petroleum liquids and petroleum coke) following the same thousand-to-base convention used elsewhere in EIA-923.

The `census_division_and_state` column is intentionally left as-is and unconstrained: its raw values mix census divisions, individual states, multi-state groupings and a national total, and standardizing them against PUDL's state / census-region conventions is being handled separately (see [issue \#5081](<https://github.com/catalyst-cooperative/pudl/issues/5081>)).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia923__stocks` | `DataFrame` | The raw `raw_eia923__stocks` dataframe. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A tall monthly fuel-stocks dataframe keyed on `report_date` and `census_division_and_state` with one column per fuel stock type. |

## `_drop_duplicates__core_eia923__generation(gen_df, unit_test=False)`

## `_get_most_frequent_energy_source_map(gen_fuel)`

Get the a mapping of the most common energy\_source for each fuel\_type\_code\_agg.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_fuel` | `DataFrame` | generation\_fuel dataframe. | *required* |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `energy_source_map` | `dict[str, str]` | mapping of fuel\_type\_code\_agg to energy\_source\_code. |

## `_get_plant_nuclear_unit_id_map(nuc_fuel)`

Get a plant\_id -\> nuclear\_unit\_id mapping for all plants with one nuclear unit.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `nuc_fuel` | `DataFrame` | dataframe of nuclear unit fuels. | *required* |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `plant_to_nuc_id` | `dict[int, str]` | one to one mapping of plant\_id\_eia to nuclear\_unit\_id. |

## `_get_plant_prime_mover_map(gen_fuel)`

Get a plant\_id -\> prime\_mover\_code mapping for all plants with one prime mover.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_fuel` | `DataFrame` | dataframe of generation fuels. | *required* |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `fuel_type_map` | `dict[int, str]` | one to one mapping of plant\_id\_eia to prime\_mover\_codes. |

## `_map_prime_mover_sets(prime_mover_set)`

Map unique prime mover combinations to a single prime mover code.

In 2001-2019 data, the .value\_counts() of the combinations is: (CA, CT) 750 (ST, CA) 101 (ST) 60 (CA) 17 (CS, ST, CT) 2

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `prime_mover_set` | `ndarray` | unique combinations of prime\_mover\_code | *required* |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `str` | `str` | single prime mover code |

## `_parse_emissions_control_date_subset(raw_subset, pattern, min_valid_year, max_valid_year, month_group, day_group, default_month=1, default_day=1)`

Parse one recognized emissions-control date format for a subset of rows.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_subset` | `Series` | Raw date strings for rows matching one known format. | *required* |
| `pattern` | `str` | Regex pattern with a required `year` capture group and optional `month` / `day` groups. | *required* |
| `min_valid_year` | `int` | Lower accepted year bound. | *required* |
| `max_valid_year` | `int` | Upper accepted year bound. | *required* |
| `month_group` | `str \| None` | Name of the extracted month group or `None` to use `default_month`. | *required* |
| `day_group` | `str \| None` | Name of the extracted day group or `None` to use `default_day`. | *required* |
| `default_month` | `int` | Month value used when `month_group` is omitted. | `1` |
| `default_day` | `int` | Day value used when `day_group` is omitted. | `1` |

Returns:

| Type | Description |
| --- | --- |
| `Series` | Parsed datetime series for the input subset, with `0000` year fragments converted to `NaT` before year normalization. |

## `_yearly_to_monthly_records(df)`

Converts an EIA 923 record of 12 months of data into 12 monthly records.

Much of the data reported in EIA 923 is monthly, but all 12 months worth of data is reported in a single record, with one field for each of the 12 months. This function converts these annualized composite records into a set of 12 monthly records containing the same information, by parsing the field names for months, and adding a month field. Non - time series data is retained in the same format.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | A pandas DataFrame containing the annual data to be converted into monthly records. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A dataframe containing the same data as was passed in via df, but with monthly records as rows instead of as columns. |

## `cooling_system_information_continuity(csi)`

Check to see if columns vary as slowly as expected.

## `disposition_continuity_check(bpd)`

Check to see if columns vary as slowly as expected.

## `fgd_continuity_check(fgd)`

Check to see if columns vary as slowly as expected.

## `gen_fuel_nuclear(gen_fuel_nuke)`

Transforms the core\_eia923\_\_monthly\_generation\_fuel\_nuclear table.

Transformations include:

- Backfill nuclear\_unit\_ids for 2001 and 2002.
- Set all prime\_mover\_codes to 'ST'.
- Aggregate remaining duplicate units.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_fuel_nuke` | `DataFrame` | dataframe of nuclear unit fuels. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Transformed nuclear generation fuel table. |

## `plants_eia923(eia923_dfs, eia923_transformed_dfs)`

Transforms the plants\_eia923 table.

Much of the static plant information is reported repeatedly, and scattered across several different pages of EIA 923. The data frame that this function uses is assembled from those many different pages, and passed in via the same dictionary of dataframes that all the other ingest functions use for uniformity.

Transformations include:

- Map full spelling onto code values.
- Convert Y/N columns to booleans.
- Remove excess white space around values.
- Drop duplicate rows.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `eia923_dfs` | `dict[str, DataFrame]` | Each entry in this dictionary of DataFrame objects corresponds to a page from the EIA 923 form, as reported in the Excel spreadsheets they distribute. | *required* |
| `eia923_transformed_dfs` | `dict[str, DataFrame]` | A dictionary of DataFrame objects in which pages from EIA923 form (keys) correspond to normalized DataFrames of values from that page (values). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `dict[str, DataFrame]` | A dictionary of DataFrame objects in which pages from EIA923 form (keys) correspond to normalized DataFrames of values from that page (values). |

## `remove_duplicate_pks_boiler_fuel_eia923(bf)`

Deduplicate on primary keys for [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>).

There are a relatively small number of records \~5% from the boiler fuel table that have duplicate records based on what we believe is this table's primary keys. Fortunately, all of these duplicates have at least one records w/ only zeros and or nulls. So this method drops only the records which have duplicate pks and only have zeros or nulls in the non-primary key columns.

Note: There are 4 boilers in 2021 that are being dropped entirely during this cleaning. They have BOTH duplicate pks and only have zeros or nulls in the non-primary key columns. We could choose to preserve all instances of the pks even after [`drop_invalid_rows`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/classes.html#pudl.transform.classes.drop_invalid_rows>) or only dropping one when there are two. We chose to leave this be because it was minor and these boilers show up in other years. See [comment](<https://github.com/catalyst-cooperative/pudl/pull/2362#issuecomment-1470012538>) for more details.
