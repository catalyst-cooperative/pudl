# `pudl.transform.ferc714`

Transformation of the FERC Form 714 data.

FERC Form 714 has two separate raw data sources - CSV and XBRL. For both sources there is usually some specific processing that needs to happen before the two data sources get concatenated together to create the full timeseries. We are currently processing three tables from 714. Each one is processed using a similar pattern: we've defined a class with a run classmethod as a coordinating method, any table-specific transforms are defined as staticmethod's within the table class and any generic 714 transforms are defined as internal module functions. The table assets are created through a small function that calls the run method. Any of the methods or functions that only apply to either of the raw data sources should include a raw datasource suffix.

## `BAD_RESPONDENTS = [2, 319, 99991, 99992, 99993, 99994, 99995]`

Fake respondent IDs for database test entities.

## `DISCONTINUOUS_DATES = [{'report_year': 2025, 'gap_count': 11}, {'report_year': 2024, 'gap_count': 13}, {'report_year': 2023, 'gap_count': 13}, {'report_year': 2022, 'gap_count': 17}, {'report_year': 2021, 'gap_count': 11}]`

Identified gaps in hourly timeseries. The vast majority of these are around daylight saving time switchover dates, though there are a couple exceptions. We expect to add to this list each year.

## `DUPLICATED_DATETIMES = {2007: 1, 2008: 1, 2009: 1, 2012: 1, 2013: 2, 2022: 4, 2024: 1, 2025: 1}`

Identified duplicated UTC datetimes resulting from changes to a planning area's reporting timezone or duplicated reporting on Jan 1st in two report years.

## `EIA_CODE_FIXES = {'combined': {24: 2775, 47: 56812, 146: 59504, 180: 32790, 194: 14379, 206: 58791, 201: 56090, 205: 58790, 213: 64898, 162: 25471, 163: 19610, 217: 19610}, 'xbrl': {'C011373': 14610, 'C011421': 9617, 'C002732': 56365, 'C002447': 7004, 'C001526': 14369, 'C001132': 15248}, 'csv': {134: 5416, 203: 12341, 292: 20382, 301: 14725, 302: 14725, 303: 14725, 304: 14725, 305: 14725, 306: 14725, 309: 12427, 295: 40229, 312: 59435, 329: 39347}}`

Overrides of FERC 714 respondent IDs with wrong or missing EIA Codes.

This is used in [`RespondentId.spot_fix_eia_codes`](<#pudl.transform.ferc714.RespondentId.spot_fix_eia_codes>). The dictionary is organized by "source" keys ("combined", "csv", or "xbrl"). Each source's value is a secondary dictionary which contains source respondent ID's as keys and fixes for EIA codes as values.

We separated these fixes by either coming directly from the CSV data, the XBRL data, or the combined data. We use the corresponding source or PUDL-derived respondent ID to identify the EIA code to overwrite. We could have combined these fixes all into one set of combined fixes identified by the PUDL-derived `respondent_id_ferc714`, but this way we can do more targeted source-based cleaning and test each source's EIA codes before the sources are concatenated together.

## `RENAME_COLS = {'core_ferc714__respondent_id': {'csv': {'respondent_id': 'respondent_id_ferc714_csv', 'respondent_name': 'respondent_name_ferc714', 'eia_code': 'eia_code'}, 'xbrl': {'entity_id': 'respondent_id_ferc714_xbrl', 'respondent_legal_name': 'respondent_name_ferc714', 'respondent_identification_code': 'eia_code'}}, 'core_ferc714__hourly_planning_area_demand': {'csv': {'report_yr': 'report_year', 'plan_date': 'report_date', 'respondent_id': 'respondent_id_ferc714_csv', 'timezone': 'utc_offset_code'}, 'xbrl': {'entity_id': 'respondent_id_ferc714_xbrl', 'date': 'report_date', 'report_year': 'report_year', 'time_zone': 'utc_offset_code', 'planning_area_hourly_demand_megawatts': 'demand_mwh'}}, 'core_ferc714__yearly_planning_area_demand_forecast': {'csv': {'respondent_id': 'respondent_id_ferc714_csv', 'report_yr': 'report_year', 'plan_year': 'forecast_year', 'summer_forecast': 'summer_peak_demand_forecast_mw', 'winter_forecast': 'winter_peak_demand_forecast_mw', 'net_energy_forecast': 'net_demand_forecast_mwh'}, 'xbrl': {'entity_id': 'respondent_id_ferc714_xbrl', 'start_date': 'start_date', 'end_date': 'end_date', 'report_year': 'report_year', 'planning_area_hourly_demand_and_forecast_year': 'forecast_year', 'planning_area_hourly_demand_and_forecast_summer_forecast': 'summer_peak_demand_forecast_mw', 'planning_area_hourly_demand_and_forecast_winter_forecast': 'winter_peak_demand_forecast_mw', 'planning_area_hourly_demand_and_forecast_forecast_of_annual_net_energy_for_load': 'net_demand_forecast_mwh'}}}`

## `TIMEZONE_CODES = {'EST': 'America/New_York', 'EDT': 'America/New_York', 'CST': 'America/Chicago', 'CDT': 'America/Chicago', 'MST': 'America/Denver', 'MDT': 'America/Denver', 'PST': 'America/Los_Angeles', 'PDT': 'America/Los_Angeles', 'AKST': 'America/Anchorage', 'AKDT': 'America/Anchorage', 'HST': 'Pacific/Honolulu'}`

Mapping between standardized time offset codes and canonical timezones.

## `TIMEZONE_OFFSET_CODES = {'EST': pd.Timedelta(-5, unit='hours'), 'EDT': pd.Timedelta(-5, unit='hours'), 'CST': pd.Timedelta(-6, unit='hours'), 'CDT': pd.Timedelta(-6, unit='hours'), 'MST': pd.Timedelta(-7, unit='hours'), 'MDT': pd.Timedelta(-7, unit='hours'), 'PST': pd.Timedelta(-8, unit='hours'), 'PDT': pd.Timedelta(-8, unit='hours'), 'AKST': pd.Timedelta(-9, unit='hours'), 'AKDT': pd.Timedelta(-9, unit='hours'), 'HST': pd.Timedelta(-10, unit='hours')}`

A mapping of timezone offset codes to Timedelta offsets from UTC.

Note that the FERC 714 instructions state that all hourly demand is to be reported in STANDARD time for whatever timezone is being used. Even though many respondents use daylight savings / standard time abbreviations, a large majority do appear to conform to using a single UTC offset throughout the year. There are 6 instances in which the timezone associated with reporting changed dropped.

## `TIMEZONE_OFFSET_CODE_FIXES = {2: {'CPT': 'CST'}, 10: {'CPT': 'EST'}, 15: {'MS': 'MST'}, 17: {'CS': 'CST', 'CD': 'CDT', np.nan: 'CST'}, 19: {'CTR': 'CST', 'CSR': 'CST', 'CPT': 'CST', 'DST': 'CST', np.nan: 'CST'}, 20: {'3': 'MST'}, 23: {np.nan: 'EST'}, 27: {'AKS': 'AKST', 'AST': 'AKST', 'AKD': 'AKDT', 'ADT': 'AKDT', 'AKT': 'AKST', '1': 'AKST', '2': 'AKDT'}, 28: {np.nan: 'EST'}, 29: {np.nan: 'PST'}, 31: {np.nan: 'CST'}, 34: {'1': 'EST', '2': 'EDT', np.nan: 'EST', 'UTC': 'EST'}, 35: {np.nan: 'CST'}, 37: {'MS': 'MST'}, 40: {'DST': 'EST'}, 42: {np.nan: 'CST'}, 45: {'DST': 'CDT', np.nan: 'CST'}, 47: {np.nan: 'MST'}, 48: {np.nan: 'MST'}, 50: {np.nan: 'CST'}, 51: {'DST': 'EDT', 'EPT': 'EST'}, 54: {'CPT': 'CST'}, 56: {'CPT': 'CST'}, 57: {np.nan: 'CST'}, 58: {'CS': 'CST'}, 65: {'CPT': 'CST', np.nan: 'CST'}, 66: {'CS': 'CDT', 'CD': 'CST', '433': 'CDT'}, 68: {'E': 'EST', np.nan: 'EST'}, 73: {'PPT': 'PDT'}, 77: {'EAS': 'EST'}, 80: {'CPT': 'CST'}, 81: {'CPT': 'CST'}, 83: {'CS': 'CST', 'CD': 'CDT'}, 84: {'PPT': 'PST'}, 85: {'CPT': 'CST'}, 95: {np.nan: 'PST'}, 97: {np.nan: 'CST'}, 100: {'206': 'EST', 'DST': 'EDT', np.nan: 'EST'}, 101: {np.nan: 'EST'}, 102: {'CDS': 'CDT', 'CDST': 'CDT'}, 105: {np.nan: 'CDT'}, 106: {'MPP': 'MST', 'MPT': 'MST'}, 113: {'DST': 'EST'}, 114: {'EDS': 'EDT', 'DST': 'EDT', 'EPT': 'EST'}, 115: {'DST': 'CDT'}, 119: {'EPT': 'EST'}, 122: {'DST': 'EDT', 'EPT': 'EST'}, 123: {'1': 'EST', '2': 'EDT', 'DST': 'EDT'}, 128: {'PPT': 'PST'}, 132: {'DST': 'PST', np.nan: 'PST'}, 134: {'CDS': 'CDT'}, 137: {'DST': 'EDT'}, 142: {'CPT': 'CST'}, 143: {'DST': 'CDT'}, 146: {'CPT': 'CST'}, 148: {'DST': 'CDT'}, 152: {np.nan: 'CST'}, 153: {'CDS': 'CDT'}, 159: {'EDS': 'EDT'}, 163: {'CPT': 'CST'}, 164: {'CPT': 'CST', np.nan: 'CST'}, 168: {'CEN': 'CST'}, 175: {np.nan: 'EST'}, 180: {np.nan: 'MST'}, 181: {np.nan: 'EST'}, 183: {'CPT': 'CST'}, 184: {'CPT': 'CST'}, 185: {'CPT': 'CST'}, 186: {'CPT': 'CST'}, 194: {'PPT': 'PST'}, 195: {'DST': 'EDT', 'EDS': 'EDT', 'EPT': 'EST'}, 210: {'EPT': 'EST'}, 211: {'CDST': 'CDT'}, 214: {'EPT': 'EST'}, 215: {'EDT/EST': 'EST', 'EST/EDT': 'EST'}, 216: {np.nan: 'CST'}, 217: {'CPT': 'CST'}}`

## `TIMEZONE_OFFSET_CODE_FIXES_BY_YEAR = [{'respondent_id_ferc714': 33, 'report_year': 2006, 'utc_offset_code': 'PST'}, {'respondent_id_ferc714': 124, 'report_year': 2015, 'utc_offset_code': 'MST'}, {'respondent_id_ferc714': 176, 'report_year': 2011, 'utc_offset_code': 'CST'}, {'respondent_id_ferc714': 179, 'report_year': 2011, 'utc_offset_code': 'CST'}]`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `HourlyPlanningAreaDemand`

Class for building the [`core_ferc714__hourly_planning_area_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-hourly-planning-area-demand>) asset.

The [`core_ferc714__hourly_planning_area_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-hourly-planning-area-demand>) table is an hourly time series of demand by Planning Area.

Most of the methods in this class as staticmethods. The purpose of using a class in this instance is mostly for organizing the table specific transforms under the same name-space.

### `clean_utc_code_offsets_and_set_timezone(df)`

Clean UTC Codes and set timezone.

### `construct_utc_datetime(df)`

Construct datetime\_utc column.

### `convert_dates_to_zero_offset_hours_xbrl(xbrl)`

Convert all hours to: Hour (24-hour clock) as a zero-padded decimal number.

The FERC 714 form includes columns for the hours of each day. Those columns are labeled with 1-24 to indicate the hours of the day. The XBRL filings themselves have time-like string associated with each of the facts. They include both a the year-month-day portion (formatted as %Y-%m-%d) as well as an hour-minute-second component (semi-formatted as T%H:%M:%S). Attempting to simply convert this timestamp information to a datetime using the format `"%Y-%m-%dT%H:%M:%S"` fails because about a third of the records include hour 24 - which is not an accepted hour in standard datetime formats.

The respondents that report hour 24 do not report hour 00. We have done some spot checking of values reported to FERC and have determined that hour 24 seems to correspond with hour 00 (of the next day). We have not gotten complete confirmation from FERC staff that this is always the case, but it seems like a decent assumption.

So, this step converts all of the hour 24 records to be hour 00 of the next day, and converts the `report_date` strings to datetimes.

### `convert_dates_to_zero_seconds_xbrl(xbrl)`

Convert the last second of the day records to the first (0) second of the next day.

There are a small amount of records which report the last "hour" of the day as last second of the day, as opposed to T24 cleaned in [`convert_dates_to_zero_offset_hours_xbrl`](<#pudl.transform.ferc714.HourlyPlanningAreaDemand.convert_dates_to_zero_offset_hours_xbrl>) or T00 which is standard for a datetime. This function finds these records and adds one second to them and then ensures all of the records has 0's for seconds.

### `drop_missing_utc_offset(df)`

Drop records with missing UTC offsets and zero demand.

### `ensure_dates_are_continuous(df, source)`

Assert that almost all respondents have continuous timestamps.

The xbrl data frequently includes gaps around daylight savings switchover dates. These are catalogued in DISCONTINUOUS\_DATES. The csv data has 10 gaps. Pretty good all in all!

### `ensure_non_duplicated_datetimes(df)`

Report and drop duplicated UTC datetimes.

### `melt_hourx_columns_csv(df)`

Melt hourX columns into hours.

There are some instances of the CSVs with a 25th hour. We drop those entirely because almost all of them are unusable (0.0 or daily totals), and they shouldn't really exist at all based on FERC instructions.

### `merge_instant_and_duration_tables_xbrl(instant_xbrl, duration_xbrl, table_name)`

Merge XBRL instant and duration tables, reshaping instant as needed.

FERC714 XBRL instant period signifies that it is true as of the reported date, while a duration fact pertains to the specified time period. The `date` column for an instant fact corresponds to the `end_date` column of a duration fact.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `instant_xbrl` | `DataFrame` | table representing XBRL instant facts. | *required* |
| `duration_xbrl` | `DataFrame` | table representing XBRL duration facts. | *required* |
| `table_name` | `str` | name of the table being transformed. Not currently used. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A unified table combining the XBRL duration and instant facts, if both types of facts were present. If either input dataframe is empty, the other dataframe is returned unchanged, except that several unused columns are dropped. If both input dataframes are empty, an empty dataframe is returned. |

### `parse_date_strings_csv(csv)`

Convert report\_date into pandas Datetime types.

Make the report\_date column from the daily string `report_date` and the integer `hour` column.

### `remove_yearly_records_duration_xbrl(duration_xbrl)`

Convert a table with mostly daily records with some annuals into fully daily.

Almost all of the records have a start\_date that == the end\_date which I'm assuming means the record spans the duration of one day there are a small handful of records which seem to span a full year.

### `run(raw_csv, raw_xbrl_duration, raw_xbrl_instant, pudl_paths)`

Build the [`core_ferc714__hourly_planning_area_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-hourly-planning-area-demand>) asset.

To transform this table we have to process the instant and duration xbrl tables so we can merge them together and process the XBRL data. We also have to process the CSV data so we can concatenate it with the XBLR data. Then we can process all of the data together.

For both the CSV and XBRL data, the main transforms that are happening have to do with cleaning the timestamps in the data, resulting in timestamps that are in a datetime format and are nearly continuous for every respondent.

Once the CSV and XBRL data is merged together, the transforms are mostly focused on cleaning the timezone codes reported to FERC and then using those timezone codes to convert all of timestamps into UTC datetime.

The outcome here is nearly continuous and non-duplicative time series.

### `spot_fix_records_xbrl(xbrl)`

Spot fix some specific XBRL records.

### `spot_fix_values(df)`

Spot fix values.

### `standardize_offset_codes(df, offset_fixes)`

Convert to standardized UTC offset abbreviations.

This function ensures that all of the 3-4 letter abbreviations used to indicate a timestamp's localized offset from UTC are standardized, so that they can be used to make the timestamps timezone aware. The standard abbreviations we're using are:

"HST": Hawaii Standard Time "AKST": Alaska Standard Time "AKDT": Alaska Daylight Time "PST": Pacific Standard Time "PDT": Pacific Daylight Time "MST": Mountain Standard Time "MDT": Mountain Daylight Time "CST": Central Standard Time "CDT": Central Daylight Time "EST": Eastern Standard Time "EDT": Eastern Daylight Time

In some cases different respondents use the same non-standard abbreviations to indicate different offsets, and so the fixes are applied on a per-respondent basis, as defined by offset\_fixes.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | DataFrame containing a utc\_offset\_code column that needs to be standardized. | *required* |
| `offset_fixes` |  | A dictionary with respondent\_id\_ferc714 values as the keys, and a dictionary mapping non-standard UTC offset codes to the standardized UTC offset codes as the value. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `Series` | Standardized UTC offset codes. |

## `RespondentId`

Class for building the [`core_ferc714__respondent_id`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-respondent-id>) asset.

Most of the methods in this class as staticmethods. The purpose of using a class in this instance is mostly for organizing the table specific transforms under the same name-space.

### `clean_eia_codes_xbrl(xbrl)`

Make eia\_code's cleaner coming from the XBRL data.

Desired outcomes here include all respondents have only one non-null eia\_code and all eia\_codes that are actually the respondent\_id\_ferc714\_xbrl are nulled.

### `condense_into_one_source_table(df)`

Condense the CSV and XBRL records together into one record.

We have two records coming from each of the two sources in this table. This method simply drops duplicates based on the PKs of the table. We know that the names are different in the CSV vs the XBRL source. We are going to grab the XBRL names because they are more recent.

NOTE: We could have merged the data in [`run`](<#pudl.transform.ferc714.RespondentId.run>) instead of concatenating along the index. We would have had to develop different methods for [`ensure_eia_code_uniqueness`](<#pudl.transform.ferc714.RespondentId.ensure_eia_code_uniqueness>).

### `convert_into_static_table_xbrl(xbrl)`

Convert this annually reported table into a skinnier, static table.

The CSV table is entirely static - it doesn't have any reported changes that vary over time. The XBRL table does have start and end dates in it. In order to merge these two sources, we are checking whether or not the shared variables change over time and then converting this table into a non-time-varying table.

### `ensure_eia_code_uniqueness(df, source)`

Ensure there is only one unique eia\_code for each respondent.

### `fill_missing_eia_codes(df)`

Fill missing eia\_code values with unique non-null value per respondent.

### `run(raw_csv, raw_xbrl_duration, pudl_paths)`

Build the table for the [`core_ferc714__respondent_id`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-respondent-id>) asset.

Process and combine the CSV and XBRL based data.

There are two main threads of transforms happening here:

- Table compatibility: The CSV raw table is static (does not even report years) while the xbrl table is reported annually. A lot of the downstream analysis expects this table to be static. So the first step was to check whether or not the columns that we have in the CSV years had consistent data over the few XBRL years that we have. There are a small number of eia\_code's we needed to clean up, but besides that it was static. We then convert the XBRL data into a static table, then we concat-ed the tables and checked the static-ness again via [`ensure_eia_code_uniqueness`](<#pudl.transform.ferc714.RespondentId.ensure_eia_code_uniqueness>).
- eia\_code cleaning: Clean up FERC-714 respondent names and manually assign EIA utility IDs to a few FERC Form 714 respondents that report planning area demand, but which don't have their corresponding EIA utility IDs provided by FERC for some reason (including PacifiCorp). Done all via [`spot_fix_eia_codes`](<#pudl.transform.ferc714.RespondentId.spot_fix_eia_codes>) & EIA\_CODE\_FIXES.

### `spot_fix_eia_codes(df, source)`

Spot fix the eia\_codes.

Using the manually compiled fixes to the `eia_code` column stored in [`EIA_CODE_FIXES`](<#pudl.transform.ferc714.EIA_CODE_FIXES>), replace the reported values by respondent.

## `YearlyPlanningAreaDemandForecast`

Class for building the [`core_ferc714__yearly_planning_area_demand_forecast`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-yearly-planning-area-demand-forecast>) asset.

The [`core_ferc714__yearly_planning_area_demand_forecast`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-yearly-planning-area-demand-forecast>) table is an annual, forecasted time series of demand by Planning Area.

Most of the methods in this class as staticmethods. The purpose of using a class in this instance is mostly for organizing the table specific transforms under the same name-space.

### `average_duplicate_pks_csv(df)`

Average forecast values for duplicate primary keys.

The XBRL data had duplicate primary keys, but it was easy to parse them by keeping rows with the most recent publication\_time value. The CSVs have no such distinguishing column, despite having some duplicate primary keys.

This function takes the average of the forecast values for rows with duplicate primary keys. There are only 6 respondent/report\_year/ forecast year rows where the forecast values differ. One of those is a pair where one forecast value is 0. We'll take the non-zero value here and average out the rest.

### `run(raw_csv, raw_xbrl_duration, pudl_paths)`

Build the [`core_ferc714__yearly_planning_area_demand_forecast`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-yearly-planning-area-demand-forecast>) asset.

To transform this table we have to process the CSV data and the XBRL duration data (this data has no instant table), merge together the XBRL and CSV data, and process the combined datasets.

The main transforms include spot-fixing forecast years with [`spot_fix_forecast_years_xbrl`](<#pudl.transform.ferc714.YearlyPlanningAreaDemandForecast.spot_fix_forecast_years_xbrl>) and averaging out duplicate forecast values for duplicate primary key rows in the CSV table.

### `spot_fix_forecast_years_xbrl(df)`

Spot fix forecast year errors.

This function fixes the following errors:

- There's one record with an NA forecast\_year value. This row also has no demand forecast values. Because forecast\_year is a primary key we can't have any NA values. Because there are no substantive forecasts in this row, we can safely remove this row.
- respondent\_id\_ferc714 number 107 reported their forecast\_year as YY instead of YYYY values.
- There's also at least one forecast year value reported as 3033 that should be 2033.

This function also checks that the values for forecast year are within an expected range.

## `_assign_respondent_id_ferc714(df, source)`

Assign the PUDL-assigned respondent\_id\_ferc714 based on the native respondent ID.

We need to replace the natively reported respondent ID from each of the two FERC714 sources with a PUDL-assigned respondent ID. The mapping between the native ID's and these PUDL-assigned ID's can be accessed in the database tables `respondents_csv_ferc714` and `respondents_xbrl_ferc714`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | the input table with the native respondent ID column. | *required* |
| `source` | `Literal['csv', 'xbrl']` | the lower-case string name of the source of the FERC714 data. Either csv or xbrl. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | an augmented version of the input `df` with a new column that replaces the natively reported respondent ID with the PUDL-assigned respondent ID. |

## `_fillna_respondent_id_ferc714_source(df, source)`

Fill missing CSV or XBRL respondent id.

The source (CSV or XBRL) tables get assigned a PUDL-derived `respondent_id_ferc714` ID column (via [`_assign_respondent_id_ferc714`](<#pudl.transform.ferc714._assign_respondent_id_ferc714>)). After we concatenate the source tables, we sometimes backfill and forward-fill the source IDs (`respondent_id_ferc714_csv` and `respondent_id_ferc714_xbrl`). This way the older records from the CSV years will also have the XBRL ID's and vice versa. This will enable users to find the full timeseries of a respondent that given either source ID (instead of using the source ID to find the PUDL-derived ID and then finding the records).

## `_filter_for_freshest_data_xbrl(raw_xbrl, table_name, instant_or_duration, pudl_paths)`

Wrapper around filter\_for\_freshest\_data\_xbrl.

Most of the specific stuff here is in just converting the core table name into the raw instant or duration XBRL table name.

## `_pre_process_csv(df, table_name)`

A simple transform function for processing the CSV raw data.

- Removes footnotes columns ending with \_f
- Drops report\_prd, spplmnt\_num, and row\_num columns
- Excludes records which pertain to bad (test) respondents.

## `assign_report_day(df, date_col)`

Add a report\_day column.

## `core_ferc714__hourly_planning_area_demand(context, raw_csv, raw_xbrl_duration, raw_xbrl_instant)`

Build the [`core_ferc714__hourly_planning_area_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-hourly-planning-area-demand>).

This is a light wrapper around [`HourlyPlanningAreaDemand`](<#pudl.transform.ferc714.HourlyPlanningAreaDemand>) because it seems you need to build an asset from a function - not a staticmethod of a class.

## `core_ferc714__respondent_id(context, raw_csv, raw_xbrl_duration)`

Transform the FERC 714 respondent IDs, names, and EIA utility IDs.

This is a light wrapper around [`RespondentId`](<#pudl.transform.ferc714.RespondentId>) because you need to build an asset from a function - not a staticmethod of a class.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_csv` | `DataFrame` | Raw table describing the FERC 714 Respondents from the CSV years. | *required* |
| `raw_xbrl_duration` | `DataFrame` | Raw table describing the FERC 714 Respondents from the XBRL years. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A clean(er) version of the FERC-714 respondents table. |

## `core_ferc714__yearly_planning_area_demand_forecast(context, raw_csv, raw_xbrl_duration)`

Build the [`core_ferc714__yearly_planning_area_demand_forecast`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-yearly-planning-area-demand-forecast>).

This is a light wrapper around [`YearlyPlanningAreaDemandForecast`](<#pudl.transform.ferc714.YearlyPlanningAreaDemandForecast>) because it seems you need to build an asset from a function - not a staticmethod of a class.
