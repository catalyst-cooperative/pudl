# `pudl.extract.epacems`

Retrieve data from EPA CEMS hourly zipped CSVs.

Prior to August 2023, this data was retrieved from an FTP server. After August 2023, this data is now retrieved from the CEMS API. The format of the files has changed from monthly CSVs for each state to one CSV per state per year. The names of the columns have also changed. Column name compatibility was determined by reading the CEMS API documentation on column names.

Presently, this module is where the CEMS columns are renamed and dropped. Any columns in the IGNORE\_COLS dictionary are excluded from the final output. All of these columns are calculable rates, measurement flags, or descriptors (like facility name) that can be accessed by merging this data with the EIA860 plants entity table. We also remove the `FACILITY_ID` field because it is internal to the EPA's business accounting database.

Pre-transform, the `plant_id_epa` field is a close but not perfect indicator for `plant_id_eia`. In the raw data it's called `Facility ID` (ORISPL code) but that's not entirely accurate. The core\_epa\_\_assn\_eia\_epacamd crosswalk will show that the mapping between `Facility ID` as it appears in CEMS and the `plant_id_eia` field used in EIA data. Hence, we've called it `plant_id_epa` until it gets transformed into `plant_id_eia` during the transform process with help from the crosswalk.

## `API_DTYPE_DICT = {'State': pl.datatypes.Categorical, 'Facility ID': pl.datatypes.Int64, 'Unit ID': pl.datatypes.String, 'Date': pl.datatypes.Date, 'Hour': pl.datatypes.Int16, 'Operating Time': pl.datatypes.Float64, 'Gross Load (MW)': pl.datatypes.Float64, 'Steam Load (1000 lb/hr)': pl.datatypes.Float64, 'SO2 Mass (lbs)': pl.datatypes.Float64, 'SO2 Mass Measure Indicator': pl.datatypes.Categorical, 'NOx Mass (lbs)': pl.datatypes.Float64, 'NOx Mass Measure Indicator': pl.datatypes.Categorical, 'CO2 Mass (short tons)': pl.datatypes.Float64, 'CO2 Mass Measure Indicator': pl.datatypes.Categorical, 'Heat Input (mmBtu)': pl.datatypes.Float64}`

## `API_RENAME_DICT = {'State': 'state', 'Facility ID': 'plant_id_epa', 'Unit ID': 'emissions_unit_id_epa', 'Date': 'op_date', 'Hour': 'op_hour', 'Operating Time': 'operating_time_hours', 'Gross Load (MW)': 'gross_load_mw', 'Steam Load (1000 lb/hr)': 'steam_load_1000_lbs', 'SO2 Mass (lbs)': 'so2_mass_lbs', 'SO2 Mass Measure Indicator': 'so2_mass_measurement_code', 'NOx Mass (lbs)': 'nox_mass_lbs', 'NOx Mass Measure Indicator': 'nox_mass_measurement_code', 'CO2 Mass (short tons)': 'co2_mass_tons', 'CO2 Mass Measure Indicator': 'co2_mass_measurement_code', 'Heat Input (mmBtu)': 'heat_content_mmbtu'}`

Dict: A dictionary containing EPA CEMS column names (keys) and replacement names to use when reading those columns into PUDL (values).

There are some duplicate rename values because the column names change year to year.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `EpaCemsDatastore`

Helper class to extract EpaCems resources from datastore.

EpaCems resources are identified by a year and a quarter. Each of these zip files contains one csv file. This class implements get\_data\_frame method that will rename columns for a quarterly CSV file. Subclasses (e.g. the MATS extractor) can override `dataset_name`, `rename_dict`, and `dtype_dict` to reuse the same zip-reading logic for similarly-structured datasets.

### `dataset_name = 'epacems'`

Name of the dataset used to fetch zipfile resources from the datastore.

### `datastore = datastore`

### `dtype_dict = API_DTYPE_DICT`

Data types for the raw columns.

### `rename_dict = API_RENAME_DICT`

Mapping from raw column names to PUDL column names.

### `get_data_frame(partition)`

Constructs dataframe from a zipfile for a given (year\_quarter) partition.

## `EpaCemsPartition`

Bases: `BaseModel`

Represents EpaCems partition identifying unique resource file.

### `quarter`

Return the quarter associated with the year\_quarter.

### `year`

Return the year associated with the year\_quarter.

### `year_quarter`

### `get_filters()`

Returns filters for retrieving given partition resource from Datastore.

### `get_quarterly_file()`

Return the name of the CSV file that holds annual hourly data.

## `extract_quarter(context, year_quarter)`

Extract a single quarter of EPA CEMS data return it as a lazy polars DataFrame.

If the requested quarter is not found in the datastore, an empty DataFrame with the expected columns is returned.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `context` |  | dagster keyword that provides access to resources and config. | *required* |
| `year_quarter` | `str` | Year quarter to process, formatted like '1995q1'. | *required* |
