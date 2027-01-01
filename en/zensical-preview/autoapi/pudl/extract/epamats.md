# `pudl.extract.epamats`

Retrieve data from EPA MATS hourly zipped CSVs.

The MATS data structure is similar to EPA CEMS but with different pollutants. Each year's data is stored in a zip file (e.g., epamats-2015.zip) containing quarterly CSV files (e.g., epamats-2015q1.csv). The data tracks hourly Hg (mercury), HCl (hydrochloric acid), and HF (hydrogen fluoride) emissions from coal-fired power plants.

Similar to CEMS, the `plant_id_epa` field (Facility ID in raw data) needs to be mapped to `plant_id_eia` during transformation using the core\_epa\_\_assn\_eia\_epacamd crosswalk.

## `DTYPE_DICT = {'State': pl.datatypes.Categorical, 'Facility Name': pl.datatypes.String, 'Facility ID': pl.datatypes.Int64, 'Unit ID': pl.datatypes.String, 'Date': pl.datatypes.Date, 'Hour': pl.datatypes.Int16, 'Operating Time': pl.datatypes.Float64, 'MATS Gross Load (MW)': pl.datatypes.Float64, 'MATS Heat Input (mmBtu)': pl.datatypes.Float64, 'Hg Output Rate (lb/GWh)': pl.datatypes.Float64, 'Hg Input Rate (lb/TBtu)': pl.datatypes.Float64, 'Hg Mass (lbs)': pl.datatypes.Float64, 'Hg Mass Measure Indicator': pl.datatypes.Categorical, 'HCl Output Rate (lb/MWh)': pl.datatypes.Float64, 'HCL Input Rate (lb/mmBtu)': pl.datatypes.Float64, 'HCl Mass (lbs)': pl.datatypes.Float64, 'HCl Mass Measure Indicator': pl.datatypes.Categorical, 'HF Output Rate (lb/MWh)': pl.datatypes.Float64, 'HF Input Rate (lb/mmBtu)': pl.datatypes.Float64, 'HF Mass (lbs)': pl.datatypes.Float64, 'HF Mass Measure Indicator': pl.datatypes.Categorical, 'Associated Stacks': pl.datatypes.String, 'Steam Load (1000 lb/hr)': pl.datatypes.Float64, 'Primary Fuel Type': pl.datatypes.Categorical, 'Secondary Fuel Type': pl.datatypes.Categorical, 'Unit Type': pl.datatypes.Categorical, 'SO2 Controls': pl.datatypes.Categorical, 'NOx Controls': pl.datatypes.Categorical, 'PM Controls': pl.datatypes.Categorical, 'Hg Controls': pl.datatypes.Categorical}`

Dict: Data types for EPA MATS columns.

## `RENAME_DICT = {'State': 'state', 'Facility Name': 'plant_name_epa', 'Facility ID': 'plant_id_epa', 'Unit ID': 'emissions_unit_id_epa', 'Date': 'op_date', 'Hour': 'op_hour', 'Operating Time': 'operating_time_hours', 'MATS Gross Load (MW)': 'gross_load_mw', 'MATS Heat Input (mmBtu)': 'heat_content_mmbtu', 'Hg Output Rate (lb/GWh)': 'hg_output_rate_lb_per_gwh', 'Hg Input Rate (lb/TBtu)': 'hg_input_rate_lb_per_tbtu', 'Hg Mass (lbs)': 'hg_mass_lbs', 'Hg Mass Measure Indicator': 'hg_mass_measurement_code', 'HCl Output Rate (lb/MWh)': 'hcl_output_rate_lb_per_mwh', 'HCL Input Rate (lb/mmBtu)': 'hcl_input_rate_lb_per_mmbtu', 'HCl Mass (lbs)': 'hcl_mass_lbs', 'HCl Mass Measure Indicator': 'hcl_mass_measurement_code', 'HF Output Rate (lb/MWh)': 'hf_output_rate_lb_per_mwh', 'HF Input Rate (lb/mmBtu)': 'hf_input_rate_lb_per_mmbtu', 'HF Mass (lbs)': 'hf_mass_lbs', 'HF Mass Measure Indicator': 'hf_mass_measurement_code', 'Associated Stacks': 'associated_stacks', 'Steam Load (1000 lb/hr)': 'steam_load_1000_lbs', 'Primary Fuel Type': 'primary_fuel_type', 'Secondary Fuel Type': 'secondary_fuel_type', 'Unit Type': 'unit_type', 'SO2 Controls': 'so2_controls', 'NOx Controls': 'nox_controls', 'PM Controls': 'pm_controls', 'Hg Controls': 'hg_controls'}`

Dict: Mapping from raw EPA MATS column names to PUDL column names.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `EpaMatsDatastore`

Bases: `EpaCemsDatastore`

Helper class to extract MATS resources from datastore.

MATS resources are identified by a year and a quarter. Each year's data is in a zip file containing 4 quarterly CSV files. Inherits the zip-reading and column-renaming logic from [`EpaCemsDatastore`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/extract/epacems.html#pudl.extract.epacems.EpaCemsDatastore>); only the dataset name, column mapping, and dtypes differ.

### `dataset_name = 'epamats'`

Name of the dataset used to fetch zipfile resources from the datastore.

### `dtype_dict = DTYPE_DICT`

Data types for the raw columns.

### `rename_dict = RENAME_DICT`

Mapping from raw column names to PUDL column names.

## `EpaMatsPartition`

Bases: `EpaCemsPartition`

Represents a MATS partition identifying a unique quarterly resource file.

Inherits the year\_quarter validation, year/quarter properties, and datastore filters from [`EpaCemsPartition`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/extract/epacems.html#pudl.extract.epacems.EpaCemsPartition>); only the CSV filename differs.

### `get_quarterly_file()`

Return the name of the CSV file within the zip that holds quarterly data.

## `raw_epamats__hourly_emissions(context)`

Extract raw EPA MATS hourly emissions data and return as a pandas DataFrame.
