# `pudl.extract.vcerare`

Extract VCE Resource Adequacy Renewable Energy (RARE) Power Dataset.

This dataset has 1,000s of columns, so we don't want to manually specify a rename on import because we'll pivot these to a column in the transform step. We adapt the standard extraction infrastructure to simply read in the data.

Each annual zip folder contains a folder with three files: Wind\_Power\_140m\_Offshore\_county.csv Wind\_Power\_100m\_Onshore\_county.csv Fixed\_SolarPV\_Lat\_UPV\_county.csv

The drive also contains one more CSV file: vce\_county\_lat\_long\_fips\_table.csv. This gets read in when the fips partition is set to True.

## `DATETIME_HOUR_OF_YEAR_START_YEAR = 2024`

## `VCERARE_PAGES = {'Wind_Power_140m_Offshore_county.csv': 'raw_vcerare__offshore_wind_power_140m', 'Wind_Power_100m_Onshore_county.csv': 'raw_vcerare__onshore_wind_power_100m', 'Fixed_SolarPV_Lat_UPV_county.csv': 'raw_vcerare__fixed_solar_pv_lat_upv'}`

## `logger = logging_helpers.get_logger(__name__)`

## `_clean_column_name(col)`

Match the raw VCE RARE column naming convention to PUDL's snake\_case.

## `_vcerare_column_types(year)`

Build a DuckDB `columns` schema from a raw VCE RARE CSV header row.

Every column is a per-county/subregion capacity factor (`DOUBLE`) except the first, unnamed column, which is always `hour_of_year` and whose type depends on the report year (see `DATETIME_HOUR_OF_YEAR_START_YEAR`). The set of county/subregion columns is not stable across vintages, so it's always derived from the actual header row rather than hardcoded.

## `extract_vcerare(context)`

Extract data from all vcerare pages and write to parquet files.

## `raw_vcerare__lat_lon_fips(context)`

Extract lat/lon to FIPS and county mapping CSV.

This dataframe is static, so it has a distinct partition from the other datasets and its extraction is controlled by a boolean in the ETL run.
