# `pudl.extract.eia930`

Extract EIA Form 930 data from CSVs.

EIA Form 930 is reported in half-year increments. Each half-year has three separate pages, which are stored as separate CSVs: "balance", "interchange", and "subregion." See [https://docs.catalyst.coop/pudl/en/latest/data\_sources/eia930.html](<https://docs.catalyst.coop/pudl/en/latest/data_sources/eia930.html>) for more information.

We extract these CSVs into DuckDB, rename the columns as per the column map, and dump out the concatenated pages to Parquet.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `extract_half_year_page(con, datastore, half_year, page)`

Extract data from a single CSV.

Reads into DuckDB for speed and memory use. To avoid reading the whole CSV into memory, we're extracting directly to a temporary directory.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `con` | `DuckDBPyConnection` | DuckDB connection. | *required* |
| `datastore` | `Datastore` | the Datastore we use to actually access the input data. | *required* |
| `half_year` | `str` | the half-year we're reading in. | *required* |
| `page` | `str` | the name of the page we're reading. | *required* |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `view_name` | `str` | name of DuckDB view that represents the read & renamed CSV. |

## `extract_page(datastore, page, half_years)`

Pull data for a page across many half-years into a Parquet file.

This involves reading each half-year, of course, but also concatenating them together and expanding the schema to fit all the columns we see.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `datastore` | `Datastore` | the Datastore we use to actually access the raw data. | *required* |
| `page` | `str` | the name of the page we're extracting. | *required* |
| `half_years` | `list[str]` | the set of half-year segments we're extracting. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `ParquetData` | ParquetData pointing to parquet file with raw table data. |

## `raw_eia930__balance(context)`

Raw balance page.

## `raw_eia930__interchange(context)`

Raw interchange page.

## `raw_eia930__subregion(context)`

Raw subregion page - only exists after 2018h2.
