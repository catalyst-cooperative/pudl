# `pudl.dagster.io_managers`

Dagster IO managers used by PUDL assets.

This module defines the IO-manager implementations that translate between Dagster asset execution and PUDL's storage formats, including Parquet (with native GeoParquet support for assets that return a [`geopandas.GeoDataFrame`](<https://geopandas.org/en/stable/docs/reference/api/geopandas.GeoDataFrame.html#geopandas.GeoDataFrame>)) and the FERC prerequisite SQLite databases. Put [`dagster.IOManager`](<https://docs.dagster.io/api/dagster/io-managers/#dagster.IOManager>) and [`dagster.ConfigurableIOManager`](<https://docs.dagster.io/api/dagster/io-managers/#dagster.ConfigurableIOManager>) classes here, along with configured singleton instances that the default code location reuses. Keep data-processing logic out of this module; it should focus on persistence, loading, and storage-compatibility concerns.

For the underlying Dagster concept, see [https://docs.dagster.io/guides/build/io-managers](<https://docs.dagster.io/guides/build/io-managers>)

## `default_io_managers = {'ferc1_dbf_sqlite_io_manager': ferc1_dbf_sqlite_io_manager, 'ferc1_xbrl_sqlite_io_manager': ferc1_xbrl_sqlite_io_manager, 'ferc714_xbrl_sqlite_io_manager': ferc714_xbrl_sqlite_io_manager, 'parquet_io_manager': parquet_io_manager}`

## `ferc1_dbf_sqlite_io_manager = FercDbfSqliteIOManager(global_data_config=global_data_config_resource, pudl_paths=pudl_paths_resource, zenodo_dois=zenodo_doi_settings_resource, dataset='ferc1')`

## `ferc1_xbrl_sqlite_io_manager = FercXbrlSqliteIOManager(global_data_config=global_data_config_resource, pudl_paths=pudl_paths_resource, zenodo_dois=zenodo_doi_settings_resource, dataset='ferc1')`

## `ferc714_xbrl_sqlite_io_manager = FercXbrlSqliteIOManager(global_data_config=global_data_config_resource, pudl_paths=pudl_paths_resource, zenodo_dois=zenodo_doi_settings_resource, dataset='ferc714')`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `parquet_io_manager = PudlParquetIOManager(pudl_paths=pudl_paths_resource)`

## `FercDbfSqliteIOManager`

Bases: `FercSqliteIOManagerBase`

IO manager for reading tables from FERC DBF SQLite databases.

Instantiate with `dataset` (`ferc1`, `ferc714`, etc.)

### `data_format = 'dbf'`

### `_query(table_name, years)`

Execute the year-filtered read against the FERC DBF SQLite database.

## `FercSqliteIOManagerBase`

Bases: `ConfigurableIOManager`

Shared lazy-loading behavior for FERC SQLite Dagster IO managers.

Subclasses provide the query details for a particular FERC SQLite backend, while this base class owns three shared responsibilities:

1. lazily creating and caching a SQLAlchemy engine for the configured database
2. lazily reflecting and caching SQLAlchemy metadata once the database exists
3. checking Dagster provenance metadata before each read

### `_engine = PrivateAttr(default=None)`

### `_metadata = PrivateAttr(default=None)`

### `_years_key`

### `data_format`

### `dataset`

### `db_name`

Return the SQLite database name for this dataset and data format.

### `db_path`

Return the canonical SQLite path for this dataset and data format.

### `engine`

Return a cached SQLAlchemy engine for this FERC SQLite database.

### `global_data_config`

### `metadata`

Return cached reflected metadata for this database.

The metadata is reflected on first access and reused for subsequent reads. Accessing this property requires the SQLite database to already exist.

### `pudl_paths`

### `zenodo_dois`

### `_check_provenance(context)`

Check that the existing FERC SQLite database is compatible with this run.

This is intentionally separate from engine and metadata caching because the compatibility check depends on the Dagster run context rather than on local process state.

### `_get_sqlalchemy_table(table_name)`

Return reflected SQLAlchemy table metadata for a FERC SQLite table.

### `_query(table_name, years)`

Execute a filtered read against the FERC SQLite database.

### `handle_output(context, obj)`

Reject writes because these IO managers currently support reads only.

### `load_input(context)`

Load a dataframe from the configured FERC SQLite database.

Ensure that the database exists and its schema has been reflected, then verify the upstream FERC-to-SQLite provenance recorded in Dagster before delegating to the subclass-specific query implementation.

### `teardown_after_execution(context)`

Dispose the cached engine when the resource's lifecycle ends.

## `FercXbrlSqliteIOManager`

Bases: `FercSqliteIOManagerBase`

IO manager for reading tables from a FERC XBRL SQLite database.

Instantiate with `dataset` (`ferc1`, `ferc714`, etc.).

### `data_format = 'xbrl'`

### `_query(table_name, years)`

Execute the full-table read against the FERC XBRL SQLite database.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_name` | `str` | Name of the table to query (without the `raw_<db_name>__` prefix). | *required* |
| `years` | `list[int]` | Years to include in the result set (passed to [`refine_report_year`](<#pudl.dagster.io_managers.FercXbrlSqliteIOManager.refine_report_year>)). | *required* |

### `refine_report_year(df, xbrl_years)`

Set a fact's report year by its actual dates.

Sometimes a fact belongs to a context which has no ReportYear associated with it; other times there are multiple ReportYears associated with a single filing. In these cases the report year of a specific fact may be associated with the other years in the filing.

In many cases we can infer the actual report year from the fact's associated time period - either duration or instant.

## `PudlParquetIOManager`

Bases: `ConfigurableIOManager`

IOManager that writes pudl tables to pyarrow parquet files.

### `pudl_paths`

### `_record_parquet_file_metadata(context, parquet_path)`

Attach file size and SHA-256 hash to the Dagster output metadata.

This metadata is later retrieved by the `pudl_datapackage` asset to populate the frictionless datapackage descriptor without re-reading the parquet files.

### `handle_output(context, obj)`

Writes a pudl dataframe to a Parquet file.

GeoDataFrames are written as GeoParquet using native geopandas output, which produces spec-compliant CRS metadata readable by DuckDB \>= 1.5. Regular DataFrames and Polars LazyFrames use the PUDL PyArrow schema to enforce exact column types on disk.

### `load_input(context)`

Loads pudl table from parquet file.

## `_get_dagster_instance_if_available(context)`

Return the Dagster instance from an input context if one was provided.

Returns `None` in two cases where provenance checks should be skipped:

- The context has no attached instance (e.g. ad hoc `InputContext` objects built by notebook or integration-test helpers).
- The instance is ephemeral (created by `execute_in_process()` without an explicit `instance=` argument). An ephemeral instance has an empty event log, so provenance checks against it would always raise rather than meaningfully validate.

## `get_table_name_from_context(context)`

Retrieves the table name from the context object.
