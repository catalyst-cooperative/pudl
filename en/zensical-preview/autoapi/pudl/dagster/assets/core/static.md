# `pudl.dagster.assets.core.static`

Dagster assets for static reference tables.

This module defines assets that materialize small, stable lookup tables and other reference data that PUDL ships as part of the pipeline itself. Put asset definitions here when the data comes from packaged metadata or code-maintained constants rather than an external extract step, and keep source-specific extract logic elsewhere.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_read_static_encoding_tables(etl_group)`

Build dataframes of static tables from a data source for use as foreign keys.

There are many values specified within the data that are essentially constant, but which we need to store for data validation purposes, for use as foreign keys. E.g. the list of valid EIA fuel type codes, or the possible state and country codes indicating a coal delivery's location of origin. For now these values are primarily stored in a large collection of lists, dictionaries, and dataframes which are specified in the [`pudl.metadata`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/index.html#pudl.metadata>) subpackage. This function uses those data structures to populate a bunch of small infrastructural tables within the PUDL DB.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `etl_group` | `Literal['static_eia', 'static_ferc1', 'static_rus']` | name of static table etl group. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `dict[str, DataFrame]` | a dictionary with table names as keys and dataframes as values for all tables labeled as static tables in their resource `etl_group` |

## `static_eia_tables(context)`

Create static EIA tables.

## `static_ferc1_tables(context)`

Compile static tables for FERC1 for foreign key constraints.

This function grabs static encoded tables via [`_read_static_encoding_tables`](<#pudl.dagster.assets.core.static._read_static_encoding_tables>) as well as two static tables that are non-encoded tables (`ferc_accounts`).

## `static_pudl_tables(context)`

Read static tables compiled as part of PUDL and not from any agency dataset.

## `static_rus_tables(context)`

Create static RUS tables.
