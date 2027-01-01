# `pudl.scripts.generate_pudl_duckdb`

Generate a DuckDB database of views onto Parquet files for each datapackage.

Each registered datapackage gets its own standalone database, named `<package>_views.duckdb` (e.g. `pudl_views.duckdb`). The `_views` suffix distinguishes these from databases that hold the data itself, like `pudl.duckdb`. Every table is exposed as a view reading the Parquet files directly, in a schema named for where the files live (`local`, `nightly`, `stable`, `published`). Nothing is copied.

## `REMOTE_BASE_PATHS = {'pudl': {'nightly': 's3://pudl.catalyst.coop/nightly', 'stable': 's3://pudl.catalyst.coop/stable'}, 'ferceqr': {'published': 's3://pudl.catalyst.coop/ferceqr'}}`

Remote locations of each package's Parquet files, keyed by package then schema.

A `local` schema pointing at `$PUDL_OUTPUT/parquet` is always added. A package with no entry here only gets the `local` schema.

## `_view_location(resource, base_path)`

Return what a resource's view should read, and the path to check for existence.

The layout comes from the resource's own declared `path`, not from the package it belongs to. A path with a directory component is a directory of partition files and is read with a glob; a bare file name is a single Parquet file.

Returns:

| Type | Description |
| --- | --- |
| `tuple[str, str]` | The file or glob to select from, and the file or directory that must exist. |

## `create_views(conn, package, base_paths)`

Create a view for each of a package's resources in each of its schemas.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `conn` | `DuckDBPyConnection` | Connection to the database to create the views in. | *required* |
| `package` | `Package` | Datapackage whose resources should be exposed as views. | *required* |
| `base_paths` | `Mapping[str, str]` | Where the package's Parquet files live, keyed by schema name. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `list[str]` | The `schema.table` name of every view created. A resource whose files don't exist at a location is skipped there, since local outputs are often incomplete. |

## `main()`

Create a DuckDB database of views onto Parquet files for each datapackage.
