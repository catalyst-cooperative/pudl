# `pudl.workspace.setup`

Tools for setting up and managing PUDL workspaces.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `PudlPaths`

Bases: `BaseSettings`

These settings provide access to various PUDL directories.

It is primarily configured via PUDL\_INPUT and PUDL\_OUTPUT environment variables. Other paths of relevance are derived from these.

### `model_config = SettingsConfigDict(env_file='.env', extra='ignore')`

### `pudl_input`

### `pudl_output`

### `create_directories()`

Create PUDL input and output directories if they don't already exist.

### `duckdb_path(name)`

Return path to locally stored DuckDB file.

### `normalize_paths(value)`

Normalize configured paths to absolute `Path` objects.

### `output_file(filename)`

Path to file in PUDL output directory.

### `parquet_path(table_name=None)`

Return path to parquet file for given database and table.

### `partitioned_parquet_paths(table_name)`

Return path to parquet file for given database and table.

### `set_path_overrides(input_dir=None, output_dir=None)`

Set PUDL\_INPUT and/or PUDL\_OUTPUT env variables.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `input_dir` | `str \| None` | if set, overrides PUDL\_INPUT env variable. | `None` |
| `output_dir` | `str \| None` | if set, overrides PUDL\_OUTPUT env variable. | `None` |

### `sqlite_path(name)`

Return path to locally stored SQLite DB file.
