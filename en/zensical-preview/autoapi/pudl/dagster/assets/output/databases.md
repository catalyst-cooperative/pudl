# `pudl.dagster.assets.output.databases`

Dagster assets that assemble pudl.sqlite and pudl.duckdb from the Parquet outputs.

Once the ETL has written every table to Parquet, [`build_pudl_sqlite_asset`](<#pudl.dagster.assets.output.databases.build_pudl_sqlite_asset>) and [`build_pudl_duckdb_asset`](<#pudl.dagster.assets.output.databases.build_pudl_duckdb_asset>) each define a Dagster asset that rebuilds one all-in-one relational database from those files. [`_write_pudl_sqlite`](<#pudl.dagster.assets.output.databases._write_pudl_sqlite>) and [`_write_pudl_duckdb`](<#pudl.dagster.assets.output.databases._write_pudl_duckdb>) do the actual work. They are deliberately two separate functions rather than one parametrized one: the formats differ in schema, connection handling, and which constraints get enforced on write, and the `pudl.sqlite` path is expected to be deleted wholesale once its deprecation period ends.

## `_WRITE_EXCEPTIONS = (ValueError, duckdb.Error)`

Exceptions treated as data-quality problems with an individual table.

These are caught per table in the writers below so one bad table doesn't abort hundreds of others. ValueError comes from \_validate\_primary\_key(); duckdb.Error covers both problems reading a table's Parquet file (e.g. a column that doesn't match the declared schema) and the NOT NULL / UNIQUE / PRIMARY KEY / CHECK violations the destination raises back through DuckDB as the rows are streamed in.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `TableWriteErrorInfo`

A single table's failed write: which table, and the exception that stopped it.

### `exception`

The exception raised while validating or writing the table.

### `table_name`

Name of the table whose write failed.

## `TableWriteReport`

Outcome of building a database: where it landed, and any error reports.

### `db_path`

Path of the database file that was built.

### `errors = field(default_factory=list)`

One [`TableWriteErrorInfo`](<#pudl.dagster.assets.output.databases.TableWriteErrorInfo>) per failed table, in the order they failed.

### `failed_tables`

Names of the tables that failed to write.

Returns:

| Type | Description |
| --- | --- |
| `list[str]` | The `table_name` of every recorded error, in failure order. |

### `row_counts = field(default_factory=dict)`

Mapping of table name to number of rows written, per successfully written table.

### `summary()`

Human-readable report of every table that failed to write, and why.

Returns:

| Type | Description |
| --- | --- |
| `str` | A multi-line string: a single `"Wrote all N table(s)."` line when nothing failed, otherwise a header line plus one indented line per failed table. |

## `_copy_table(conn, resource, parquet_path, *, table_ref)`

Stream one table's Parquet data into `table_ref` via DuckDB.

DuckDB reads the Parquet file with its columnar engine and writes the rows straight into `table_ref` -- either a table in the DuckDB file itself, or a table in an attached SQLite database. Column order comes from the resource metadata so the `SELECT` lines up with the destination schema regardless of the Parquet file's column order.

`PRIMARY KEY` / `NOT NULL` / `UNIQUE` (and, for DuckDB, `CHECK`) are enforced by the destination as the rows land. SQLite foreign keys are declared but, per SQLite's default (`PRAGMA foreign_keys = OFF`), not checked on write; the DuckDB schema has no foreign keys at all.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `conn` | `DuckDBPyConnection` | An open DuckDB connection. For the SQLite destination the target database must already be attached. | *required* |
| `resource` | `Resource` | Metadata Resource for the table being written; supplies the ordered column list. | *required* |
| `parquet_path` | `Path` | Path to the source Parquet file for this table. | *required* |
| `table_ref` | `str` | Quoted SQL reference to the destination table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `int` | The number of rows in the destination table after the insert (which, for a freshly created table, is the number of rows written). |

Raises:

| Type | Description |
| --- | --- |
| `Error` | If the Parquet file doesn't match the declared schema, or the destination rejects a row for a `NOT NULL` / `UNIQUE` / `PRIMARY KEY` / `CHECK` violation as it lands. |

## `_has_integer_rowid_alias_pk(resource)`

Return whether SQLite will silently fail NOT NULL constraints on this PK.

When a table's primary key is a *single* column of `integer` (or `year`) type, SQLite treats that column as an alias for its internal `rowid` rather than as an ordinary constrained column. This has a surprising consequence: inserting `NULL` into that column does not raise an error, even though the column also has an explicit `NOT NULL` constraint (every PUDL primary key column does -- see `Resource._check_primary_key_in_fields`). Instead, SQLite silently substitutes the next available rowid and the insert succeeds -- a bad row (`NULL` where a primary key value was expected) is quietly laundered into a plausible-looking row instead of failing loudly.

Composite (multi-column) primary keys and non-integer single-column primary keys are not ROWID aliases, so SQLite's own `NOT NULL`/`UNIQUE` enforcement on those columns works as expected.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `resource` | `Resource` | Metadata Resource for the table, whose `schema.primary_key` and field types are inspected. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `bool` | True if the resource has a single-column `integer` (or `year`) primary key. False for composite or non-integer primary keys. |

## `_validate_primary_key(resource, paths)`

Check a table's Parquet data against its own primary key before writing.

Only active when [`_has_integer_rowid_alias_pk`](<#pudl.dagster.assets.output.databases._has_integer_rowid_alias_pk>) is True, since that is the only kind of primary key SQLite doesn't already enforce `NOT NULL` / `UNIQUE` on correctly. For all other cases SQLite's own constraint enforcement at insert time is sufficient, and this returns immediately without reading the Parquet file.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `resource` | `Resource` | Metadata Resource for the table to check. | *required* |
| `paths` | `PudlPaths` | PUDL workspace paths, used to locate the table's Parquet file. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If the Parquet data contains a null or duplicate primary key value. The message names the resource and lists each violation. |

## `_write_pudl_duckdb(table_names, paths)`

Assemble `$PUDL_OUTPUT/pudl.duckdb` from the Parquet outputs.

Lays down an empty schema through a throwaway SQLAlchemy engine, then reads each table's Parquet file straight into the DuckDB file with DuckDB's own engine.

Unlike the SQLite schema, keep every CHECK and type constraint our metadata defines (DuckDB enforces them cheaply on write). It omits foreign keys entirely: a handful of our FK column pairs have mismatched types that DuckDB rejects (issue [\#5552](<https://github.com/catalyst-cooperative/pudl/issues/5552> "GitHub Issue: catalyst-cooperative/pudl #5552")).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_names` | `Sequence[str]` | Tables to load, in the order they should be inserted. | *required* |
| `paths` | `PudlPaths` | Workspace paths, used to locate both the destination file and each table's Parquet file. Any existing destination file is deleted first; parent directories are created as needed. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `TableWriteReport` | A [`TableWriteReport`](<#pudl.dagster.assets.output.databases.TableWriteReport>) with a row count per table written and a [`TableWriteErrorInfo`](<#pudl.dagster.assets.output.databases.TableWriteErrorInfo>) per table that failed. |

## `_write_pudl_sqlite(table_names, paths)`

Assemble `$PUDL_OUTPUT/pudl.sqlite` from the Parquet outputs.

Lays down an empty schema through a throwaway SQLAlchemy engine, attaches to the empty database with DuckDB, reads each table's Parquet file, and streams it into the SQLite database through DuckDB's interface. This is \~20x faster than writing through Python's `sqlite3`.

The SQLite schema drops the CHECK and type constraints our metadata defines because they would be enforced by SQLite here, and it is slow. The data is already validated elsewhere by pandera and dbt. Foreign key constraints are declared but not enforced, per SQLite's `PRAGMA foreign_keys = OFF` default.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_names` | `Sequence[str]` | Tables to load, in the order they should be inserted. | *required* |
| `paths` | `PudlPaths` | Workspace paths, used to locate both the destination file and each table's Parquet file. Any existing destination file is deleted first; parent directories are created as needed. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `TableWriteReport` | A [`TableWriteReport`](<#pudl.dagster.assets.output.databases.TableWriteReport>) with a row count per table written and a [`TableWriteErrorInfo`](<#pudl.dagster.assets.output.databases.TableWriteErrorInfo>) per table that failed. |

## `build_pudl_db_asset(*, name, description, write_db, asset_keys)`

Handles the shared logic that feeds error reports into Dagster metadata.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `name` | `str` | Asset name (`"pudl_sqlite"` / `"pudl_duckdb"`). | *required* |
| `description` | `str` | Dagster asset description. | *required* |
| `write_db` | `Callable[[Sequence[str], PudlPaths], TableWriteReport]` | The per-format writer ([`_write_pudl_sqlite`](<#pudl.dagster.assets.output.databases._write_pudl_sqlite>) / [`_write_pudl_duckdb`](<#pudl.dagster.assets.output.databases._write_pudl_duckdb>)). It resolves its own destination path from the workspace paths and reports it back on the [`TableWriteReport`](<#pudl.dagster.assets.output.databases.TableWriteReport>). | *required* |
| `asset_keys` | `Sequence[AssetKey]` | Keys of the Parquet-writing assets whose tables to include; used both as the asset's deps and as the ordered list of tables to insert. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `AssetsDefinition` | A Dagster `AssetsDefinition` for the database asset. |

## `build_pudl_duckdb_asset(asset_keys)`

Build the `pudl_duckdb` asset.

## `build_pudl_sqlite_asset(asset_keys)`

Build the `pudl_sqlite` asset. Delete this once `pudl.sqlite` is retired.
