# `pudl.scripts.dbt_helper`

A basic CLI to autogenerate dbt data test configurations.

## `ALL_TABLES = [r.name for r in all_resources()]`

## `UpdateResult = namedtuple('UpdateResult', ['success', 'message'])`

## `dbt_helper = main`

## `logger = get_logger(__name__)`

## `TableUpdateArgs`

Define a single class to collect the args for all table update commands.

### `clobber = False`

### `row_counts = False`

### `schema = False`

### `tables`

## `_calculate_row_counts(table_name, partition_expr=None)`

## `_combine_row_counts(existing, new)`

## `_extract_row_count_partitions(table)`

Extract partition columns from check\_row\_counts\_per\_partition tests in a DbtTable.

A bare `check_row_counts_per_partition` string entry (no `arguments:`) relies on the test's default `partition_expr` of `None`, so it counts as a row-counts test with no partition expression.

## `_get_existing_row_counts()`

## `_get_row_count_csv_path()`

## `_log_update_result(result)`

## `_source_selection(source)`

Translate a `--source` choice into a dbt node selection.

`None` means the default source, `pudl`. `"*"` selects every node. The `pudl` selection also includes the unit tests of our dbt macros, which don't depend on any source and so would otherwise never be run.

## `_write_row_counts(row_counts)`

## `insert_data_source(parent_dir, table_name)`

Convert parent\_dir and table\_name to parent\_dir/data\_source/table\_name.

Table name must have `<layer>_<source>__<...>` format.

## `main()`

Script for auto-generating dbt configuration and migrating existing tests.

This CLI currently provides the following sub-commands:

update-tables: which can update or create a dbt table (model) schema.yml file under the `dbt/models` repo. These configuration files tell dbt about the structure of the table and what data tests are specified for it. The script can also generate or update the expected row counts for existing tables, assuming they have been materialized to parquet files and are sitting in your $PUDL\_OUTPUT directory.

validate: run validation tests for a selection of dbt nodes.

Run `dbt_helper {command} --help` for detailed usage on each command.

## `maybe_schema_from_path(path)`

Load DbtSchema that may or may not be located at specified path.

If file is empty or does not exist, returns blank schema.

## `update_row_counts(table_name, dbt_root, clobber=False)`

Generate updated row counts per partition and write to csv file within dbt project.

## `update_table_schema(table_name, dbt_root)`

Generate and write out a schema.yaml file defining a new or updated table for dbt.

Incorporates handwritten models and data tests in corresponding schema.human.yml files, if present.

## `update_tables(tables, clobber, schema, row_counts)`

Add or update dbt schema configs and row count expectations for PUDL tables.

The `tables` argument can be a single table name, a list of table names, or 'all'. If 'all' the script will update configurations for for all PUDL tables.

If `--clobber` is set, existing configurations for tables will be overwritten. if this does not result in deletions.

## `validate(select=None, asset_select=None, source=None, exclude=None, dry_run=False, override_target=None, parquet_base_path=None)`

Validate a selection of dbt nodes.

Wraps the `dbt build` command line so we can annotate the result with the actual data that was returned from the test query.

Understands how to translate Dagster asset selection syntax into dbt node selections via the --asset-select flag.

Default behavior if you do not pass `--asset-select`, `--select` or `--source` is to validate the `pudl` source. The FERC EQR tables are only validated if you ask for them with `--source ferceqr`, and everything is validated with `--source "*"`.

Usage examples:

Run all the checks for one asset:

```text
$ dbt_helper validate --asset-select "key:out_eia__yearly_generators"
```

Run the checks for the FERC EQR tables (not run by default, since they are large):

```text
$ dbt_helper validate --source ferceqr
```

Run the checks for every source:

```text
$ dbt_helper validate --source "*"
```

Run the checks for one specific dbt node:

```text
$ dbt_helper validate --select "source:pudl_validation_tests.pudl.out_eia__yearly_generators"
```

Run checks for an asset and all its upstream dependencies:

```text
$ dbt_helper validate --asset-select "+key:out_eia__yearly_generators"
```

Exclude the row count tests:

```text
$ dbt_helper validate --asset-select "+key:out_eia__yearly_generators" --exclude "*check_row_counts*"
```

Validate Parquet files that live somewhere other than $PUDL\_OUTPUT/parquet:

```text
$ dbt_helper validate --asset-select "key:out_eia__yearly_generators" --parquet-base-path /path/to/parquet
```
