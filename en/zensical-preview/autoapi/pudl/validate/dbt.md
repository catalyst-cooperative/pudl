# `pudl.validate.dbt`

Wrap DBT invocations so we can get custom behavior.

## `ALL_DBT_SOURCES = '*'`

Selector value meaning every dbt source.

## `DBT_SOURCES = tuple(DATAPACKAGES)`

Names of the dbt sources: one per datapackage, each validated against its own set of Parquet outputs.

## `DBT_UNIT_TESTS_PATH = 'tests/unit_tests'`

Path, relative to the dbt project, of the unit tests of our dbt macros.

## `DEFAULT_DBT_SOURCE = 'pudl'`

The dbt source validated when none is specified.

## `logger = get_logger(__name__)`

## `BuildResult`

Bases: `NamedTuple`

Combine overall result with any useful failure context.

### `failure_contexts`

### `status_counts`

Number of dbt nodes (tests and seeds) with each result status, e.g. `pass`.

### `success`

### `format_failure_contexts()`

Nice legible output for logs.

## `NodeContext`

Bases: `NamedTuple`

Associate a node's *name* with information describing what went wrong.

### `context`

### `name`

### `pretty_print()`

Nice output for logging to stdout.

## `__get_compiled_sql_contexts(nodes)`

Run the compiled SQL against duckdb to get failure contexts.

## `__get_failed_nodes(results)`

Get test node output from tests that failed.

## `__get_quantile_contexts(nodes, dbt, dbt_dir)`

Run debug\_quantile\_constraints macro for failed quantile constraints.

This is a little tricky because the macro output is just logged to stdout, and not stored in the dbt.invoke result. So, for each node, we:

- redirect stdout
- run the macro based on node information
- parse stdout to get the context

Also, if a node has multiple parents, we don't know which table to pass into `debug_quantile_constraints` so we just skip it.

## `_preserve_logging_propagation()`

Restore logging propagation settings after a dbt invocation.

Invoking dbt via dbtRunner triggers Dagster's logging initialization, which resets `logging.getLogger("dagster").propagate` to `False`. This context manager saves and restores the setting so callers don't experience unexpected side effects on the global logging configuration.

## `build_with_context(node_selection, dbt_target, node_exclusion=None, parquet_base_path=None)`

Run the DBT build and get failure information back.

- run the DBT build using our selection, returning test failures
- split the test failures by type - for most, we will just run the compiled SQL, but other tests such as the weighted quantile tests need extra handling
- get contexts for various test failure types
- print out test failure context

## `dagster_to_dbt_selection(selection, defs, manifest=None)`

Translate dagster asset selection to db node selection.

We use the dbt manifest to determine which sources are defined in dbt so that we can map them to dagster assets. So, we need to generate a fresh dbt manifest via `dbt parse` whenever we run this function.

- turn asset selection into asset keys
- turn asset keys into node names
- turn node names into selection string

## `install_dbt_deps(dbt=None)`

Ensure dbt package dependencies are installed in the project directory.
