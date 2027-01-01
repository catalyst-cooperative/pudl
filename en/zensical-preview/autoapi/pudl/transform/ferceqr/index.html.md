# `pudl.transform.ferceqr`

Transform FERC Electric Quarterly Report (EQR) data.

This module implements the transformation stage of the PUDL pipeline for FERC EQR data. Raw EQR data is ingested as quarterly-partitioned Apache Parquet files and transformed into clean, typed core tables that are written back out as Parquet.

The module is structured in two layers:

Reusable DuckDB transformation helpers operate on [`duckdb.DuckDBPyRelation`](<https://duckdb.org/docs/lts/clients/python/reference/index.html#duckdb.DuckDBPyRelation>) objects and are composed together inside each Dagster asset definition.

Private expression factory functions that accept a column name (and optional parameters) and return a [`duckdb.Expression`](<https://duckdb.org/docs/lts/clients/python/reference/index.html#duckdb.Expression>) suitable for use inside [`apply_column_transforms`](<#pudl.transform.ferceqr.apply_column_transforms>).

Dagster assets apply these helpers to produce four core FERC EQR tables, each of which is partitioned by `year_quarter`:

- [`core_ferceqr__quarterly_identity`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-quarterly-identity>)
- [`core_ferceqr__transactions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-transactions>)
- [`core_ferceqr__contracts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-contracts>)
- [`core_ferceqr__quarterly_index_pub`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-quarterly-index-pub>)

## `_CHECK_EVALUATION_FETCH_LIMIT = 2000`

4 core ferceqr tables x \~52 quarters, with headroom for re-run partitions.

## `_CORE_FERCEQR_TABLE_LABELS = {dg.AssetKey(['core_ferceqr__quarterly_identity']): 'identity', dg.AssetKey(['core_ferceqr__contracts']): 'contracts', dg.AssetKey(['core_ferceqr__transactions']): 'transactions', dg.AssetKey(['core_ferceqr__quarterly_index_pub']): 'index_pub'}`

## `_EXTRACTION_STATS_ASSET_KEY = dg.AssetKey(['raw_ferceqr__extract_errors'])`

## `_EXTRACTION_STATS_FETCH_LIMIT = 500`

Comfortably more than the number of ferceqr quarters, even with some re-materialized more than once -- `fetch_materializations` returns most-recent-first, so the first record seen for each partition is already the one we want.

## `logger = get_logger(__name__)`

## `_build_ferceqr_diagnostics_rows(extraction_stats_by_quarter, check_evaluations_by_quarter)`

Flatten per-quarter extraction stats and check results into one wide table.

Each input dict is keyed by `year_quarter` but has a different, and possibly incomplete, set of keys underneath (e.g. a quarter can have extraction stats but no check evaluations yet, or vice versa). This produces one row per quarter seen in *either* input, with a fixed, predictable set of columns -- computed upfront from the *union* of per-quarter table/reject-reason keys actually observed -- so every row has the same shape and missing values show up as `0`/`None` rather than a missing column.

## `_latest_check_evaluations_by_quarter(instance)`

Return `{year_quarter: {table_label: evaluation}}` from each check's latest run.

Reads `pandera_schema_check` asset check evaluations for the four `core_ferceqr__*` tables directly from this Dagster instance's event log -- no Parquet data is read.

Unlike asset materializations, check evaluation events don't carry a `partition_key` field on the record itself -- the partition instead lives on the `AssetCheckEvaluation` payload, so this reads events generically (across *all* assets and checks in the instance, hence the high `_CHECK_EVALUATION_FETCH_LIMIT`) and filters down to the four `core_ferceqr__*` tables' `pandera_schema_check` results itself, rather than being able to ask the instance for exactly those upfront.

## `_latest_extraction_stats_by_quarter(instance)`

Return `{year_quarter: extraction_stats}` from each partition's latest run.

Reads the `extraction_stats` JSON metadata that [`pudl.extract.ferceqr.extract_ferceqr`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/extract/ferceqr.html#pudl.extract.ferceqr.extract_ferceqr>) attaches to `raw_ferceqr__extract_errors`, directly from this Dagster instance's event log -- no Parquet data is read.

## `_na_to_null(col_name)`

Return a DuckDB expression that converts `'N/A'` or `'NA'` strings to NULL.

The comparison is case-insensitive. All other values are uppercased and returned unchanged.

## `_parse_datetimes(col_name, fmt)`

Return a DuckDB expression that parses a datetime string column using `fmt`.

Uses DuckDB's `TRY_STRPTIME`, so values that cannot be parsed return `NULL` rather than raising an error.

## `_recode_categoricals(col_name, replace_mapping)`

Return a DuckDB expression that replaces exact categorical values in a column.

Generates a `CASE WHEN` expression with one equality branch per entry in `replace_mapping`. Keys not in the mapping are passed through unchanged via the `ELSE` clause.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `col_name` | `str` | Name of the DuckDB column whose values will be recoded. | *required* |
| `replace_mapping` | `dict[str, str]` | Maps each observed bad value (key) to its correct canonical replacement (value). | *required* |

## `_yn_to_bool(col)`

Return a DuckDB expression that converts `'Y'`/`'N'` strings to booleans.

The comparison is case-insensitive. Any value other than `'Y'` or `'N'` is mapped to `NULL`.

## `apply_column_transforms(table_data, columns, transform)`

Apply a DuckDB expression factory to a set of columns, replacing each in place.

The `transform` callable is invoked once per column name and must return a [`duckdb.Expression`](<https://duckdb.org/docs/lts/clients/python/reference/index.html#duckdb.Expression>) whose result will be aliased back to the original column name. All columns not listed in *columns* are passed through unchanged.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_data` | `DuckDBPyRelation` | DuckDB relation containing the columns to transform. | *required* |
| `columns` | `list[str]` | Names of the columns to which `transform` will be applied. | *required* |
| `transform` | `Callable[[str], Expression]` | Callable that accepts a column name and returns a DuckDB Expression defining the transformation for that column. | *required* |

## `apply_duckdb_dtypes(table_data, table_name, conn)`

Cast each column to the dtype declared in the PUDL metadata schema for the table.

Column types are looked up from the [`pudl.metadata.classes.Resource`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.Resource>) for `table_name`. Any custom enum types required by the schema are created in `conn` before the cast is applied.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_data` | `DuckDBPyRelation` | DuckDB relation whose columns will be cast. | *required* |
| `table_name` | `str` | PUDL table name used to look up the schema from the metadata. | *required* |
| `conn` | `DuckDBPyConnection` | DuckDB connection used to register custom enum types as needed. | *required* |

## `core_ferceqr__contracts(context, raw_ferceqr__contracts)`

Transform the raw FERC EQR electricity contracts table.

## `core_ferceqr__quarterly_identity(context, raw_ferceqr__ident)`

Transform the raw FERC EQR filer identity table.

## `core_ferceqr__quarterly_index_pub(context, raw_ferceqr__index_pub)`

Transform the raw FERC EQR index price publisher table.

## `core_ferceqr__transactions(context, raw_ferceqr__transactions)`

Transform the raw FERC EQR electricity transactions table.

## `drop_duckdb_columns(table_data, columns)`

Drop whichever of `columns` are present in a DuckDB relation.

Columns that are not in the relation are ignored rather than raising an error, so a column that is only reported in some raw filings can be dropped unconditionally.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_data` | `DuckDBPyRelation` | DuckDB relation containing the columns to drop. | *required* |
| `columns` | `list[str]` | Names of the columns to drop. | *required* |

## `ferceqr_pipeline_diagnostics(context)`

Compile a cross-quarter summary of ferceqr extraction and schema-check anomalies.

This asset produces no data of its own -- it exists purely to compile diagnostics that other ferceqr assets already record, into a single table visible in the Dagster UI without opening each quarter's materialization one at a time: the per-quarter `extraction_stats` metadata attached to `raw_ferceqr__extract_errors` (filing counts, corrupt archives, rejected records by reason), and the `pandera_schema_check` asset check results for the four `core_ferceqr__*` tables (row counts, primary-key violations, and other schema check failures).

Depending on *all* partitions of several partitioned upstream assets via [`dagster.AllPartitionMapping`](<https://docs.dagster.io/api/dagster/partitions/#dagster.AllPartitionMapping>) means materializing this asset re-scans the full history already recorded in this Dagster instance's event log each time -- cheap, since it only reads metadata, never the underlying Parquet data.

## `rename_duckdb_columns(table_data, mapping)`

Rename one or more columns in a DuckDB relation, passing all others through unchanged.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_data` | `DuckDBPyRelation` | DuckDB relation containing the columns to rename. | *required* |
| `mapping` | `dict[str, str]` | Maps existing column names to their new names. | *required* |
