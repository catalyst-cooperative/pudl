# `pudl.dagster.asset_checks`

Programmatically defined Dagster asset checks for PUDL.

This module should contain Dagster asset-check definitions and helper functions that evaluate the quality or structural correctness of already-materialized assets. Put checks here when they belong in the Dagster asset graph and should run as blocking or reporting validations attached to specific assets, especially when they can be derived from metadata or shared validation patterns. Keep business transformations and dbt-only data tests out of this module so it remains focused on Dagster-native asset validation.

For the underlying Dagster concept see [https://docs.dagster.io/guides/test/asset-checks](<https://docs.dagster.io/guides/test/asset-checks>)

For data validation we almost entirely rely on [`dbt`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/validate/dbt.html#pudl.validate.dbt>) data tests defined using SQL and executed across our Parquet outputs using `duckdb`.

We primarily use Dagster asset checks to validate the schemas of PUDL tables throughout the pipeline. We use `pandera` to programmatically define dataframe schemas based on the PUDL metadata with the asset check factory [`asset_check_from_schema`](<#pudl.dagster.asset_checks.asset_check_from_schema>) defined below. A handful of asset checks that were particularly difficult to translate to SQL/dbt data tests are also defined here, but in general all data validation tests should go in dbt.

## `DATAPACKAGE_V2_PROFILE_PATH = PUDL_PACKAGE_DATA_PATH / 'frictionless' / 'datapackage_v2_profile.json'`

Vendored copy of the official Data Package v2 JSON Schema profile.

## `SCHEMA_CHECK_NAME = 'pandera_schema_check'`

Name of the schema check attached to every asset that has a defined schema.

Other code reads these check results by name (see `pudl.transform.ferceqr`), and [`asset_check_from_schema`](<#pudl.dagster.asset_checks.asset_check_from_schema>) sets it explicitly so it can't change by accident when the underlying function is renamed.

## `default_asset_checks = list(itertools.chain.from_iterable(dg.load_asset_checks_from_modules(modules) for modules in all_asset_modules.values()))`

## `duckdb_assets = ['core_ferceqr__quarterly_identity', 'core_ferceqr__contracts', 'core_ferceqr__quarterly_index_pub', 'core_ferceqr__transactions']`

## `_ColumnMismatch`

Bases: `NamedTuple`

How a Parquet file's columns differ from the fields its resource declares.

### `extra`

Columns in the file that the descriptor doesn't declare.

### `missing`

Fields the descriptor declares that aren't columns in the file.

## `_build_registry_from_descriptor(descriptor)`

Build a Pint registry from the `unit_registry` embedded in a datapackage descriptor.

Raises `KeyError` if the descriptor has no `unit_registry` field, or `ValueError` if the field is missing the expected `definitions` list.

## `_collect_asset_metadata(asset_value)`

Collect basic metadata about the asset.

## `_collect_dtype_metadata(asset_value, resource)`

Build metadata comparing actual dataframe dtypes to metadata-driven expectations.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `asset_value` | `LazyFrame \| DataFrame` | Asset output to introspect. Supported types are [`pandas.DataFrame`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame>) and `polars.LazyFrame`. | *required* |
| `resource` | `Resource` | PUDL metadata resource whose schema fields define expected columns and dtypes. | *required* |

Returns:

<table>       <thead>         <tr>           <th>Type</th>           <th>Description</th>         </tr>       </thead>       <tbody>           <tr class="doc-section-item">             <td>                   <code><a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#dict">dict</a>[<a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#str">str</a>, <a class="autorefs autorefs-external" href="https://docs.python.org/3/library/typing.html#typing.Any">Any</a>]</code>             </td>             <td>               <div class="doc-md-description">                 <p>A metadata dictionary with:</p> <ul> <li><code>field_details</code>: per-column expected/actual dtype details, declared   constraints, and whether the column is content-checked (see   <a class="autorefs autorefs-internal" href="https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.FieldConstraints.requires_content_validation"><code>requires_content_validation</code></a>).</li> <li><code>column_comparison</code>: expected/actual column counts and optional missing   or extra column lists.</li> <li><code>type_mismatches</code>: only present when common columns have differing dtype   strings.</li> </ul>               </div>             </td>           </tr>       </tbody>     </table>

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If `asset_value` is not a supported dataframe type. |

**Notes**

Expected dtypes are captured as strings from `field.to_pandera_column()`. Any errors while computing expected dtypes are recorded inline as `"Error: ..."` values rather than raised.

## `_collect_geometry_metadata(asset_value)`

Collect GeoPandas-specific metadata.

## `_collect_primary_key_metadata(resource, actual_columns)`

Describe the primary-key check that will run for this resource, if any.

Whether a composite-uniqueness check is chunked (see [`pk_check_chunk_field`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.Schema.pk_check_chunk_field>)) is a cheap attribute lookup, not a re-run of the (potentially expensive, for our largest tables) chunking logic itself.

## `_datapackage_v2_validator()`

Return a validator for the vendored Data Package v2 profile.

## `_extract_actual_columns_and_dtypes(asset_value)`

Extract actual column names and dtypes from supported dataframe objects.

## `_failure_cases_sample(failure_cases, max_failure_samples=20)`

Return `(total_count, bounded_json_safe_sample)` for an error's failure cases.

Structured (list of records) rather than a stringified table dump: the latter embeds Polars' box-drawing-character table rendering as a giant escaped-newline blob, unreadable once JSON-encoded for Dagster's UI. Falls back to a plain string only for failure-case types we don't specifically recognize.

`total_count` always reflects the true total; max\_failure\_samples just bounds how much actual data gets rendered inline, so a violation affecting millions of rows doesn't balloon the check's metadata payload.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `failure_cases` | `Any` | The `failure_cases` attribute of a Pandera `SchemaError`. Can be a Polars or Pandas dataframe, a Pandas series, a list, or None. | *required* |
| `max_failure_samples` | `int` | Maximum number of rows to include in the returned sample. | `20` |

## `_process_schema_errors(schema_errors)`

Process Pandera schema errors into compact, structured metadata.

Each error is reduced to its essentials -- a one-line message, the reason and check that triggered it, which column/table it came from, and a bounded sample of the actual offending rows -- rather than several overlapping stringified dumps of the same underlying data (as `args`, `data`, and a table-formatted `failure_cases` all tend to be).

## `_validate_datapackage_descriptor(descriptor)`

Validate the descriptor against the Data Package v2 standard; return errors.

Two validations are combined:

- The vendored Data Package v2 JSON Schema. It inlines the Data Resource, Table Schema, and Table Dialect profiles, so it validates every resource, schema, field, and key in the package. This is the authority on the published standard. `frictionless` doesn't enforce it: its own bundled profiles are more permissive (e.g. they accept `"primaryKey": []`).
- `frictionless.Package.metadata_validate`, which also catches problems the JSON Schema can't express. For certain structural errors (e.g. an unrecognised field type) it raises `FrictionlessException` rather than yielding; this wrapper ensures list\[str\] output whether an error occurs or not.

The resources' sources are also checked against the package-level `sources`; see [`_validate_datapackage_sources`](<#pudl.dagster.asset_checks._validate_datapackage_sources>).

## `_validate_datapackage_parquet_columns(descriptor, parquet_path)`

Compare each resource's declared fields to the columns of its Parquet files.

Only the Parquet footers are read, never any data, so this is cheap even for partitioned tables with hundreds of files. Files that don't exist on disk (e.g. resources not materialized in this run) are counted but not treated as errors.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `descriptor` | `dict` | Datapackage descriptor, with a `schema` for each resource. | *required* |
| `parquet_path` | `Path` | Directory that the resource paths are relative to. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `tuple[list[str], dict[str, int]]` | A list of error messages, one for each distinct mismatch in each resource, and a dictionary with the number of Parquet files `checked` and `missing` from disk. |

## `_validate_datapackage_sources(descriptor)`

Check that every resource's sources are listed at the package level.

A resource lists each data source it draws on by short `name` (`ferc1`) and `title`. The full provenance record is written once, in the package-level `sources`, so the name must be found there and the title must agree with it.

## `_validate_datapackage_unit_strings(descriptor)`

Walk descriptor fields and parse each `unit` value; return error strings.

Builds a Pint registry from the `unit_registry` field embedded in `descriptor` and uses it to parse every `unit` value found in resource field schemas. Returns one error string per unparsable unit.

## `_validate_polars_content(asset_value, resource)`

Validate per-column value constraints and primary-key uniqueness.

Returns the combined error list alongside a `{"content_check_seconds": ..., "pk_check_seconds": ...}` timing breakdown, so slow phases are visible in asset-check metadata without needing to reproduce the check locally.

Pandera's Polars backend only runs Check/nullable/unique validation (as opposed to just column presence and dtype validation) when the validation depth is explicitly forced to `SCHEMA_AND_DATA`, and even then it does so by repeatedly collecting the *entire* dataframe passed to it -- once per check. For PUDL's largest tables (hundreds of millions to billions of rows) collecting the full table is not tractable, even though only a handful of columns actually carry constraints worth checking.

Instead, this validates one narrow slice at a time: for each field with an actual constraint, `.select()` just that column before collecting. Columns with no constraints at all are never read. This scales uniformly regardless of table size, since a single narrow column is always small enough to collect, even when the full table is not -- measured at \~1.2GB peak memory total for all four checked columns on our billion-row table. Composite primary-key uniqueness is handled separately -- see `_validate_primary_key_uniqueness`.

Columns that are entirely missing from `asset_value` are skipped here rather than selected: `.select()` on a genuinely absent column raises immediately (a raw `pl.exceptions.ColumnNotFoundError`, not a pandera `SchemaError`), and a missing column is already reported separately by the schema-level check in `pandera_schema_check`.

Composite primary-key uniqueness is handled separately -- see [`Resource.check_primary_key`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.Resource.check_primary_key>).

## `asset_check_from_packages(asset_key, packages, duckdb_asset)`

Create a schema check for an asset from the first package that defines it.

A resource can appear in more than one package, but an asset can only have one check with a given name, so the first package containing the resource wins. Returns `None` if none of the *packages* contains the resource.

## `asset_check_from_schema(asset_key, package, duckdb_asset)`

Create a Dagster asset check based on the resource schema, if defined.

The vast majority of assets will be loaded as Polars LazyFrames directly using the `PudlParquetIOManager` and validated with Pandera's Polars backend, but there are two exceptions to this. The first exception are assets which contain a geometry data type. These assets will all be loaded as geopandas GeoDataFrames and use Pandera's Pandas backend as Polars does not support geometry data types. The second exception are assets produced entirely using DuckDB. These assets return `ParquetData` objects, which are handled by the default io-manager. In this case, the resulting parquet file(s) will be scanned with Polars to produce a LazyFrame, then handled exactly the same as a typical asset.

## `group_mean_continuity_check(df, thresholds, groupby_col, n_outliers_allowed=0)`

Check that certain variables don't vary too much on average between groups.

Groups and sorts the data by `groupby_col`, then takes the mean across each group. Useful for saying something like "the average water usage of cooling systems didn't jump by 10x from 2012-2013."

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | the df with the actual data | *required* |
| `thresholds` | `dict[str, float]` | a mapping from column names to the ratio by which those columns are allowed to fluctuate from one group to the next. | *required* |
| `groupby_col` | `str` | the column by which we will group the data. | *required* |
| `n_outliers_allowed` | `int` | how many data points are allowed to be above the threshold. | `0` |

## `summarize_check_failures(evaluation)`

Return a short human-readable summary of a failed check, or "" if it passed.

Reads the `detailed_errors` metadata that [`_process_schema_errors`](<#pudl.dagster.asset_checks._process_schema_errors>) attaches to a `pandera_schema_check` evaluation, so this only produces a useful summary for that check -- other asset checks that don't populate `detailed_errors` in this shape fall back to a generic failure message.

## `unmapped_ids_check(asset_key, *, blocking=True)`

Return a check that fails if an unmapped FERC1/EIA ID asset has any rows.

Attach to assets from [`pudl.dagster.assets.core.unmapped_ids`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/assets/core/unmapped_ids.html#pudl.dagster.assets.core.unmapped_ids>), which identify FERC1 or EIA plant/utility IDs missing from the manual PUDL ID mapping spreadsheet (see [`pudl.glue.ferc1_eia`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/glue/ferc1_eia.html#pudl.glue.ferc1_eia>)). We expect these assets to always be empty; any rows indicate IDs that need to be added to the mapping spreadsheet.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `asset_key` | `AssetKey \| str` | Key of the unmapped-IDs asset to check. | *required* |
| `blocking` | `bool` | Whether the check is blocking (default `True`). | `True` |

## `valid_datapackage_check(asset_key, *, description, blocking=True)`

Return a Dagster asset check that validates a frictionless datapackage descriptor.

The check reads `$PUDL_OUTPUT/parquet/datapackage.json` from the injected `pudl_paths` Dagster resource at run time and validates it recursively through resources, schemas, and fields against the frictionless spec using `frictionless.Package.metadata_validate`. It also checks that the columns of every Parquet file on disk match the fields declared for its resource, using only the Parquet footer metadata.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `asset_key` | `AssetKey \| str` | Key of the asset that produces the datapackage descriptor. | *required* |
| `description` | `str` | Human-readable description attached to the check in the Dagster UI. | *required* |
| `blocking` | `bool` | Whether the check is blocking (default `True`). | `True` |

## `valid_datapackage_unit_strings_check(asset_key, *, description, blocking=True)`

Return a Dagster asset check that validates unit strings in a datapackage descriptor.

Reads the descriptor from `$PUDL_OUTPUT/parquet/datapackage.json`, builds a Pint unit registry from the `unit_registry` field embedded in the descriptor, and attempts to parse every `unit` field value with that registry. All failures are collected before the check reports so a single run surfaces every bad unit string.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `asset_key` | `AssetKey \| str` | Key of the asset that produces the datapackage descriptor. | *required* |
| `description` | `str` | Human-readable description attached to the check in the Dagster UI. | *required* |
| `blocking` | `bool` | Whether the check is blocking (default `True`). | `True` |
