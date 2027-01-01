# `pudl.dagster.assets.core.datapackage`

Dagster asset that generates the PUDL frictionless datapackage descriptor.

The descriptor is written to `$PUDL_OUTPUT/parquet/datapackage.json`, which is the canonical frictionless datapackage filename. It is enriched with per-resource file statistics (bytes, SHA-256 hash), runtime provenance fields (UUID `id`, `git_sha`, `git_tags`), per-source Zenodo DOIs, and links to the PUDL documentation page for each data source.

## `HASH_MAX_WORKERS = min(32, os.process_cpu_count() or 1)`

Default number of threads used to hash parquet files concurrently.

Based on the CPUs this process is allowed to use ([`os.process_cpu_count`](<https://docs.python.org/3/library/os.html#os.process_cpu_count>)), which respects CPU affinity, unlike the total number of CPUs on the machine. It does not account for CPU time quotas such as those set by `docker run --cpus`.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `FileStats`

Bases: `TypedDict`

Descriptor fields computed for one parquet file.

### `bytes`

### `hash`

## `_PendingResource`

A resource whose file stats must be computed from parquet files on disk.

### `descriptor`

### `files`

The files on disk that need to be hashed.

### `found`

`(relative path, file)` for each declared path that exists on disk.

### `paths`

Every path the descriptor declares, present on disk or not.

## `_apply_dagster_stats(descriptor, dag_metadata)`

Copy file stats recorded by Dagster into single-file resource descriptors.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `descriptor` | `dict` | Datapackage descriptor, modified in place. | *required* |
| `dag_metadata` | `dict[str, dict]` | Per-resource `bytes`/`hash` recorded by Dagster. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `set[str]` | The names of the resources that were enriched. |

## `_apply_stats(resource, stats)`

Write file stats from *stats* into the resource descriptor in place.

## `_collect_dagster_file_metadata(instance, parquet_asset_keys)`

Return per-resource file stats recorded in the Dagster event log.

Each parquet IO manager stores `bytes` and `sha256` as output metadata at materialisation time. This function aggregates those records into a dict keyed by the asset-key path tail (which equals the resource/table name). Resources that have no event-log entry are excluded from the result.

## `_collect_git_provenance()`

Return a dict with `git_sha` and optionally `git_tags` for HEAD.

Both fields are omitted silently when the git commands fail (e.g. in environments without git or outside a git repository).

## `_docs_version_slug(version=None)`

Return the documentation version slug for a PUDL version string.

All non-release versions should have a .devN suffix (e.g. `v2026.5.1.dev6`) in which case we point at the nightly docs. Otherwise we check that the version matches our basic version pattern and if so we point at the versioned docs.

`0.0.0` is a special case which means no version could be obtained via hatch-vcs and is treated as a dev version.

## `_enrich_resources(descriptor, dag_metadata, parquet_path, max_workers=HASH_MAX_WORKERS)`

Add file stats to each resource descriptor; return enriched count.

Single-file resources get `bytes` and `hash` directly. Stats come from Dagster metadata (recorded by the IO managers at materialisation time) when available, and are otherwise computed from the file on disk.

A multi-file (partitioned) resource cannot be described by one `bytes`/`hash` pair, so it gets a `parts` list carrying `path`, `bytes` and `hash` per partition, plus `bytes` totalled across them. Dagster metadata is never used for these: the event log holds one materialisation per partition, and keying those by asset name would describe a single partition as the whole table.

A partitioned resource with only some of its files on disk is enriched from the files that are present, and a warning is logged: its `parts` and `bytes` total describe only those files. A resource with none of its files on disk is left unenriched.

Hashing dominates the runtime for large partitioned outputs, so every file that needs stats, across all resources, is hashed concurrently.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `descriptor` | `dict` | Datapackage descriptor, modified in place. | *required* |
| `dag_metadata` | `dict[str, dict]` | Per-resource `bytes`/`hash` recorded by Dagster. | *required* |
| `parquet_path` | `Path` | Directory holding the parquet files. | *required* |
| `max_workers` | `int` | Maximum number of files hashed concurrently. | `HASH_MAX_WORKERS` |

## `_enrich_sources(descriptor, zenodo_dois, version_slug)`

Inject Zenodo DOIs and PUDL docs URLs into each source entry in-place.

A `doi` field (resolvable `https://doi.org/…` URL) is added for every source whose short name is registered in *zenodo\_dois*. A `documentation` field pointing to the PUDL documentation page is added for every source in [`pudl.docs.data_sources.INCLUDED_SOURCES`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/docs/data_sources.html#pudl.docs.data_sources.INCLUDED_SOURCES>), which is the list of sources that have a generated page under `data_sources/`.

## `_file_stats(parquet_file)`

Return the `bytes` and `hash` descriptor fields for one parquet file.

## `_find_pending_resources(descriptor, parquet_path, skip)`

Find the parquet files on disk that need stats computed for each resource.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `descriptor` | `dict` | Datapackage descriptor. | *required* |
| `parquet_path` | `Path` | Directory holding the parquet files. | *required* |
| `skip` | `set[str]` | Names of resources that already have stats, which are left out. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `list[_PendingResource]` | The resources with at least one file on disk. Resources with no files on disk are not included. |

## `_hash_files(files, max_workers)`

Return stats for every file, hashing up to *max\_workers* files concurrently.

`hashlib` releases the GIL while digesting large buffers, so threads scale with the available cores.

## `_resource_paths(resource_descriptor)`

Return every parquet path a resource descriptor points at, in order.

A single-file resource carries a string `path`. A partitioned resource keeps its first partition in `path` and the remainder in `extrapaths`.

## `_summarize_resources(descriptor)`

Summarize each enriched resource's fields, files, and size for asset metadata.

Resources without file stats (not materialized in this run) are reported with zero files and bytes, so they stand out in the Dagster UI.

## `build_datapackage_asset(package, parquet_asset_keys, asset_name, group_name='core_pudl', partitioned=False)`

Return a Dagster asset that writes `datapackage.json` for PUDL parquet outputs.

The asset depends on every asset in *parquet\_asset\_keys* so Dagster will only run it once all parquet outputs for the current job are materialised.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `package` | `Package` | Frictionless datapackage to enhance and return. | *required* |
| `parquet_asset_keys` | `Sequence[AssetKey]` | Keys of all assets that write parquet files and should be described in the datapackage. | *required* |
| `asset_name` | `str` | Name of the generated Dagster asset. | *required* |
| `group_name` | `str` | Dagster asset group the generated asset belongs to. | `'core_pudl'` |
| `partitioned` | `bool` | Whether the upstream parquet assets are partitioned. When `True`, each dependency uses a [`dagster.AllPartitionMapping`](<https://docs.dagster.io/api/dagster/partitions/#dagster.AllPartitionMapping>) so the descriptor is only written once all partitions of every upstream asset have been materialised. | `False` |
