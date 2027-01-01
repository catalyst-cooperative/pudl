# `pudl.dagster.assets.deploy.ferceqr`

Define deployment helper assets for publishing FERC EQR outputs.

These assets run during batch builds to publish transformed FERC EQR outputs, notify Zulip of success or failure, and create status files that tell the batch job when deployment handling is complete.

## `DAGSTER_BACKFILL_TAG = 'dagster/backfill'`

## `DEPLOYED_DATAPACKAGE_FILENAME = 'datapackage.json'`

## ``EEL_HOLE_NOTIFICATION_LINES = {'TRIGGERED': ':check: Eel Hole redeployment triggered', 'NO_TOKEN': ':warning: Eel Hole redeployment skipped: `PUDL_BOT_PAT` is unset', 'FAILED': ':warning: Eel Hole redeployment failed; redeploy it manually (see the build log)'}``

## `EelHoleOutcome = Literal['TRIGGERED', 'NOT_PRODUCTION', 'NO_TOKEN', 'FAILED']`

## `FERCEQR_DATAPACKAGE_ASSET_KEY = dg.AssetKey('ferceqr_datapackage')`

## `FERCEQR_DBT_SOURCE = 'ferceqr'`

## `FERCEQR_SOURCE_PARTITIONS_TAG = 'ferceqr/source_partitions'`

## `FERCEQR_SOURCE_RUN_ID_TAG = 'ferceqr/source_run_id'`

## `FERCEQR_TRANSFORM_ASSETS = ['core_ferceqr__contracts', 'core_ferceqr__transactions', 'core_ferceqr__quarterly_identity', 'core_ferceqr__quarterly_index_pub']`

## `PREVIOUS_DIRNAME = '._ferceqr_previous'`

## `STAGING_DATA_SUBDIR = 'data'`

## `STAGING_META_SUBDIR = 'meta'`

## `StepStatusTable = dict[str, dict[str, str]]`

## `_PRODUCTION_TARGET_RE = re.compile('^(gs|s3)://pudl\\.catalyst\\.coop/ferceqr(/.*)?$')`

## `logger = get_logger(__name__)`

## `ValidationStage`

Bases: `NamedTuple`

The [`BuildResult`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/validate/dbt.html#pudl.validate.dbt.BuildResult>) of one named dbt validation stage.

### `name`

### `result`

## `_DeploymentTarget`

One resolved deployment destination plus the scratch prefixes beside it.

`final`/`staging`/`previous` are `UPath` objects on local disk or cloud storage (`gs://…`, `s3://…`).

### `build_id`

### `final`

### `previous`

Prefix holding snapshot of previous version.

### `staging`

Per-build scratch prefix holding everything staged for this build.

### `staging_data`

Prefix holding staged Parquet files, one subdirectory per table.

### `staging_meta`

Prefix holding the staged datapackage JSON.

## `_clear_status_files(pudl_paths)`

Remove any stale FERC EQR status files from the output directory.

## `_compute_deploy_duration(context)`

Return elapsed time since the current run started, or None on failure.

## `_copy_tree(src, dst, executor)`

Copy every object under *src* to the same relative path under *dst*.

Existing objects under *dst* are overwritten and others are left alone. Files are copied one by one, since fsspec would nest a directory copied onto an existing directory. On S3 this is one batch of server-side copies through boto3; elsewhere each file is copied by fsspec in the thread pool.

## `_datapackage_path(context)`

Return the descriptor path recorded by the `ferceqr_datapackage` asset.

The descriptor is written by the datapackage asset, which records its output location in materialization metadata under `path`. Reading it back from the event log keeps a single source of truth for where the file lives.

## `_deploy_source_partitions(context)`

Read the built partitions from run tags, empty when invoked outside a run.

Deploying only the *specific* partitions this build produced avoids sweeping up unrelated data left lying around, especially on local runs.

## `_deployment_metadata(context, *, outcome, source_partitions, validation_stages, datapackage_path, targets, table_files=None, deploy_seconds=None, eel_hole=None)`

Collect Dagster metadata describing what a deployment run did.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `context` | `AssetExecutionContext` | Execution context, used to look up the run tags. | *required* |
| `outcome` | `Literal['DEPLOYED', 'SKIPPED']` | Whether data was published, or the build succeeded but no targets were configured. | *required* |
| `source_partitions` | `list[str]` | The quarters built by the backfill being deployed. | *required* |
| `validation_stages` | `list[ValidationStage]` | Results of the dbt validation run before deployment. | *required* |
| `datapackage_path` | `Path` | Local path of the datapackage descriptor. | *required* |
| `targets` | `list[_DeploymentTarget]` | The destinations data was published to. Empty when skipped. | *required* |
| `table_files` | `dict[str, list[Path]] \| None` | Local Parquet files published for each table, if any. | `None` |
| `deploy_seconds` | `float \| None` | Wall time of the staging and promotion, if it happened. | `None` |
| `eel_hole` | `EelHoleOutcome \| None` | Outcome of the Eel Hole redeployment, if one was attempted. | `None` |

## `_deployment_targets(resolved_targets)`

Turn resolved deployment UPaths into [`_DeploymentTarget`](<#pudl.dagster.assets.deploy.ferceqr._DeploymentTarget>) records.

The staging and previous-build prefixes are siblings of the final target so their key namespaces never overlap it. The staging suffix ties the scratch prefix to a single build (BUILD\_ID), with a random fallback for local runs.

## `_expected_object_sizes(table_files, datapackage_path)`

Return `{staging_relative_path: size_bytes}` for everything to be uploaded.

## `_gather_step_statuses(context, source_run_id)`

Collect step statuses and total elapsed time across all source runs.

The elapsed time is computed from the earliest `start_time` to the latest `end_time` across all source runs (backfill or single). Returns `(statuses, formatted_duration)`.

## `_is_production_target(target)`

Whether a deployment target is a production FERC EQR location.

## `_is_s3(path)`

Whether *path* lives on S3, where bulk transfers bypass fsspec.

## `_make_local_parents(paths)`

Create parent directories for local *paths*; object stores need none.

## `_markdown_logfile_list(build_id)`

Return pointer to logs to send in Zulip message.

## `_markdown_step_status_table(asset_partition_statuses, partitions)`

Format terminal step statuses as an asset-by-partition Markdown table.

## `_markdown_validation_results(stages)`

Summarize dbt validation stage outcomes as a Markdown table.

Only the high-level pass/fail status of each stage is reported; failure contexts are written to the build log, which the notification links to.

## `_notify_ferceqr_outcome(context, zulip, outcome, validation_stages=None, eel_hole=None)`

Send a deployment outcome notification, never raising on failure.

## `_parse_step_key(step_key, source_partition)`

Extract asset and partition from a step key like `asset_name[partition]`.

FERC EQR transform steps always follow the `asset_name[partition]` format, so the regex match is expected to succeed for all relevant steps. The fallback path is a safety net for unexpected non-bracketed step keys (e.g. system steps). In that case, the raw step key is used as the asset label so the status table remains comprehensible, and `source_partition or "UNKNOWN"` avoids `None` as a dict key.

## `_promote_target(target, executor)`

Snapshot the live tree, then merge staging into it and drop the staging dir.

Promotion is a merge: staged files overwrite live files of the same name and everything else already under the final prefix is left alone, so a build that covers only some partitions updates just those. Nothing is ever deleted from the live prefix; stale files must be removed by hand.

The datapackage JSON is promoted after the Parquet data so it never briefly references files that have not landed yet.

## `_redeploy_eel_hole_if_production(targets)`

Redeploy the production Eel Hole after publishing to production targets.

Only deployments that wrote to a production target change the data Eel Hole serves, so test and development builds are skipped. The data is already published by this point, so failures here are logged rather than raised.

Returns:

| Type | Description |
| --- | --- |
| `EelHoleOutcome` | What happened: `TRIGGERED` if the redeployment workflow was dispatched, `NOT_PRODUCTION` if no target was a production target, `NO_TOKEN` if `PUDL_BOT_PAT` was unset, or `FAILED` if the dispatch raised. |

## `_relative_objects(root)`

Map each object's path relative to *root* to its size in bytes.

Empty if nothing exists under *root*. The filesystem's listing cache is dropped first, since S3 transfers go through boto3 and would otherwise leave it stale.

## `_remove_all_staging(targets)`

Best-effort removal of every target's staging prefix after a failure.

## `_run_ferceqr_validation()`

Run the dbt data validations for the FERC EQR tables.

Selects every dbt node downstream of the FERC EQR source. Mirrors the pytest validation in `tests/validate/data_test.py`.

## `_source_backfill_id(context, source_run_id)`

Return the backfill ID of the run being deployed, if it can be determined.

The deployment run is launched by a sensor and doesn't carry the backfill tag itself, so it's read from the source run that triggered the deployment.

## `_source_parquet_files(source_partitions)`

Map each transform asset to its local Parquet files for *source\_partitions*.

Raises [`FileNotFoundError`](<https://docs.python.org/3/builtins/exceptions.html#FileNotFoundError>) if any expected partition file is missing so an incomplete build never gets partially deployed.

## `_stage_target(target, table_files, datapackage_path, executor)`

Upload all outputs to *target*'s staging prefix and verify they arrived.

Raises [`RuntimeError`](<https://docs.python.org/3/builtins/exceptions.html#RuntimeError>) if the staged object set does not exactly match the local outputs by name and byte size. The final target is untouched.

## `_validate_partitions(raw)`

Validate and parse the source partitions JSON from run tags.

Also verifies that each partition is one of the allowed working partitions defined for the `ferceqr` data source in `pudl.metadata.sources`.

## `_verify_staged(target, expected)`

Raise [`RuntimeError`](<https://docs.python.org/3/builtins/exceptions.html#RuntimeError>) unless staging holds exactly the *expected* objects.

The failure that matters is a transfer that died partway, so names and byte sizes are compared; bit-level integrity is enforced by the transfer clients.

## `_wait(futures)`

Block until every future finishes, raising the first failure.

## `_write_status_file(status, pudl_paths)`

Notify build script that job is complete by creating a status file.

Flush logging handlers before writing the sentinel. The bash script that launched the Dagster daemon uses `inotifywait` to watch for this sentinel and runs `killall dagster-daemon` as soon as it appears. Any buffered log output written before the sentinel but not yet flushed will be lost when the daemon process is killed, making errors invisible in the log.

## `build_ferceqr_notification(context, outcome, validation_stages=None, eel_hole=None)`

Build a Markdown notification string for FERC EQR deployment outcomes.

Extracts all relevant information (source partitions, run ID, duration, step statuses, distribution paths, build ID) from the Dagster execution context and returns a formatted Markdown message ready for Zulip. `eel_hole` is the outcome of the Eel Hole redeployment, if one was attempted.

## `deploy_ferceqr(context)`

Publish EQR outputs to configured deployment targets.

Each target is handled with a staging-then-promote pattern. S3 targets move bytes through [`pudl.deploy.s3_transfer`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/deploy/s3_transfer.html#pudl.deploy.s3_transfer>) (much faster than `s3fs`); all other targets, and all listing and deletion, use `fsspec`:

1. Upload every built Parquet file and the datapackage JSON into a per-build `._staging_{BUILD_ID}` prefix beside the target.
2. Verify the staged object set matches the local outputs by name and size.
3. Copy the current live tree into `._ferceqr_previous` for rollback.
4. Server-side merge staging into the final prefix (data first, datapackage last) and delete the staging prefix. Staged files overwrite live files of the same name; other live files are left in place.

A failure in steps 1-2 leaves the target untouched. A failure in steps 3-4 may leave the target with a mix of old and new files; `._ferceqr_previous` holds the prior build for a manual rollback. Targets are processed concurrently.

## `deployment_status_asset(*, deps=None)`

Create a custom decorator for deployment handler assets.

This allows us to gracefully handle errors if the deployment assets fail for any reason. When these assets fail, sometimes the logs don't show up in the batch job appropriately, and the status file never gets created, so the job keeps running until it eventually times out.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `deps` | `Sequence[AssetKey] \| None` | Asset keys the generated asset depends on. Primarily to guarantee that the success asset will only run after the datapackage asset has run. | `None` |

## `handle_ferceqr_failure(context)`

Send notification if the FERC EQR build failed.
