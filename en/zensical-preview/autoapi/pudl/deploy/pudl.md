# `pudl.deploy.pudl`

Distribute PUDL ETL outputs to cloud storage and update git branches.

This module handles distribution of completed ETL builds to public cloud storage (GCS and S3), git branch updates, Zenodo releases, and Cloud Run deployments.

## `ZULIP_API_URL = 'https://catalyst-cooperative.zulipchat.com/api/v1/messages'`

## `ZULIP_BOT_EMAIL = 'build-status-bot@catalyst-cooperative.zulipchat.com'`

## `ZULIP_STREAM = 'pudl-deployments'`

## `ZULIP_TOPIC = 'build-deploy-pudl'`

## `logger = get_logger(__name__)`

## `DeployStage`

Bases: `Enum`

The fixed set of tracked deployment stages.

Members are declared in the order they should appear in the Zulip notification table, and `DeployStage` iteration preserves that order -- so this is the single source of truth for both the valid stage identifiers (used as dict keys and passed to `run_stage`) and their display order, rather than an unconstrained string that's only coincidentally consistent between call sites. `.value` gives the human-readable name shown in messages.

### `DOWNLOAD_BUILD_OUTPUTS = 'Download build outputs'`

### `GCS_TEMPORARY_HOLD = 'GCS Temporary Hold'`

### `PREPARE_OUTPUTS = 'Prepare outputs'`

### `REDEPLOY_EEL_HOLE = 'Redeploy Eel Hole'`

### `RESOLVE_BUILD = 'Resolve build'`

### `TRIGGER_ZENODO_RELEASE = 'Trigger Zenodo Release'`

### `UPDATE_GIT_BRANCH = 'Update Git Branch'`

### `UPLOAD_OUTPUTS = 'Upload outputs'`

## `DeploymentPlan`

Bases: `BaseModel`

Fully resolved, validated deployment behavior for one git tag and environment.

This is the single source of truth both for what a deployment actually does -- every other piece of code (path suffixes, which stages run) derives from a `DeploymentPlan` instead of independently re-deriving the same rules -- and for which `git_tag`/`environment` combinations are valid in the first place.

`deploy_type` is derived from `git_tag` (see `get_deployment_type_from_tag`) rather than accepted as a separate input, so a plan can never be constructed with a `deploy_type` that doesn't match its own `git_tag`.

This intentionally only validates what's knowable from `git_tag` and `environment` alone -- e.g. it does NOT check that a nightly/stable tag is actually reachable from `main`, since that requires a git checkout the deploy container doesn't have (that check lives in the GHA workflow instead).

### `deploy_to_gcs = None`

### `deploy_to_s3 = None`

### `deploy_type`

The deploy type implied by `git_tag`'s shape.

### `environment`

### `gcs_temporary_hold`

Whether this deployment's permanent path should get a GCS temporary hold.

Only a *production* stable release gets a hold, protecting its permanent version-tagged path. A staging deploy of the same tag is just a disposable test output and must remain clearable.

### `git_tag`

### `immutable_suffixes`

Path suffixes that are permanent and must never be cleared before upload.

This is also the only path that's protected by `gcs_temporary_hold`.

### `model_config = ConfigDict(frozen=True)`

### `path_suffixes`

Cloud storage path suffixes this deployment uploads to.

Nightly and branch builds share the same rolling "nightly"/"eel-hole" paths; stable releases get their own permanent version-tagged path plus "stable".

### `redeploy_eel_hole`

Whether this deployment should redeploy Eel Hole.

### `trigger_zenodo_release`

Whether this deployment should trigger a Zenodo release.

### `update_git_branch`

Whether this deployment should fast-forward a git branch to its tag.

### `upload_to_gcs`

Whether this deployment uploads outputs to GCS.

Defaults to `True` for every deploy type -- GCS has no egress fees and is the primary distribution target -- but a build can still explicitly opt out (e.g. an S3-only test).

### `upload_to_s3`

Whether this deployment uploads outputs to S3.

Nightly and stable deploys default to `True`. Branch builds default to `False`: S3 egress costs more than a full ETL run, and the nightly build exercises the real S3 deployment every night anyway. A branch build can still opt in explicitly when that's the thing being tested.

### `zenodo_source_suffix`

The single path suffix Zenodo should pull outputs from.

### `_validate_branch_only_targets_staging()`

### `_validate_has_an_upload_target()`

## `DeploymentType`

Bases: `Enum`

Deployments can be 'nightly', 'branch', or 'stable'.

### `BRANCH = 'branch'`

### `NIGHTLY = 'nightly'`

### `STABLE = 'stable'`

## `ResolvedBuild`

Everything `pudl_deploy`'s `main()` needs after resolving a deployment.

### `build_id`

### `build_path`

### `local_copy_path`

### `local_logfile`

### `plan`

## `StageResult`

Outcome of a single deployment stage, for Zulip stage-table reporting.

### `duration_seconds = 0.0`

### `status = StageStatus.SKIPPED`

## `StageStatus`

Bases: `Enum`

Possible outcomes of a single deployment stage.

### `FAILURE = 'failure'`

### `SKIPPED = 'skipped'`

### `SUCCESS = 'success'`

## `_assert_permanent_paths_are_empty(gcs_fs, s3_fs, path_suffixes, immutable_suffixes)`

Refuse to deploy to a permanent, version-tagged path that already has content.

Rolling paths (nightly/stable/eel-hole) are cleared before every upload, but a permanent path like `gs://pudl.catalyst.coop/v2026.7.0/` deliberately never is -- it's meant to be written exactly once. If it already has content, deploying again would silently mix old and new files instead of cleanly replacing them, which almost always means the same version tag is being deployed a second time. That's an invalid request, so we check and raise up front rather than silently uploading over the top of it.

## `_compress_sqlite_file(sqlite_file)`

Compress a SQLite database into a zip file and remove the original.

Safe to call concurrently across different files -- each call only touches its own independent `ZipFile` and path.

## `_upload_to_path(fs, path, source_dir, clear_first)`

Clear (if requested) and upload all outputs to one destination path.

Safe to call concurrently for different `(fs, path)` combinations -- gcsfs and s3fs are both designed to support concurrent use from multiple threads, and each call here only touches its own independent bucket/path.

## `_write_ferc_metadata(local_path)`

Write the compiled FERC accounts, schedules and their JSON Schemas.

They go next to the raw FERC datapackage descriptors they describe.

## `_zip_parquet_files(parquet_path, output_path)`

Create a zipfile containing parquet files and an associated datapackage JSON file.

`parquet_path` should contain a set of parquet files and exactly one datapackage JSON file that describes those parquet files.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `parquet_path` | `Path` | Path to directory containing parquet files. | *required* |
| `output_path` | `Path` | Path to zipfile that should be created by this function. | *required* |

## `build_deploy_logfile_links(build_id, deploy_logfile_name, batch_job_name)`

Build markdown links for reviewing a deployment's logs and outputs.

Mirrors the "Review PUDL Build Logs" section `pudl_batch.sh` appends to the nightly build's own Zulip notification (see `pudl_logfile_links`).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `build_id` | `str` | The build directory name under gs://builds.catalyst.coop. | *required* |
| `deploy_logfile_name` | `str` | Filename of this deployment's logfile within that build directory. | *required* |
| `batch_job_name` | `str \| None` | Name of the Google Batch job running this deployment, if known -- omitted from the message (rather than producing a broken link) when unset, e.g. when testing outside of an actual Batch job. | *required* |

## `build_deploy_zulip_message(build_id, git_tag, stage_results, total_duration_seconds, deploy_logfile_name, batch_job_name=None)`

Build a markdown Zulip message summarizing deployment stage statuses.

## `check_build_success(build_path)`

Raise error if success file doesn't exist in build directory.

## `clear_deployment_path(fs, path)`

Empty a cloud storage prefix before writing fresh deployment outputs.

Cloud storage (GCS, S3) uses virtual prefixes rather than real directories, so we use `fs.rm(path, recursive=True)` instead of `rmdir()`, which would raise `NotADirectoryError` -- the same pattern used for FERC EQR staging cleanup in `pudl.dagster.assets.deploy.ferceqr`.

## `download_build_outputs(local_path, build_path)`

Download raw ETL build outputs from builds.catalyst.coop to local disk.

Split out from `prepare_outputs_for_distribution` so the network-bound download and the CPU-bound preparation work (zipping, compression) can be timed and reported as separate deploy stages.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `local_path` | `Path` | Path on local filesystem to download outputs into. | *required* |
| `build_path` | `UPath` | Remote path containing raw build outputs. | *required* |

## `format_stage_duration(elapsed_seconds)`

Format a duration in seconds as `HH:MM:SS`.

## `get_build_from_tag(tag)`

Find any builds associated with a git tag and return a GCS path to most recent build.

## `get_deployment_type_from_tag(git_tag)`

Check if tag looks like a 'nightly', 'branch', or 'stable' tag.

## `new_deploy_stage_results()`

Initialize every tracked deploy stage as skipped, in table display order.

## `prepare_outputs_for_distribution(local_path, build_path)`

Prepare already-downloaded ETL outputs for distribution.

Takes raw ETL output structure and produces distribution-ready outputs:

- Moves parquet files from parquet/ subdirectory to root
- Copies the compiled FERC accounts and schedules JSON files to root
- Writes the JSON Schemas that describe those files to root
- Compresses SQLite databases with maximum compression
- Creates parquet archive (no compression, already compressed)
- Removes test databases and temporary directories

In general, we want to know if these files don't exist, so FileNotFoundErrors are OK and we don't need to pre-emptively try to avoid them.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `local_path` | `Path` | Path on local filesystem containing raw outputs downloaded by `download_build_outputs`, which this prepares for distribution in place. | *required* |
| `build_path` | `UPath` | Remote path the raw build outputs came from -- only used here to derive the build ID for the provenance marker file. | *required* |

## `resolve_build(git_tag, environment, deploy_to_gcs=None, deploy_to_s3=None)`

Resolve the deployment plan, locate the build, and set up local logging.

Raises if `git_tag` doesn't look like a nightly/stable/branch tag, if a branch tag is being deployed to production, if no successful build exists for the tag yet, or if both cloud storage upload targets are disabled.

## `run_stage(stage_fn, stage_name, stage_results, *args, fail_hard=True, **kwargs)`

Run a deploy stage, recording its status and duration in `stage_results`.

If `stage_fn` raises and `fail_hard` is True (the default), the exception propagates to the caller after the stage is recorded as failed. Pass `fail_hard=False` for stages that shouldn't block their siblings -- e.g. a failed Zenodo release shouldn't prevent the GCS temporary hold from being attempted -- in which case the failure is logged instead of raised.

Returns whatever `stage_fn` returns (`None` if it failed with `fail_hard=False`), so stages that produce a result -- e.g. `resolve_build` -- can be run through the same tracking/reporting machinery as side-effect-only stages.

## `send_zulip_message(message, api_key)`

Post a message to the pudl-deployments Zulip stream.

## `set_gcs_temporary_hold(gcs_path, billing_project='')`

Set temporary hold on GCS objects to prevent deletion.

Applies a temporary hold to protect versioned release artifacts from accidental deletion or lifecycle policies.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gcs_path` | `str` | GCS path to objects (e.g., "gs://pudl.catalyst.coop/v2025.2.3/"). | *required* |
| `billing_project` | `str` | which project to bill for Requester Pays access to this bucket. If not given, falls back to whatever `storage.Client()` resolves via Application Default Credentials -- the `GOOGLE_CLOUD_ PROJECT`/`GCLOUD_PROJECT` env vars, a service account key file's embedded project, the active `gcloud config set project`, or GCE/ Cloud Run instance metadata, in that order. That's the same resolution the `gcloud` CLI itself uses, so e.g. a local dev shell with a configured `gcloud` project needs no explicit argument. | `''` |

Raises:

| Type | Description |
| --- | --- |
| `RuntimeError` | If no objects are found at `gcs_path` or a post-hold sweep finds objects still missing the hold. |

## `stage_emoji(status)`

Return the Zulip emoji corresponding to a stage status.

## `trigger_zenodo_release(build_ref, deploy_type, source_suffix, token)`

Trigger Zenodo data release GitHub Actions workflow.

Dispatches the zenodo-data-release workflow to create or update a Zenodo deposition with PUDL data outputs.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `build_ref` | `str` | The git reference for the workflow. The reference can be a branch or tag name. | *required* |
| `deploy_type` | `DeploymentType` | Deployment type. | *required* |
| `source_suffix` | `str` | Suffix appended to s3 path (s3://pudl.catalyst.coop) to get path to data outputs which will populate zenodo deposition. | *required* |
| `token` | `str` | the bearer token to authenticate to GitHub. | *required* |

## `update_git_branch(tag, branch, environment, github_token)`

Merge git tag into branch and push to origin.

Performs fast-forward merge of a tag into a branch and pushes the result. This updates the nightly or stable branch to point to the tagged release.

If environment is 'staging', this will try the checkout and merge, but skip the git push.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `tag` | `str` | Git tag to merge (e.g., "nightly-2025-02-05" or "v2025.2.3"). | *required* |
| `branch` | `str` | Target branch to update (e.g., "nightly" or "stable"). | *required* |
| `environment` | `Literal['staging', 'production']` | Deployment environment. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `CalledProcessError` | If git commands fail. |

## `upload_outputs(source_dir, path_suffixes, immutable_suffixes=frozenset(), upload_to_gcs=True, upload_to_s3=True)`

Upload outputs to cloud storage paths.

Uploads all files from source directory to GCS and/or S3 using the provided path suffixes. Each enabled destination gets every suffix uploaded to gs://pudl.catalyst.coop/{suffix}/ and/or s3://pudl.catalyst.coop/{suffix}/. Any existing objects at a suffix are removed first, unless that suffix is listed in `immutable_suffixes` -- a permanent, hold-protected versioned release path is never cleared, and instead must not exist at all yet (see `_assert_permanent_paths_are_empty`).

Each (suffix, destination) pair is uploaded concurrently: GCS and S3 are separate network destinations, and this is I/O-bound work that releases the GIL.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `source_dir` | `Path` | Local directory containing prepared outputs to upload. | *required* |
| `path_suffixes` | `list[str]` | Path suffixes to upload to (e.g., \["nightly", "eel-hole"\]). | *required* |
| `immutable_suffixes` | `frozenset[str]` | Path suffixes that should never be cleared before upload (e.g. a permanent stable-version path like "v2026.7.0"). It's an error for one of these paths to already exist. | `frozenset()` |
| `upload_to_gcs` | `bool` | Whether to upload to GCS. | `True` |
| `upload_to_s3` | `bool` | Whether to upload to S3. Branch builds skip S3 by default because its egress fees are large and the nightly build tests it anyway. | `True` |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If neither `upload_to_gcs` nor `upload_to_s3` is enabled. |
| `RuntimeError` | If a permanent, immutable path already has content. |
