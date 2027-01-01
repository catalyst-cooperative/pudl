# `pudl.dagster.resources`

Dagster resources for PUDL.

This module defines the configurable resources that PUDL assets depend on at runtime, such as data configuration, datastore access, and other run-scoped helpers, along with the default resource mapping used by the assembled code location. Add [`dagster.ConfigurableResource`](<https://docs.dagster.io/api/dagster/resources/#dagster.ConfigurableResource>) classes and configured singleton instances here when they provide external services or shared runtime context to assets and jobs. Keep asset logic out of this module; it should focus on dependency injection and default resource wiring.

For the underlying Dagster concept, see [https://docs.dagster.io/guides/build/external-resources](<https://docs.dagster.io/guides/build/external-resources>)

## `DEFAULT_FERCEQR_DEPLOYMENT_CONFIG_PATH = PUDL_SETTINGS_PATH / 'ferceqr_deployment_targets.yml'`

## `FERCEQR_ALLOW_DOWNLOADS_ENV_VAR = 'PUDL_FERCEQR_ALLOW_DOWNLOADS'`

Environment variable opting a run in to downloading raw FERC EQR archives.

## `datastore_resource = DatastoreResource(zenodo_dois=zenodo_doi_settings_resource, pudl_paths=pudl_paths_resource)`

## `default_resources = {'datastore': datastore_resource, 'global_data_config': global_data_config_resource, 'pudl_paths': pudl_paths_resource, 'ferceqr_archive': ferceqr_archive, 'runtime_settings': ferc_xbrl_runtime_settings, 'zenodo_dois': zenodo_doi_settings_resource, 'ferceqr_deployment_targets': ferceqr_deployment_targets, 'zulip_notification': zulip_notification_resource}`

## `ferc_xbrl_runtime_settings = FercXbrlRuntimeSettings()`

## `ferceqr_archive = FercEqrArchiveResource(datastore=datastore_resource)`

## `ferceqr_deployment_targets = FercEqrDeploymentResource()`

## `global_data_config_resource = GlobalDataConfigResource.configure_at_launch()`

## `logger = logging_helpers.get_logger(__name__)`

## `pudl_paths_resource = PudlPathsResource.configure_at_launch()`

## `zenodo_doi_settings_resource = ZenodoDoiSettingsResource()`

## `zulip_notification_resource = ZulipNotificationResource()`

## `DatastoreResource`

Bases: `ConfigurableResource`

Dagster resource to interact with Zenodo archives.

### `cloud_cache_path = 's3://pudl.catalyst.coop/zenodo'`

### `pudl_paths`

### `use_local_cache = True`

### `zenodo_dois`

### `create_resource(context)`

Create a configured datastore runtime object.

## `FercEqrArchiveResource`

Bases: `ConfigurableResource`

Configure which archived FERC EQR filings are available for extraction.

The default value of `path` points to the published archive of FERC EQR filings on GCS which is what we use in production. For testing or development, this can be overridden to point to a local path with a subset of the archive.

FERC EQR is far too large to archive on Zenodo, so only the Frictionless metadata -- including a per-quarter md5 checksum -- is archived there. Each downloaded quarterly archive is verified against that metadata, giving EQR the same integrity guarantee that Zenodo-hosted datasets get from [`Datastore.get_resources`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/workspace/datastore.html#pudl.workspace.datastore.Datastore.get_resources>). Only the hash is checked, not where they came from: developers routinely point `path` at a local cache of archives pulled from GCS, which is fine as long as the contents match.

Downloading from remote storage is gated behind the [`FERCEQR_ALLOW_DOWNLOADS_ENV_VAR`](<#pudl.dagster.resources.FERCEQR_ALLOW_DOWNLOADS_ENV_VAR>) environment variable. Extracting every quarter transfers \~100GB and this resource caches nothing between runs, so opting in has to be deliberate. The variable is read each time an archive is opened, so the gate applies on every launch path. It must be set in the environment hosting the Dagster code server, since run workers inherit their environment from it -- exporting it partway through a `dg dev` session has no effect until the code server reloads.

### `allow_downloads`

Whether this run may download raw FERC EQR archives from remote storage.

### `datastore`

### `path = dg.EnvVar('PUDL_FERCEQR_ARCHIVE_PATH')`

### `upath`

Return UPath pointing to archive base path.

### `open_quarter_archive(year_quarter)`

Download CSV to a temporary directory to avoid reading into memory.

## `FercEqrDeploymentResource`

Bases: `ConfigurableResource`

One or more deployment destinations for FERC EQR outputs.

Deployment targets can be provided directly as structured config or loaded from a YAML file. Direct `deployment_targets` take precedence. When neither explicit targets nor a deployment config path are provided, deployment is skipped.

### `deployment_config_path = None`

### `deployment_targets = []`

### `configured_targets()`

Return deployment-target config with explicit overrides taking precedence.

### `from_yaml(deployment_config_path)`

Create a FERC EQR deployment resource from a YAML config file.

### `resolved_targets()`

Return the list of `UPath` deployment destinations.

Each configured target is converted to a `UPath` using its provided `storage_options`.

## `FercEqrDeploymentTargetConfig`

Bases: `Config`

A single deployment destination for FERC EQR outputs.

`path` is a UPath-compatible string: an absolute local directory path, `file://` URI, `gs://` URI, or `s3://` URI. `storage_options` is unpacked as `**kwargs` when constructing the `UPath`, allowing per-target fsspec settings such as `requester_pays=True` for requester-pays GCS buckets.

### `append_build_id = False`

### `path`

### `storage_options = {}`

### `validate_path(value)`

Validate deployment targets as remote URLs or local directories.

## `FercXbrlRuntimeSettings`

Bases: `ConfigurableResource`

Encodes runtime settings for the ferc\_to\_sqlite graphs.

### `xbrl_batch_size = 50`

### `xbrl_loglevel = 'INFO'`

### `xbrl_num_workers = None`

## `GlobalDataConfigResource`

Bases: `ConfigurableResource`

Load validated PUDL data configuration from a shared ETL YAML file.

### `global_data_config_path = str(PUDL_SETTINGS_PATH / 'etl_full.yml')`

### `create_resource(context)`

Create runtime data configuration from the configured YAML file.

## `PudlPathsResource`

Bases: `ConfigurableResource`

Load the input/output paths used by Dagster-managed PUDL runs.

Explicit Dagster resource config takes precedence. Any unset field falls back to the current process environment so `dg` runs, local `.env` files, test fixtures, and container-provided environment variables all share a single typed entry point.

### `pudl_input = dg.EnvVar('PUDL_INPUT')`

### `pudl_output = dg.EnvVar('PUDL_OUTPUT')`

### `create_resource(context)`

Create validated runtime path settings for the current Dagster run.

## `ZenodoDoiSettingsResource`

Bases: `ConfigurableResource`

Load the canonical Zenodo DOI settings for Dagster-managed runs.

Two configuration paths are supported:

- **Inline defaults** (`zenodo_dois_path=None`): uses the canonical Zenodo DOIs that are hardcoded as defaults in [`ZenodoDoiSettings`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/workspace/datastore.html#pudl.workspace.datastore.ZenodoDoiSettings>). This is the normal production path — no extra config file is needed.
- **Path override** (`zenodo_dois_path="..."`): loads DOIs from an external YAML file, allowing deployments or tests to substitute different DOIs without modifying the source code.

### `zenodo_dois_path = None`

### `create_resource(context)`

Create runtime DOI settings, optionally from an override YAML file.

## `ZulipNotificationResource`

Bases: `ConfigurableResource`

Send notifications to Zulip streams via the Zulip API.

### `api_key = dg.EnvVar('ZULIP_API_KEY')`

### `base_url = 'https://catalyst-cooperative.zulipchat.com'`

### `bot_email = 'build-status-bot@catalyst-cooperative.zulipchat.com'`

### `timeout_seconds = 30`

### `send_stream_message(*, stream, topic, content, file_path=None)`

Send a message to a Zulip stream topic and return the API response.

Optionally upload a file and attach a download link to the message content.

Sends are best-effort: all failures are logged as warnings and returned in the result dict so callers can inspect them, but no exception is raised. This ensures a notification hiccup never crashes an asset.
