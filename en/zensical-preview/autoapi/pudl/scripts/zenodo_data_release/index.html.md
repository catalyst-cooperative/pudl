# `pudl.scripts.zenodo_data_release`

Upload a prepared PUDL data release directory to Zenodo.

The PUDL data release process produces a directory of artifacts (zipped Parquet files, SQLite databases, JSON metadata, logs, etc.) that are uploaded to CERN's Zenodo data repository for long-term archival access. Each new versioned release of PUDL is associated with the same original PUDL concept DOI.

This module provides a CLI that handles the process of uploading a new PUDL data release to Zenodo, given a prepared directory of artifacts typically produced by the PUDL builds.

It uses state objects to ensure that Zenodo API calls happen in a valid order. The files to upload are read using `fsspec` and remote files are staged locally one at a time so uploads can be retried, but without using excessive local disk space.

Retries are implemented for all upload requests to recover from transient network issues and Zenodo server flakiness. Zero-byte uploads are prevented.

NOTE: PUDL nightly build outputs are NOT suitable for producing a Zenodo data release unless the Parquet outputs are filtered out with an appropriate ignore\_regex. Double check what files should actually be distributed before running the script.

Run `zenodo_data_release --help` for CLI usage instructions.

## `DATA_RECORD_TITLE = 'Public Utility Data Liberation Project (PUDL) Data Release'`

## `GITHUB_ARCHIVE_CONCEPT_ID = 3404014`

## `PRODUCTION = 'production'`

## `RETRYABLE_STATUS_CODES = {408, 500, 502, 503, 504, 520, 522, 524}`

## `SANDBOX = 'sandbox'`

## `logger = get_logger(__name__)`

## `CompleteDraft`

Bases: `State`

Now that we've uploaded all the data, we can publish.

### `get_html_url()`

A URL for viewing this draft.

### `publish()`

Publish the draft.

## `ContentComplete`

Bases: `State`

Now that we've uploaded all the data, we need to update metadata.

### `update_metadata(version_tag, docs_html_dir, zenodo_json_path)`

Build and set fresh deposition metadata for this release.

- creators & keywords: `.zenodo.json`
- description: the built release notes HTML for `version_tag`, plus a footer of release-specific resource links and a static contact-us section
- license: `pudl.metadata.sources.SOURCES["pudl"]["license_pudl"]`, the authoritative record of what license PUDL's own data outputs are released under (via `get_data_license_id()`)

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `version_tag` | `str` | The PUDL release version tag, e.g. `"v2026.8.0"`. | *required* |
| `docs_html_dir` | `Path` | Path to a built documentation site (i.e. the `site` directory), used to extract this version's release notes. | *required* |
| `zenodo_json_path` | `Path` | Path to the repo's `.zenodo.json`, used for creators and keywords. | *required* |

## `EmptyDraft`

Bases: `State`

We can only sync the directory once we've gotten an empty draft.

### `_sync_local_path(openable_file, staging_dir)`

Ensure the given `fsspec` file exists on the local filesystem.

When `openable_file` already resides on the local filesystem we avoid copying and return its existing path. Remote files are downloaded into `staging_dir` (a shared temporary directory) so the rest of the upload pipeline can treat every artifact as a simple `Path` without caring where it came from.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `openable_file` | `OpenFile` | `fsspec` handle pointing to the source artifact. | *required* |
| `staging_dir` | `Path` | Directory used to cache remote files locally. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `Path` | A `Path` pointing to a readable local copy of `openable_file`. |

### `sync_directory(source_dir, ignore)`

Upload every file in `source_dir` to the draft bucket.

The method enumerates files (not subdirectories) via `fsspec` so the source can live on local disk, GCS, S3, etc. Remote objects are first staged into a temporary directory to ensure uploads always come from local `Path` objects that can be rewound for retries. Regex patterns provided via `ignore` are applied to the full path of each candidate file, allowing us to drop logs, intermediate data, or other nightlies-only artifacts before hitting Zenodo.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `source_dir` | `str` | Directory (local or remote) whose contents will be sent to Zenodo. | *required* |
| `ignore` | `tuple[str]` | Tuple of regex patterns; any path matching one is skipped. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `ContentComplete` | A `ContentComplete` state ready for metadata updates. |

## `InitialDataset`

Bases: `State`

Represent initial dataset state.

At this point, we don't know if there is an existing draft or not - the only thing we can do is try to get a fresh draft.

### `_get_or_create_draft()`

Get the existing draft for this dataset's concept, creating one if needed.

Uses the new API to get or create the draft; `new_record_version` is idempotent, so if a draft already exists (e.g. an in-progress review) it's returned as-is rather than creating another one.

### `get_empty_draft()`

Get an empty draft for this dataset.

Use new API to get any draft, then use legacy API to delete any files in the draft.

### `get_existing_draft()`

Get the existing draft for this dataset, without touching its files.

For updating just the metadata on a draft that already has its data files in place (e.g. fixing up a production draft's metadata before it's reviewed and published) -- skips `get_empty_draft`'s file deletion and the `sync_directory` upload step entirely.

## `State`

Parent class for dataset states.

Provides an abstraction layer that hides Zenodo's data model from the caller.

Subclasses + their limited method definitions provide a way to avoid calling the operations in the wrong order.

### `record_id`

### `zenodo_client`

## `ZenodoClient`

Thin wrapper over Zenodo REST API.

Mostly legacy calls ([https://developers.zenodo.org/](<https://developers.zenodo.org/>)) (archive: [https://web.archive.org/web/20231212025359/https://developers.zenodo.org/](<https://web.archive.org/web/20231212025359/https://developers.zenodo.org/>)) but due to inconsistent behavior of legacy API on sandbox environment, we need some of the unreleased new API endpoints too: [https://inveniordm.docs.cern.ch/reference/rest\_api\_drafts\_records/](<https://inveniordm.docs.cern.ch/reference/rest_api_drafts_records/>)

### `auth_headers = {'Authorization': f'Bearer {token}', 'User-Agent': f"pudl/{version('catalystcoop.pudl')} (https://github.com/catalyst-cooperative/pudl)"}`

### `base_url = 'https://sandbox.zenodo.org/api'`

### `env = env`

### `create_bucket_file(bucket_url, file_path, max_tries=6)`

LEGACY API: Upload a file to a deposition's file bucket.

We prefer this API this over the /deposit/depositions/{id}/files endpoint because it allows for files \>100MB.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `bucket_url` | `AnyHttpUrl` | Upload destination returned by Zenodo for the draft. | *required* |
| `file_path` | `Path` | Local path to the artifact being uploaded. | *required* |
| `max_tries` | `int` | Maximum number of upload attempts before failing. | `6` |

Returns:

| Type | Description |
| --- | --- |
| `Response` | The `requests.Response` from the successful upload attempt. |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If `file_path` is empty. |
| `RequestException` | If all upload attempts fail. |

### `delete_deposition_file(deposition_id, file_id)`

LEGACY API: Delete file from deposition.

Note: file\_id is not always the file name.

### `get_deposition(deposition_id)`

LEGACY API: Get JSON describing a deposition.

Depositions can be published *or* unpublished.

### `get_record(record_id)`

NEW API: Get JSON describing a record.

All records are published records.

### `new_record_version(record_id)`

NEW API: get or create the draft associated with a record ID.

Finds the latest record in the concept that record\_id points to, and makes a new version unless one exists already.

### `publish_deposition(deposition_id)`

LEGACY API: publish deposition.

The publish action isn't safely retriable: if a request times out after Zenodo already processed it server-side, a retried POST to the same `actions/publish` URL 404s, since a deposition that's already published no longer has a pending publish action -- even though the publish itself succeeded. Rather than fail on that specific 404, check whether the deposition is actually already published before giving up.

### `retry_request(*, method, url, max_tries=6, request_timeout=None, data_factory=None, **kwargs)`

Retry calls to `requests.request` with exponential backoff.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `method` |  | HTTP method to use for the request (e.g. `GET`). | *required* |
| `url` |  | Fully-qualified URL to which the request is sent. | *required* |
| `max_tries` | `int` | Maximum number of attempts before surfacing an error. | `6` |
| `request_timeout` | `float \| None` | Optional per-request timeout in seconds. When `None` the timeout grows exponentially (`2**attempt`). | `None` |
| `data_factory` | `Callable[[], IO[bytes]] \| None` | Optional callable that yields a fresh binary stream for each attempt. Useful for uploads that require reopening a file-like object. | `None` |
| `**kwargs` |  | Additional keyword arguments passed through directly to `requests.request`. | `{}` |

Returns:

| Type | Description |
| --- | --- |
| `Response` | The `requests.Response` produced by the successful attempt. |

Raises:

| Type | Description |
| --- | --- |
| `RequestException` | If all attempts fail with a requests error. |
| `OSError` | If reading from disk fails when preparing a payload. |
| `RuntimeError` | If no response object is produced (should be rare). |

### `update_deposition_metadata(deposition_id, metadata)`

LEGACY API: Update deposition metadata.

Replaces the existing metadata completely - so make sure to pass in complete metadata. You cannot update metadata fields one at a time.

## `_LegacyDeposition`

Bases: `BaseModel`

### `conceptrecid`

### `id_ = Field(alias='id')`

### `links`

### `metadata`

### `submitted = False`

## `_LegacyLinks`

Bases: `BaseModel`

### `bucket`

### `html`

## `_LegacyMetadata`

Bases: `BaseModel`

### `access_right`

### `creators`

### `description = ''`

### `keywords = []`

### `language = 'eng'`

### `license = 'cc-by-4.0'`

### `publication_date = ''`

### `related_identifiers = []`

### `title`

### `upload_type = 'dataset'`

### `version = ''`

## `_NewFile`

Bases: `BaseModel`

### `id_ = Field(alias='id')`

## `_NewRecord`

Bases: `BaseModel`

### `doi = ''`

### `files = []`

### `id_ = Field(alias='id')`

## `build_zenodo_release_zulip_message(env, publish, succeeded, record_url)`

Build a markdown Zulip message summarizing a Zenodo release attempt.

Makes the sandbox/production environment and publish/draft mode immediately visible, so a misconfigured run is obvious at a glance, and links to the resulting record when the release succeeded -- the live record if `publish` was requested, otherwise the draft awaiting manual review.

## `get_github_archive_doi_url(zenodo_client)`

Look up the DOI of the latest GitHub-repo Zenodo software archive.

Returns `None` on the sandbox server, since GitHub's Zenodo integration only ever publishes the software archive to production.

## `main(env, source_dir, publish, ignore, metadata_only, pudl_version, docs_html_dir, skip_git_check)`

Publish a new PUDL data release to Zenodo.
