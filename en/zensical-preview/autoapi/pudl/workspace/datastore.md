# `pudl.workspace.datastore`

Datastore manages file retrieval for PUDL datasets.

## `ZenodoDoi = Annotated[str, StringConstraints(strict=True, min_length=16, pattern='(10\\.5072|10\\.5281)/zenodo.([\\d]+)')]`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `ChecksumMismatchError`

Bases: `ValueError`

Resource checksum (md5) does not match.

## `DatapackageDescriptor`

A simple wrapper providing access to datapackage.json contents.

### `datapackage_json = datapackage_json`

### `dataset = dataset`

### `doi = doi`

### `_get_resource_metadata(name)`

### `_match_from_partition(parts, k, v)`

### `_matches(res, **filters)`

### `_validate_datapackage(datapackage_json)`

Checks the correctness of datapackage.json metadata.

Throws ValueError if invalid.

### `get_checksum(name)`

Return the expected md5 checksum of the named resource.

Raises:

| Type | Description |
| --- | --- |
| `KeyError` | if the datapackage has no resource with this name. |

### `get_download_size()`

Returns the total download size of all the resources in MB.

### `get_json_string()`

Exports the underlying json as normalized (sorted, indented) json string.

### `get_partition_filters(**filters)`

Returns list of all known partition mappings.

This can be used to iterate over all resources as the mappings can be directly used as filters and should map to unique resource.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `filters` | `Any` | additional constraints for selecting relevant partitions. | `{}` |

### `get_partitions(name=None)`

Return mapping of known partition keys to their allowed known values.

### `get_resource_path(name)`

Returns zenodo url that holds contents of given named resource.

### `get_resources(name=None, **filters)`

Returns series of PudlResourceKey identifiers for matching resources.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `name` | `str \| None` | if specified, find resource(s) with this name. | `None` |
| `filters` | `dict` | if specified, find resource(s) matching these key=value constraints. The constraints are matched against the 'parts' field of the resource entry in the datapackage.json. | `{}` |

### `validate_checksum(name, content)`

Verify that in-memory content matches the checksum of a named resource.

Raises:

| Type | Description |
| --- | --- |
| `ChecksumMismatchError` | if the content does not match the expected checksum. |

### `validate_file_checksum(name, path)`

Verify that a file on disk matches the checksum for a named resource.

Hashes the file incrementally instead of reading it into memory, so it can be used on resources too large to buffer like the multi-gigabyte quarterly FERC EQR archives, which are streamed to local disk before being opened.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `name` | `str` | name of the resource as it appears in this datapackage descriptor. | *required* |
| `path` | `str \| Path` | local path to the file whose contents should be checked. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `ChecksumMismatchError` | if the digest does not match the expected checksum. |

## `Datastore`

Handle connections and downloading of Zenodo Source archives.

### `_cache = resource_cache.LayeredCache()`

### `_datapackage_descriptors = {}`

### `_zenodo_fetcher = ZenodoFetcher(zenodo_dois=zenodo_dois, timeout=timeout)`

### `temporary_extraction_dir = TemporaryDirectory()`

### `zenodo_dois`

Expose the DOI settings used by this datastore instance.

### `get_datapackage_descriptor(dataset)`

Fetch datapackage descriptor for dataset either from cache or Zenodo.

### `get_doi(dataset)`

Return the configured DOI for a dataset.

### `get_known_datasets()`

Returns list of supported datasets.

### `get_resources(dataset, filters=None, *, cached_only=False, skip_optimally_cached=False)`

Return content of the matching resources.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `dataset` | `str` | name of the dataset to query. | *required* |
| `filters` | `Mapping[str, Any] \| None` | only return resources that match the key-value mapping in their metadata\["parts"\]. | `None` |
| `cached_only` | `bool` | if True, only retrieve resources that are present in the cache. | `False` |
| `skip_optimally_cached` | `bool` | if True, only retrieve resources that are not optimally cached. This triggers attempt to optimally cache these resources. | `False` |

Yields:

| Type | Description |
| --- | --- |
| `tuple[PudlResourceKey, bytes]` | (PudlResourceKey, io.BytesIO) holding content for each matching resource |

### `get_unique_resource(dataset, **filters)`

Returns content of a resource assuming there is exactly one that matches.

### `get_zipfile_file_names(zip_file)`

Given a zipfile, return a list of the file names in it.

### `get_zipfile_resource(dataset, **filters)`

Retrieves unique resource and opens it as a ZipFile.

### `remove_from_cache(res)`

Remove given resource from the associated cache.

## `ZenodoDoiSettings`

Bases: `BaseSettings`

Digital Object Identifiers pointing to currently used Zenodo archives.

### `censusdp1tract`

### `censuspep`

### `eia176`

### `eia191`

### `eia757a`

### `eia860`

### `eia860m`

### `eia861`

### `eia923`

### `eia930`

### `eiaaeo`

### `eiaapi`

### `epacamd_eia`

### `epacems`

### `epamats`

### `ferc1`

### `ferc2`

### `ferc6`

### `ferc60`

### `ferc714`

### `ferccid`

### `ferceqr`

### `gridpathratoolkit`

### `model_config = SettingsConfigDict(env_prefix='pudl_zenodo_doi_', env_file='.env', extra='ignore')`

### `nrelatb`

### `phmsagas`

### `rus12`

### `rus7`

### `sec10k`

### `vcerare`

### `from_yaml(path)`

Create a ZenodoDoiSettings instance from a YAML file path.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `path` | `str \| Path` | Path to a YAML file. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `ZenodoDoiSettings` | A ZenodoDoiSettings object with DOIs loaded from the YAML file. |

### `get_doi(dataset)`

Look up configured DOI by dataset.

Throws a KeyError if dataset not configured.

## `ZenodoFetcher`

API for fetching datapackage descriptors and resource contents from zenodo.

### `_descriptor_cache = {}`

### `http = requests.Session()`

### `timeout = timeout`

### `zenodo_dois`

### `_fetch_from_url(url)`

### `_get_url(doi)`

Construct a Zenodo depsition URL based on its Zenodo DOI.

### `get_descriptor(dataset)`

Returns class:`DatapackageDescriptor` for given dataset.

### `get_doi(dataset)`

Returns DOI for given dataset.

### `get_known_datasets()`

Returns list of supported datasets.

### `get_resource(res)`

Given resource key, retrieve contents of the file from zenodo.

## `fetch_resources(dstore, datasets, partition, cloud_cache_path, bypass_local_cache)`

Retrieve all matching resources and store them in the cache.

## `get_zenodo_dois_path()`

Return the canonical packaged Zenodo DOI settings path.

## `validate_cache(dstore, datasets, partition)`

Validate elements in the datastore cache.

Delete invalid entries from cache.
