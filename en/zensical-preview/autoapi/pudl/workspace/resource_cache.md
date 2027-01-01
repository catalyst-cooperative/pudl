# `pudl.workspace.resource_cache`

Implementations of datastore resource caches.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `AbstractCache`

Bases: `ABC`

Defines interaface for the generic resource caching layer.

### `_read_only = read_only`

### `add(resource, content)`

Adds resource to the cache and sets the content.

### `contains(resource)`

Returns True if the resource is present in the cache.

### `delete(resource)`

Removes the resource from cache.

### `get(resource)`

Retrieves content of given resource or throws KeyError.

### `is_read_only()`

Returns true if the cache is read-only and should not be modified.

## `LayeredCache`

Bases: `AbstractCache`

Implements multi-layered system of caches.

This allows building multi-layered system of caches. The idea is that you can have faster local caches with fall-back to the more remote or expensive caches that can be accessed in case of missing content.

Only the closest layer is being written to (set, delete), while all remaining layers are read-only (get).

### `_caches = list(caches)`

### `add(resource, content)`

Adds (or replaces) resource into the cache with given content.

### `add_cache_layer(cache)`

Adds caching layer.

The priority is below all other.

### `contains(resource)`

Returns True if resource is present in the cache.

### `delete(resource)`

Removes resource from the cache if the cache is not in the read\_only mode.

### `get(resource)`

Returns content of a given resource.

When a resource is found in a distant cache layer, it is automatically populated into all closer (higher-priority) cache layers that are writable. This ensures optimal cache performance for subsequent accesses.

### `is_optimally_cached(resource)`

Return True if resource is contained in the closest write-enabled layer.

### `num_layers()`

Returns number of caching layers that are in this LayeredCache.

## `PudlResourceKey`

Bases: `NamedTuple`

Uniquely identifies a specific resource.

### `dataset`

### `doi`

### `name`

### `get_local_path()`

Returns (relative) path that should be used when caching this resource.

## `UPathCache`

Bases: `AbstractCache`

Implements file cache using UPath for unified access to multiple storage backends.

This cache uses universal\_pathlib's UPath to provide a unified interface for accessing data stored in S3, GCS, or local filesystems. It handles backend-specific authentication and credential management internally.

Requires UPath objects with explicit protocols:

```text
- s3://bucket-name/path/prefix
- gs://bucket-name/path/prefix
- file:///local/path
```

### `_base_path = UPath(storage_upath, **self._storage_options)`

### `_protocol = storage_upath.protocol`

### `_storage_options = self._setup_credentials()`

### `supported_protocols = {'s3', 'gs', 'file'}`

### `_resource_path(resource)`

Get the UPath for a given resource.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `resource` | `PudlResourceKey` | The resource to get the path for | *required* |

Returns:

| Type | Description |
| --- | --- |
| `UPath` | UPath object pointing to the resource location |

### `_setup_credentials()`

Set up backend-specific credentials and storage options.

This should be the only place where backend-specific logic is required.

Returns:

| Type | Description |
| --- | --- |
| `dict[str, Any]` | Dictionary of storage options to pass to UPath |

### `add(resource, content)`

Adds (or updates) resource to the cache with given content.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `resource` | `PudlResourceKey` | The resource to add | *required* |
| `content` | `bytes` | The content to store | *required* |

Raises:

| Type | Description |
| --- | --- |
| `RuntimeError` | if cache is read-only or credentials are insufficient |

### `contains(resource)`

Returns True if resource is present in the cache.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `resource` | `PudlResourceKey` | The resource to check | *required* |

Returns:

| Type | Description |
| --- | --- |
| `bool` | True if the resource exists, False otherwise |

### `delete(resource)`

Deletes resource from the cache.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `resource` | `PudlResourceKey` | The resource to delete | *required* |

Raises:

| Type | Description |
| --- | --- |
| `RuntimeError` | if cache is read-only or credentials are insufficient |

### `get(resource)`

Retrieves value associated with given resource.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `resource` | `PudlResourceKey` | The resource to retrieve | *required* |

Returns:

| Type | Description |
| --- | --- |
| `bytes` | The content of the resource as bytes |

Raises:

| Type | Description |
| --- | --- |
| `KeyError` | if the resource doesn't exist |
| `Exception` | for other storage backend errors |

### `is_anonymous()`

Returns True if the cache is using anonymous access (no credentials).
