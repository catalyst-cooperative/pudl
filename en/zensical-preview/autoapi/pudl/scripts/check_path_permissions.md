# `pudl.scripts.check_path_permissions`

Check read, write, and delete permissions for local or remote paths.

## `NOISY_BACKEND_LOGGERS = ('fsspec', 'gcsfs', 'gcsfs.retry', 's3fs')`

## `CheckReport`

Structured result for a single permission check.

### `errors = field(default_factory=list)`

### `messages = field(default_factory=list)`

### `requested`

### `success = None`

## `PathCheckReport`

Top-level report for a CLI invocation across one or more paths.

### `anon`

### `paths`

### `results`

### `success = False`

## `PathPermissionError`

Bases: `ClickException`

Permission check failure annotated with the stage that failed.

### `check`

### `message`

## `PathReport`

Structured result for all permission checks against one path.

### `anon`

### `checks`

### `path`

### `resolved_path`

### `success = False`

## `PermissionCheck`

Bases: `StrEnum`

Named permission-check stages used by the CLI and its reports.

### `DELETE = 'delete'`

### `READ = 'read'`

### `WRITE = 'write'`

## `_build_upath(path, anon, storage_options=None)`

Return a `UPath` with anon and any per-target options baked in.

## `_check_single_path(*, path, read_requested, write_requested, json_output, anon)`

Run the requested checks for one path and return a structured summary.

## `_ensure_directory_like_path(path)`

Raise if the provided path points at an existing file/object.

## `_get_ferceqr_deployment_paths(anon=False)`

Return resolved FERC EQR deployment targets as fully configured UPath objects.

Each target is constructed with its YAML-defined `storage_options`, then the global `--anon` flag is applied on top (so it can override per-target settings if needed).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `anon` | `bool` | Whether to force anonymous access for `gs://` or `s3://` targets. | `False` |

## `_record_check_outcome(*, check_name, success, message, json_output, summary)`

Set the check outcome and record the message in one step.

## `_record_check_output(*, check_name, message, json_output, summary, is_error=False)`

Record a result message in the summary and optionally print it.

## `_run_check(*, action, resolved_path, json_output, summary)`

Run a single permission check and update the structured summary.

## `_suppress_backend_tracebacks()`

Temporarily silence noisy storage-backend exception logging.

## `check_read_access(path)`

Raise if the given path cannot be read as a directory-like location.

## `check_write_access(path)`

Raise if a canary file cannot be written, read back, and deleted.

## `main(ctx, paths, read_requested, write_requested, json_output, anon, check_ferceqr_deployment_paths)`

Check path permissions using UPath for local filesystems and cloud buckets.
