# `pudl.scripts.batch_config`

Generate a Google Batch Job configuration file.

This runs on bare GitHub Actions runners, without the full pixi/pudl environment -- the inline script metadata above lets `uv run` install just the handful of dependencies this script actually needs (stdlib plus `click`) into an ephemeral environment, rather than requiring a full pudl install first.

The `--container-*` flags are named after their equivalents in `gcloud compute instances update-container`.

## `DEFAULT_DISK_GB = 250`

## `DEFAULT_DISK_TYPE = 'hyperdisk-balanced'`

## `DEFAULT_MACHINE_TYPE = 'c4d-standard-8'`

## `logger = logging.getLogger(__name__)`

## `_lookup_machine_spec(machine_type)`

Return `(cpuMilli, memoryMib)` for a real GCE machine type, via `gcloud`.

Batch's `computeResource.cpuMilli`/`memoryMib` default to 2000/2000 (2 vCPU, 2 GB) if left unset -- regardless of the machine type pinned in `allocationPolicy`. This looks up the real values and fills them in so the job doesn't lie about the resources it has available.

## `_parse_container_env(container_env)`

Parse --container-env KEY=VALUE pairs into a dict.

Raises if the same key is given more than once.

## `main(container_image, container_command, container_env, container_arg, machine_type, disk_gb, disk_type, batch_job_id, pipeline, output)`

Generate a Batch configuration file.

## `to_config(*, container_image, container_env, container_command, container_arg, machine_type, cpu_milli, memory_mib, disk_gb, disk_type, batch_job_id, pipeline)`

Munge arguments into a configuration dictionary.
