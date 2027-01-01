# `pudl.dagster.build`

Assembles Dagster Definitions from default values and specified overrides.

Define helpers here that compose those building blocks into a code location, especially when tests, CLI entrypoints, or specialized environments need to override part of the default assembly. Avoid putting asset or resource implementations here.

For the underlying Dagster concept, see [https://docs.dagster.io/getting-started/concepts\#definitions](<https://docs.dagster.io/getting-started/concepts#definitions>)

## `_build_interactive_resources(*, global_data_config, pudl_paths, zenodo_dois)`

Build interactive-only resources wired to concrete local resource instances.

## `build_defs(*, resource_overrides=None, asset_overrides=None, asset_check_overrides=None, job_overrides=None, sensor_overrides=None)`

Build a fresh PUDL `Definitions` object with optional overrides.

Note that resource\_overrides are used to update the default resources, while all other overrides replace the defaults entirely.

## `build_interactive_defs(*, global_data_config_path=None, pudl_input=None, pudl_output=None, zenodo_dois_path=None)`

Build defs for interactive in-process use with concrete default resources.

Dagster's asset value loader does not resolve the FERC SQLite IO managers when they reference partially configured nested resources, which happens when you're trying to load assets outside of a `dg`-spawned environment. So, in notebooks, REPLs, and local scripts, we need to explicitly construct the FERC IO managers.
