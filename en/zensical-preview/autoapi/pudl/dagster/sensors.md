# `pudl.dagster.sensors`

Dagster sensors for PUDL.

This module defines sensor-based automation that watches the state of the PUDL code location and requests follow-on work when specific conditions are met. Add sensor definitions here when they poll Dagster state, external state, or partition progress to trigger a run, rather than when the logic belongs inside an asset or job itself. Keep the module focused on automation entrypoints and their shared defaults.

For the underlying Dagster concept, see [https://docs.dagster.io/guides/automate/sensors](<https://docs.dagster.io/guides/automate/sensors>)

## `FAILED_TERMINAL_RUN_STATUSES = {dg.DagsterRunStatus.FAILURE, dg.DagsterRunStatus.CANCELED}`

## `NON_TERMINAL_RUN_STATUSES = {dg.DagsterRunStatus.QUEUED, dg.DagsterRunStatus.NOT_STARTED, dg.DagsterRunStatus.MANAGED, dg.DagsterRunStatus.STARTING, dg.DagsterRunStatus.STARTED, dg.DagsterRunStatus.CANCELING}`

## `default_sensors = [ferceqr_success_sensor, ferceqr_failure_sensor]`

## `ferceqr_failure_sensor = dg.run_status_sensor(name='ferceqr_failure_sensor', run_status=dg.DagsterRunStatus.FAILURE, monitored_jobs=[ferceqr_job], request_job=ferceqr_deployment_job, default_status=ferceqr_sensor_status, minimum_interval_seconds=60)(_evaluate_ferceqr_backfill_sensor_condition)`

## `ferceqr_sensor_status = dg.DefaultSensorStatus.RUNNING`

## `ferceqr_success_sensor = dg.run_status_sensor(name='ferceqr_success_sensor', run_status=dg.DagsterRunStatus.SUCCESS, monitored_jobs=[ferceqr_job], request_job=ferceqr_deployment_job, default_status=ferceqr_sensor_status, minimum_interval_seconds=60)(_evaluate_ferceqr_backfill_sensor_condition)`

## `logger = get_logger(__name__)`

## `_backfill_sensor_skip_reason_or_runs(context)`

Return SkipReason while backfill runs, `(backfill_id, runs)` when finished.

Shared by the success and failure sensors so they both coordinate on the same backfill state checks. Only one sensor invocation per backfill will make it past this gate — the last one to reach terminal state.

Returns a `SkipReason` when:

- The triggering run is not part of a backfill.
- No backfill sibling runs are found yet (state still settling).
- Any sibling runs are still non-terminal (queued, starting, etc.).

Returns `(backfill_id, backfill_runs)` when all backfill runs have reached a terminal status (success, failure, or canceled). Callers inspect the run statuses to decide whether the success sensor or the failure sensor should produce a `RunRequest`.

## `_collect_source_partitions(backfill_runs)`

Return sorted, deduplicated partition keys from a set of backfill runs.

## `_evaluate_ferceqr_backfill_sensor_condition(context)`

Apply the shared FERC EQR backfill sensor decision logic.

Both the success and failure sensors delegate here. Once all backfill runs are terminal, the function checks whether any failed and routes to the appropriate downstream deployment asset. If both sensors happen to fire at the same time (race), they produce RunRequests with the same `run_key` prefix so Dagster deduplicates them automatically.
