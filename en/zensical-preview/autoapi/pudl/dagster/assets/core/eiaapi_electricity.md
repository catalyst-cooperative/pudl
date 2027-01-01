# `pudl.dagster.assets.core.eiaapi_electricity`

Dagster assets for EIA API electricity aggregates.

This module defines asset logic for the aggregate EIA electricity data products that PUDL derives from the archived EIA API electricity JSON data and then loads into the core asset graph.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `core_eia__yearly_fuel_receipts_costs_aggs(context)`

Extract and transform EIA API electricity aggregates.

Returns:

| Type | Description |
| --- | --- |
|  | A dictionary of DataFrames whose keys are the names of the corresponding database table. |
