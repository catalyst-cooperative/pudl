# `pudl.transform.eia930`

Module to perform data cleaning functions on EIA930 data tables.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_transform_hourly_operations(table, conn)`

Transform the eia930 hourly operations table.

## `_transform_netgen_by_source(table, conn)`

Transform the eia930 netgen by source table.

## `core_eia930__hourly_interchange(raw_eia930__interchange)`

Produce a normalized table of hourly interchange by balancing authority.

## `core_eia930__hourly_operations_assets(raw_eia930__balance)`

Separate raw\_eia930\_\_balance into net generation and demand tables.

Energy source starts out in the column names, but is stacked into a categorical column. For structural purposes "interchange" is also treated as an "energy source" and stacked into the same column. For the moment "total" (sum of all energy sources) is also included, because the reported and calculated totals across all energy sources have significant differences which should be further explored.

## `core_eia930__hourly_subregion_demand(raw_eia930__subregion)`

Produce a normalized table of hourly electricity demand by BA subregion.
