# `pudl.output.censusdp1tract`

Functions for reading data out of the Census DP1 SQLite Database.

## `census_dp1_layers = [census_asset_factory(layer) for layer in get_args(CensusLayer.__value__)]`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `CensusLayer = Literal['state', 'county', 'tract']`

## `LayerParams`

Bases: `TypedDict`

Simple class defining the expected structure of the layer processing params.

### `plural`

### `rename`

## `census_asset_factory(layer)`

An asset factory for finished EIA tables.
