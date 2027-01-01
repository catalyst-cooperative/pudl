# `pudl.output.eia930`

Functions for compiling derived aspects of the EIA 930 data.

For a narrative overview of the timeseries imputation process, see the documentation at [Timeseries Imputation](<https://docs.catalyst.coop/pudl/en/latest/methodology/timeseries_imputation.html>)

## `imputed_combined_demand_assets = impute_timeseries_asset_factory(input_asset_name='_out_eia930__combined_demand', output_asset_name='_out_eia930__combined_imputed_demand', years_from_context=_years_from_context, value_col='demand_reported_mwh', imputed_value_col='demand_imputed_pudl_mwh', id_col='combined_subregion_ba_code_eia', simulation_group_col='granularity', output_io_manager_key='io_manager', settings=ImputeTimeseriesSettings(method_override_for_latest_year='tnn'))`

## `_add_timezone(df, core_eia__codes_balancing_authorities)`

## `_out_eia930__combined_demand(_out_eia930__hourly_operations, _out_eia930__hourly_subregion_demand)`

Combine subregion and BA demand into a single DataFrame to perform imputation.

## `_out_eia930__hourly_operations(core_eia930__hourly_operations, core_eia__codes_balancing_authorities)`

Adds timezone column and combined ID with BA/subregion used for imputation.

## `_out_eia930__hourly_subregion_demand(core_eia930__hourly_subregion_demand, core_eia__codes_balancing_authorities)`

Adds timezone column and combined ID with BA/subregion used for imputation.

## `_years_from_context(context)`

## `out_eia930__hourly_aggregated_demand(out_eia930__hourly_operations, core_eia__codes_balancing_authorities)`

Aggregate imputed demand from the BA level to region, interconnect, and contiguous US.

## `split_ba_subregion_demand(_out_eia930__combined_imputed_demand, core_eia930__hourly_subregion_demand, core_eia930__hourly_operations)`

Split combined imputed demand into separate BA/subregion tables.
