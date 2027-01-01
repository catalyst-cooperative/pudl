# `pudl.output.eia923`

Denormalized, aggregated, and filled versions of the basic EIA-923 tables.

## `FIRST_COLS = ['report_date', 'plant_id_eia', 'plant_id_pudl', 'plant_name_eia', 'utility_id_eia', 'utility_id_pudl', 'utility_name_eia']`

## `generation_fuel_agg_eia923_assets = [ass for freq in pudl.helpers.AGGREGATION_FREQS for ass in time_aggregated_eia923_asset_factory(freq=freq, io_manager_key='parquet_io_manager')]`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_fill_fuel_costs_by_state(frc_df, fuel_costs)`

Fill in missing fuel costs with state-level averages.

## `denorm_by_boil(df, pu, bga, scd_boil, first_cols=None)`

Denormalize a table that is reported on a per-boiler basis.

## `denorm_by_gen(df, pu, scd_gens, first_cols=None)`

Denormalize a table that is reported on a per-generator basis.

`unit_id_pudl` comes from `scd_gens` ([`core_eia860__scd_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators>)) rather than [`core_eia860__assn_boiler_generator`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-assn-boiler-generator>), because only the former carries it for generators with no boiler, such as the combustion turbines of a combined cycle plant. See [\#5778](<https://github.com/catalyst-cooperative/pudl/issues/5778>).

## `denorm_by_plant(df, pu, first_cols=None)`

Denormalize a table that is reported on a per-plant basis.

## `denorm_by_prime_mover_energy_source(df, scd_pm_esc)`

Denormalize a table that is reported on a per-plant\_id\_eia/prime\_mover\_code/energy\_source\_code basis.

I know, I know. This is ridiculous. But several of the EIA-923 tables are reported at this somewhat unintuitive level.

## `drop_ytd_for_annual_tables(df, freq)`

Drop records in annual tables where data\_maturity is incremental\_ytd.

This avoids accidental aggregation errors due to sub-annually reported data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | A pd.DataFrame that contains a data\_maturity column and for which you want to drop values where data\_maturity = incremental\_ytd. | *required* |
| `freq` | `str` | either MS or YS to indicate the level of aggretation for a specific table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | pd.DataFrame: The same input pd.DataFrames but without any rows where data\_maturity = incremental\_ytd. |

## `out_eia923__boiler_fuel(core_eia923__monthly_boiler_fuel, _out_eia__plants_utilities, core_eia860__assn_boiler_generator, core_eia860__scd_boilers)`

Denormalize the [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>) table.

The total heat content is also calculated as it's useful in its own right and required later to calculate average heat content per unit of fuel.

## `out_eia923__energy_storage(core_eia923__monthly_energy_storage, _out_eia__plants_utilities, core_eia923__scd_prime_mover_energy_sources)`

Denormalize the [`core_eia923__monthly_energy_storage`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-energy-storage>) table.

## `out_eia923__fuel_receipts_costs(context, core_eia923__fuel_receipts_costs, core_eia923__entity_coalmine, _out_eia__plants_utilities, _out_eia__monthly_state_fuel_prices, core_eia__entity_plants, core_eia860__scd_plants)`

Denormalize the [`core_eia923__fuel_receipts_costs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-fuel-receipts-costs>) table.

## `out_eia923__generation(core_eia923__monthly_generation, _out_eia__plants_utilities, core_eia860__scd_generators)`

Denormalize the [`core_eia923__monthly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation>) table.

## `out_eia923__generation_fuel_combined(core_eia923__monthly_generation_fuel, core_eia923__monthly_generation_fuel_nuclear, _out_eia__plants_utilities, core_eia923__scd_prime_mover_energy_sources)`

Denormalize the `generation_fuel_combined_eia923` table.

This asset first combines the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) and [`core_eia923__monthly_generation_fuel_nuclear`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel-nuclear>) into a single table with a uniform primary key (consolidating multiple nuclear unit IDs into a single plant record) and then denormalizes it by merging in some addition plant and utility level columns.

This table contains the records at their originally reported temporal resolution, so it's outside of [`time_aggregated_eia923_asset_factory`](<#pudl.output.eia923.time_aggregated_eia923_asset_factory>).

## `time_aggregated_eia923_asset_factory(freq, io_manager_key=None)`

Build EIA-923 asset definitions, aggregated by year or month.
