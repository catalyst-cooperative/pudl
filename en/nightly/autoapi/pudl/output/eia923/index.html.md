# pudl.output.eia923

Denormalized, aggregated, and filled versions of the basic EIA-923 tables.

## Attributes

| [`logger`](#pudl.output.eia923.logger)                            |    |
|------------------------------------------------------------------------------------|----|
| [`FIRST_COLS`](#pudl.output.eia923.FIRST_COLS)                        |    |
| [`generation_fuel_agg_eia923_assets`](#pudl.output.eia923.generation_fuel_agg_eia923_assets) |    |

## Functions

| [`denorm_by_plant`](#pudl.output.eia923.denorm_by_plant)(df, pu[, first_cols]) → pandas.DataFrame                           | Denormalize a table that is reported on a per-plant basis.                                                                                    |
|-------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------|
| [`denorm_by_gen`](#pudl.output.eia923.denorm_by_gen)(df, pu, scd_gens[, first_cols]) → pandas.DataFrame                   | Denormalize a table that is reported on a per-generator basis.                                                                                |
| [`denorm_by_boil`](#pudl.output.eia923.denorm_by_boil)(df, pu, bga, scd_boil[, first_cols]) → pandas.DataFrame             | Denormalize a table that is reported on a per-boiler basis.                                                                                   |
| [`denorm_by_prime_mover_energy_source`](#pudl.output.eia923.denorm_by_prime_mover_energy_source)(df, scd_pm_esc) → pandas.DataFrame             | Denormalize a table that is reported on a per-plant_id_eia/prime_mover_code/energy_source_code basis.                                         |
| [`_fill_fuel_costs_by_state`](#pudl.output.eia923._fill_fuel_costs_by_state)(frc_df, fuel_costs) → pandas.DataFrame                   | Fill in missing fuel costs with state-level averages.                                                                                         |
| [`drop_ytd_for_annual_tables`](#pudl.output.eia923.drop_ytd_for_annual_tables)(df, freq) → pandas.DataFrame                            | Drop records in annual tables where data_maturity is incremental_ytd.                                                                         |
| [`out_eia923__generation`](#pudl.output.eia923.out_eia923__generation)(...) → pandas.DataFrame                                     | Denormalize the [core_eia923_\_monthly_generation](../../../../data_dictionaries/pudl_db.html.md#core-eia923-monthly-generation) table.         |
| [`out_eia923__generation_fuel_combined`](#pudl.output.eia923.out_eia923__generation_fuel_combined)(...) → pandas.DataFrame                       | Denormalize the generation_fuel_combined_eia923 table.                                                                                        |
| [`out_eia923__energy_storage`](#pudl.output.eia923.out_eia923__energy_storage)(...) → pandas.DataFrame                                 | Denormalize the [core_eia923_\_monthly_energy_storage](../../../../data_dictionaries/pudl_db.html.md#core-eia923-monthly-energy-storage) table. |
| [`out_eia923__boiler_fuel`](#pudl.output.eia923.out_eia923__boiler_fuel)(...) → pandas.DataFrame                                    | Denormalize the [core_eia923_\_monthly_boiler_fuel](../../../../data_dictionaries/pudl_db.html.md#core-eia923-monthly-boiler-fuel) table.       |
| [`out_eia923__fuel_receipts_costs`](#pudl.output.eia923.out_eia923__fuel_receipts_costs)(context, ...) → pandas.DataFrame                   | Denormalize the [core_eia923_\_fuel_receipts_costs](../../../../data_dictionaries/pudl_db.html.md#core-eia923-fuel-receipts-costs) table.       |
| [`time_aggregated_eia923_asset_factory`](#pudl.output.eia923.time_aggregated_eia923_asset_factory)(freq[, ...]) → list[dagster.AssetsDefinition] | Build EIA-923 asset definitions, aggregated by year or month.                                                                                 |

## Module Contents

### pudl.output.eia923.logger

### pudl.output.eia923.FIRST_COLS *= ['report_date', 'plant_id_eia', 'plant_id_pudl', 'plant_name_eia', 'utility_id_eia',...*

### pudl.output.eia923.denorm_by_plant(df: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), pu: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), first_cols: [list](https://docs.python.org/3/builtins/stdtypes.html#list)[[str](https://docs.python.org/3/builtins/stdtypes.html#str)] | [None](https://docs.python.org/3/builtins/constants.html#None) = None) → [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)

Denormalize a table that is reported on a per-plant basis.

### pudl.output.eia923.denorm_by_gen(df: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), pu: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), scd_gens: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), first_cols: [list](https://docs.python.org/3/builtins/stdtypes.html#list)[[str](https://docs.python.org/3/builtins/stdtypes.html#str)] | [None](https://docs.python.org/3/builtins/constants.html#None) = None) → [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)

Denormalize a table that is reported on a per-generator basis.

`unit_id_pudl` comes from `scd_gens` ([core_eia860_\_scd_generators](../../../../data_dictionaries/pudl_db.html.md#core-eia860-scd-generators))
rather than [core_eia860_\_assn_boiler_generator](../../../../data_dictionaries/pudl_db.html.md#core-eia860-assn-boiler-generator), because only the former
carries it for generators with no boiler, such as the combustion turbines of a
combined cycle plant. See
[#5778](https://github.com/catalyst-cooperative/pudl/issues/5778).

### pudl.output.eia923.denorm_by_boil(df: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), pu: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), bga: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), scd_boil: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), first_cols: [list](https://docs.python.org/3/builtins/stdtypes.html#list)[[str](https://docs.python.org/3/builtins/stdtypes.html#str)] | [None](https://docs.python.org/3/builtins/constants.html#None) = None) → [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)

Denormalize a table that is reported on a per-boiler basis.

### pudl.output.eia923.denorm_by_prime_mover_energy_source(df: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), scd_pm_esc: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)) → [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)

Denormalize a table that is reported on a per-plant_id_eia/prime_mover_code/energy_source_code basis.

I know, I know. This is ridiculous. But several of the EIA-923 tables are reported
at this somewhat unintuitive level.

### pudl.output.eia923.\_fill_fuel_costs_by_state(frc_df: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), fuel_costs: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)) → [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)

Fill in missing fuel costs with state-level averages.

### pudl.output.eia923.drop_ytd_for_annual_tables(df: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), freq: [str](https://docs.python.org/3/builtins/stdtypes.html#str)) → [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)

Drop records in annual tables where data_maturity is incremental_ytd.

This avoids accidental aggregation errors due to sub-annually reported data.

* **Parameters:**
  * **df** – A pd.DataFrame that contains a data_maturity column and for
    which you want to drop values where data_maturity = incremental_ytd.
  * **freq** – either MS or YS to indicate the level of aggretation for a specific table.
* **Returns:**
  The same input pd.DataFrames but without any rows where
  : data_maturity = incremental_ytd.
* **Return type:**
  pd.DataFrame

### pudl.output.eia923.out_eia923_\_generation(core_eia923_\_monthly_generation: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), \_out_eia_\_plants_utilities: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), core_eia860_\_scd_generators: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)) → [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)

Denormalize the [core_eia923_\_monthly_generation](../../../../data_dictionaries/pudl_db.html.md#core-eia923-monthly-generation) table.

### pudl.output.eia923.out_eia923_\_generation_fuel_combined(core_eia923_\_monthly_generation_fuel: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), core_eia923_\_monthly_generation_fuel_nuclear: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), \_out_eia_\_plants_utilities: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), core_eia923_\_scd_prime_mover_energy_sources: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)) → [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)

Denormalize the generation_fuel_combined_eia923 table.

This asset first combines the [core_eia923_\_monthly_generation_fuel](../../../../data_dictionaries/pudl_db.html.md#core-eia923-monthly-generation-fuel) and
[core_eia923_\_monthly_generation_fuel_nuclear](../../../../data_dictionaries/pudl_db.html.md#core-eia923-monthly-generation-fuel-nuclear) into a single table with a
uniform primary key (consolidating multiple nuclear unit IDs into a single plant
record) and then denormalizes it by merging in some addition plant and utility level
columns.

This table contains the records at their originally reported temporal resolution,
so it’s outside of [`time_aggregated_eia923_asset_factory()`](#pudl.output.eia923.time_aggregated_eia923_asset_factory).

### pudl.output.eia923.out_eia923_\_energy_storage(core_eia923_\_monthly_energy_storage: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), \_out_eia_\_plants_utilities: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), core_eia923_\_scd_prime_mover_energy_sources: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)) → [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)

Denormalize the [core_eia923_\_monthly_energy_storage](../../../../data_dictionaries/pudl_db.html.md#core-eia923-monthly-energy-storage) table.

### pudl.output.eia923.out_eia923_\_boiler_fuel(core_eia923_\_monthly_boiler_fuel: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), \_out_eia_\_plants_utilities: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), core_eia860_\_assn_boiler_generator: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), core_eia860_\_scd_boilers: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)) → [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)

Denormalize the [core_eia923_\_monthly_boiler_fuel](../../../../data_dictionaries/pudl_db.html.md#core-eia923-monthly-boiler-fuel) table.

The total heat content is also calculated as it’s useful in its own right and
required later to calculate average heat content per unit of fuel.

### pudl.output.eia923.out_eia923_\_fuel_receipts_costs(context, core_eia923_\_fuel_receipts_costs: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), core_eia923_\_entity_coalmine: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), \_out_eia_\_plants_utilities: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), \_out_eia_\_monthly_state_fuel_prices: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), core_eia_\_entity_plants: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame), core_eia860_\_scd_plants: [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)) → [pandas.DataFrame](https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame)

Denormalize the [core_eia923_\_fuel_receipts_costs](../../../../data_dictionaries/pudl_db.html.md#core-eia923-fuel-receipts-costs) table.

### pudl.output.eia923.time_aggregated_eia923_asset_factory(freq: [pudl.helpers.AggregationFreq](../../helpers/index.html.md#pudl.helpers.AggregationFreq), io_manager_key: [str](https://docs.python.org/3/builtins/stdtypes.html#str) | [None](https://docs.python.org/3/builtins/constants.html#None) = None) → [list](https://docs.python.org/3/builtins/stdtypes.html#list)[[dagster.AssetsDefinition](https://dagster.io/docs/api/dagster/assets/#dagster.AssetsDefinition)]

Build EIA-923 asset definitions, aggregated by year or month.

### pudl.output.eia923.generation_fuel_agg_eia923_assets
