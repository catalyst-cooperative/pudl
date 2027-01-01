# `pudl.analysis.allocate_gen_fuel`

Allocate data from [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table to generator level.

The algorithm we're using assumes the following about the reported data:

- The [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table is the authoritative source of information about how much generation and fuel consumption is attributable to an entire plant. This table has the most complete data coverage, but it is not the most granular data reported. It's primary keys are [`IDX_PM_ESC`](<#pudl.analysis.allocate_gen_fuel.IDX_PM_ESC>).
- The [`core_eia923__monthly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation>) table contains the most granular net generation data. It is reported at the generator level with primary keys [`IDX_GENS`](<#pudl.analysis.allocate_gen_fuel.IDX_GENS>). This table includes only \~39% of the total MWhs reported in the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table.
- The [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>) table contains the most granular fuel consumption data. It is reported at the boiler/prime mover/energy source level with primary keys [`IDX_B_PM_ESC`](<#pudl.analysis.allocate_gen_fuel.IDX_B_PM_ESC>). This table includes only \~38% of the total MMBTUs reported in the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table.
- The [`core_eia860__scd_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators>) table provides an exhaustive list of all generators whose generation is being reported in the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table - with primary keys [`IDX_GENS`](<#pudl.analysis.allocate_gen_fuel.IDX_GENS>).

This module allocates the total net electricity generation and fuel consumption reported in the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table to individual generators, based on more granular data reported in the [`core_eia923__monthly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation>) and [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>) tables, as well as capacity (MW) found in the [`core_eia860__scd_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators>) table. It uses other generator attributes from the [`core_eia860__scd_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators>) table to associate the data found in the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) with generators. It also uses as the associations between boilers and generators found in the [`core_eia860__assn_boiler_generator`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-assn-boiler-generator>) table to aggregate data [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>) tables. The main coordinating functions here are [`allocate_gen_fuel_by_generator_energy_source`](<#pudl.analysis.allocate_gen_fuel.allocate_gen_fuel_by_generator_energy_source>) and [`agg_by_generator`](<#pudl.analysis.allocate_gen_fuel.agg_by_generator>).

Some definitions:

- **Data columns** refers to the net generation and fuel consumption - the specific columns are defined in [`DATA_COLUMNS`](<#pudl.analysis.allocate_gen_fuel.DATA_COLUMNS>).
- **Granular tables** refers to [`core_eia923__monthly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation>) and [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>), which report granular data but do not have complete coverage.

There are six main stages of the allocation process in this module:

1. **Read inputs**: Read denormalized net generation and fuel consumption data from the PUDL DB and standardize data reporting frequency. (See [`select_input_data`](<#pudl.analysis.allocate_gen_fuel.select_input_data>) and [`standardize_input_frequency`](<#pudl.analysis.allocate_gen_fuel.standardize_input_frequency>)).
2. **Associate inputs**: Merge data columns from the input tables described above on the basis of their shared primary key columns, producing an output with primary key [`IDX_GENS_PM_ESC`](<#pudl.analysis.allocate_gen_fuel.IDX_GENS_PM_ESC>). This broadcasts many data values across multiple rows for use in the allocation process below (see [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>)).
3. **Flag associated inputs**: For each record in the associated inputs, add boolean flags that separately indicate whether the generation and fuel consumption in that record are directly reported in the granular tables. This lets us choose an appropriate data allocation method based on how complete the granular data coverage is for a given value of [`IDX_PM_ESC`](<#pudl.analysis.allocate_gen_fuel.IDX_PM_ESC>), which is the original primary key of the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table. (See [`prep_allocation_fraction`](<#pudl.analysis.allocate_gen_fuel.prep_allocation_fraction>)).
4. **Allocate**: Allocate the net generation and fuel consumption reported in the less granular [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table to the [`IDX_GENS_PM_ESC`](<#pudl.analysis.allocate_gen_fuel.IDX_GENS_PM_ESC>) level. More details on the allocation process are below (see [`allocate_gen_fuel_by_gen_esc`](<#pudl.analysis.allocate_gen_fuel.allocate_gen_fuel_by_gen_esc>) and [`allocate_fuel_by_gen_esc`](<#pudl.analysis.allocate_gen_fuel.allocate_fuel_by_gen_esc>)).
5. **Sanity check allocation**: Warn if assumptions about the data and the outputs aren't met (see [`_warn_if_missing_pms`](<#pudl.analysis.allocate_gen_fuel._warn_if_missing_pms>), [`_test_frac`](<#pudl.analysis.allocate_gen_fuel._test_frac>) and [`test_gen_fuel_allocation`](<#pudl.analysis.allocate_gen_fuel.test_gen_fuel_allocation>)). Verifying that the total allocated net generation and fuel consumption within each plant equals the originally reported values within tolerance is handled by the `validate_eia923__generation_fuel_allocation` dbt models.
6. **Aggregate outputs**: Aggregate the allocated net generation and fuel consumption to the generator level, going from having primary keys of [`IDX_GENS_PM_ESC`](<#pudl.analysis.allocate_gen_fuel.IDX_GENS_PM_ESC>) to [`IDX_GENS`](<#pudl.analysis.allocate_gen_fuel.IDX_GENS>) (see [`agg_by_generator`](<#pudl.analysis.allocate_gen_fuel.agg_by_generator>)).

**High-level description about the allocation step**:

We allocate the data columns reported in the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table on the basis of plant, prime mover, and energy source among the generators in each plant that have matching energy sources.

We group the associated data columns by [`IDX_PM_ESC`](<#pudl.analysis.allocate_gen_fuel.IDX_PM_ESC>) and categorize each resulting group of generators based on whether **ALL**, **SOME**, or **NONE** of them reported data in the granular tables. This is done for both the net generation and fuel consumption since the same generator may have reported differently in its respective granular table. This is done for both the net generation and fuel consumption since the same generator may have reported differently in its respective granular table.

In more detail, within each reporting period, we split the plants into three groups:

- The **ALL** Coverage Records: where ALL generators report in the granular tables.
- The **NONE** Coverage Records: where NONE of the generators report in the granular tables.
- The **SOME** Coverage Records: where only SOME of the generators report in the granular tables.

In the **ALL** generators case, the data columns reported in the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table are allocated in proportion to data reported in the granular data tables. We do this instead of directly using the data columns from the granular tables because there are discrepancies between the core\_eia923\_\_monthly\_generation\_fuel table and the granular tables and we are assuming the totals reported in the core\_eia923\_\_monthly\_generation\_fuel table are authoritative.

In the **NONE** generators case, the data columns reported in the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table are allocated in proportion to the each generator's capacity.

In the **SOME** generators case, we use a combination of the two allocation methods described above. First, the data columns reported in the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table are allocated between the two categories of generators: those that report granular data, and those that don't. The fraction allocated to each of those categories is based on how much of the total is reported in the granular tables. If T is the total reported, and X is the quantity reported in the granular tables, then the allocation is X/T to the generators reporting granular data, and (T-X)/T to the generators not reporting granular data. Within each of those categories the allocation then follows the ALL or NONE allocation methods described above.

**Known Drawbacks of this methodology**:

Note that this methodology does not distinguish between primary and secondary energy\_sources for generators. It associates portions of net generation to each generators in the same plant do not report detailed generation, have the same prime\_mover\_code, and use the same fuels, but have very different capacity factors in reality, this methodology will allocate generation such that they end up with very similar capacity factors. We imagine this is an uncommon scenario.

This methodology has several potential flaws and drawbacks. Because there is no indicator of what portion of the energy\_source\_codes, we associate the net generation equally among them. In effect, if a plant had multiple generators with the same prime\_mover\_code but opposite primary and secondary fuels (eg. gen 1 has a primary fuel of 'NG' and secondary fuel of 'DFO', while gen 2 has a primary fuel of 'DFO' and a secondary fuel of 'NG'), the methodology associates the core\_eia923\_\_monthly\_generation\_fuel records similarly across these two generators. However, the allocated net generation will still be porporational to each generator's net generation (if it's reported) or capacity (if generation is not reported).

## `DATA_COLUMNS = ['net_generation_mwh', 'fuel_consumed_mmbtu', 'fuel_consumed_for_electricity_mmbtu']`

Data columns from [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) that are being allocated.

## `IDX_B_PM_ESC = ['report_date', 'plant_id_eia', 'boiler_id', 'energy_source_code', 'prime_mover_code']`

Primary key columns for plant, boiler, prime mover & energy source records.

## `IDX_ESC = ['report_date', 'plant_id_eia', 'energy_source_code']`

Primary key columns for plant & energy source records.

## `IDX_GENS = ['report_date', 'plant_id_eia', 'generator_id']`

Primary key columns for generator records.

## `IDX_GENS_PM_ESC = ['report_date', 'plant_id_eia', 'generator_id', 'prime_mover_code', 'energy_source_code']`

Primary key columns for plant, generator, prime mover & energy source records.

## `IDX_PM_ESC = ['report_date', 'plant_id_eia', 'energy_source_code', 'prime_mover_code']`

Primary key columns for plant, prime mover & energy source records.

## `IDX_UNIT_ESC = ['report_date', 'plant_id_eia', 'energy_source_code', 'unit_id_pudl']`

Primary key columns for plant, energy source & unit records.

## `MISSING_SENTINEL = 1e-05`

A sentinel value for dealing with null or zero values.

1. Zeroes in the relevant data columns get filled in with the sentinel value in [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>). At this stage all of the zeros from the original data that are now associated with generators, prime mover codes and energy source codes.
2. All of the nulls in the relevant data columns are filled with the sentinel value in [`prep_allocation_fraction`](<#pudl.analysis.allocate_gen_fuel.prep_allocation_fraction>). (Could this also be done in [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>)?)
3. After the allocation of net generation (within [`allocate_gen_fuel_by_gen_esc`](<#pudl.analysis.allocate_gen_fuel.allocate_gen_fuel_by_gen_esc>) and [`allocate_fuel_by_gen_esc`](<#pudl.analysis.allocate_gen_fuel.allocate_fuel_by_gen_esc>) via [`remove_aggregated_sentinel_value`](<#pudl.analysis.allocate_gen_fuel.remove_aggregated_sentinel_value>)), convert all of the aggregated values that are between 0 and twenty times this sentinel value back to zero's. This is meant to find all instances of aggregated sentinel values. We avoid any negative values because there are instances of negative original values - especially negative net generation.

## `_TRANSITION_DATE_COL = {'retired': 'generator_retirement_date', 'proposed': 'generator_operating_date'}`

The column recording a generator's actual transition date, keyed by `operational_status`.

## `allocate_gen_fuel_assets = [allocated_net_gen_asset for freq in pudl.helpers.AGGREGATION_FREQS for allocated_net_gen_asset in allocate_gen_fuel_asset_factory(freq=freq, io_manager_key='parquet_io_manager')]`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_allocate_unassociated_pm_records(gen_assoc, idx_cols, col_w_unexpected_codes, data_columns)`

Associate unassociated [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>) table records on idx\_cols.

There are a subset of [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>) and [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) records which do not merge onto the stacked generator table on `IDX_GENS_PM_ESC` or `ID_PM_ESC` respectively. These records generally don't match with the set of prime movers and energy sources in the stacked generator table. In this method, we associate those straggler, unassociated records by merging these records with the stacked generators without the unmatched data column.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_assoc` | `DataFrame` | generators associated with data. | *required* |
| `idx_cols` | `list[str]` | ID columns (includes `col_w_unexpected_codes`) | *required* |
| `col_w_unexpected_codes` | `Literal['energy_source_code', 'prime_mover_code']` | name of the column which has codes in it that were not found in the generators table. | *required* |
| `data_columns` | `list[str]` | the data columns to associate and allocate. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | `gen_assoc` with the unassociated records' `data_columns` merged onto and allocated across the matching generators, weighted by each generator's share of `capacity_mw` within `idx_cols` minus `col_w_unexpected_codes`. If there are no unassociated records, `gen_assoc` is returned unchanged. |

## `_identify_entirely_transitioned_groups(gen_assoc, operational_status)`

Identify anomalously reporting PM/ESC groups with uniform `operational_status`.

Used by [`identify_retired_groups`](<#pudl.analysis.allocate_gen_fuel.identify_retired_groups>) and [`identify_proposed_groups`](<#pudl.analysis.allocate_gen_fuel.identify_proposed_groups>) so the two mirror-image cases are guaranteed to use the same process.

The "entirely `operational_status`" check is applied by `(plant_id_eia, prime_mover_code, energy_source_code, report_year)` -- a PM/ESC *group*-year because that's the granularity at which the generation fuel table is reported. Scoping to the whole plant instead would let an unrelated PM/ESC group's transition block a stable group's rescue, or a mixed-status generator in a different group would block it via the "mixed status" check below (see `test_remove_inactive_generators_cross_group_transition_does_not_lose_data`).

A PM/ESC-group-year is included only if:

- it has at least one row whose `operational_status` column matches the given `operational_status` argument, whose `report_date` is anomalous relative to the transition-date column (i.e. a retired plant reporting *after* its retirement date, or a proposed plant reporting *before* its operating date), whose generation fuel table generation is reported (notnull, nonzero), and whose generation table generation is *not* reported (since unambiguous generator-level reporting is handled by [`_identify_transitioning_generators`](<#pudl.analysis.allocate_gen_fuel._identify_transitioning_generators>));
- every generator reported for that PM/ESC-group-year shares `operational_status` (no mixed status);
- none of those generators' transition-date column falls within the report\_year (mid-year transitions are handled by [`_identify_transitioning_generators`](<#pudl.analysis.allocate_gen_fuel._identify_transitioning_generators>)).

The final output is filtered to months with non-null generation fuel table generation, since there's nothing to allocate in months where nothing was reported.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_assoc` | `DataFrame` | table of generators with stacked energy sources and broadcasted net generation data. Output of [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>). | *required* |
| `operational_status` | `Literal['retired', 'proposed']` | the `operational_status` value identifying candidate PM/ESC-group-years (`"retired"` or `"proposed"`). Determines the name of the transition-date column ([`_TRANSITION_DATE_COL`](<#pudl.analysis.allocate_gen_fuel._TRANSITION_DATE_COL>)), the comparison used to detect an anomalous report ([`operator.gt`](<https://docs.python.org/3/library/operator.html#operator.gt>) for `"retired"`, [`operator.lt`](<https://docs.python.org/3/library/operator.html#operator.lt>) for `"proposed"`), and the within-report-year transition check ([`_transition_date_in_report_year`](<#pudl.analysis.allocate_gen_fuel._transition_date_in_report_year>)). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The subset of `gen_assoc` rows belonging to entirely-`operational_status` PM/ESC-group-years that reported anomalous gf-table generation, filtered to months with non-null gf-table generation. |

## `_identify_transitioning_generators(gen_assoc, operational_status)`

Identify generators whose annual status is empirically inaccurate.

Shared by [`identify_retiring_generators`](<#pudl.analysis.allocate_gen_fuel.identify_retiring_generators>) (retiring, keyed on `generator_retirement_date`) and [`identify_newly_operating_generators`](<#pudl.analysis.allocate_gen_fuel.identify_newly_operating_generators>) (newly operating, keyed on `generator_operating_date`), so the two mirror-image cases can't silently drift out of sync with each other.

A generator qualifies for a given `report_year` if ANY of the following hold:

A) the transition-date column shows the annual `operational_status` label is stale for at least one month of the year -- e.g. a generator labeled "retired" for the whole year whose `report_date <= generator_retirement_date` (it hadn't actually retired yet as of that month), or a generator labeled "proposed" whose `report_date >= generator_operating_date` (it had already started operating as of that month). This check is purely date-based, with no bound on *how* stale the label is -- a generator whose recorded transition date is decades in the past, but whose annual status was simply never updated to match, qualifies here just as readily as one that genuinely transitioned mid-year, OR B) it reports non-zero generator-specific generation data in the g table, OR C) it has non-zero generation or fuel reported in the gf table for a PM/ESC combo that is unique to that generator at the plant.

Once a generator qualifies for a report\_year, every month of that generator's data in that report\_year is kept, since the annual status label can't be trusted to isolate exactly which months are the anomalous ones.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_assoc` | `DataFrame` | table of generators with stacked energy sources and broadcasted net generation data. Output of [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>). | *required* |
| `operational_status` | `Literal['retired', 'proposed']` | the `operational_status` value identifying candidate generators (`"retired"` or `"proposed"`). Determines both the transition-date column ([`_TRANSITION_DATE_COL`](<#pudl.analysis.allocate_gen_fuel._TRANSITION_DATE_COL>)) and the comparison used to detect condition A above ([`operator.le`](<https://docs.python.org/3/library/operator.html#operator.le>) for `"retired"`, [`operator.ge`](<https://docs.python.org/3/library/operator.html#operator.ge>) for `"proposed"`). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The subset of `gen_assoc` rows belonging to qualifying generators, with every month of each qualifying generator's data retained for the report\_years it qualified in. |

## `_label_gf_unique_to_gen(gen_assoc)`

Flag rows whose plant/date/PM/ESC combo has only one generator.

A gf-table ([`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>)) record is reported at plant/prime-mover/energy-source granularity, not per generator, so a nonzero value can't always be attributed to a specific generator. When a given plant/report\_date/prime\_mover\_code/energy\_source\_code combination is only ever reported by a single generator, though, any gf-table data for that combination can only belong to that one generator.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_assoc` | `DataFrame` | table of generators with stacked energy sources and broadcasted net generation data. Output of [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | `gen_assoc` with a new boolean `gf_unique_to_gen` column, True for rows whose plant/report\_date/prime\_mover\_code/energy\_source\_code combination is reported by exactly one generator. |

## `_test_frac(gen_pm_fuel)`

Check if each of the IDX\_PM\_ESC groups frac's add up to 1.

This is used to test data expectations in an intermediate step of the allocation process, and so can't be migrated to dbt.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_pm_fuel` | `DataFrame` | table of generators with an allocation `frac` column, grouped by `IDX_PM_ESC`. Output of [`allocate_gen_fuel_by_gen_esc`](<#pudl.analysis.allocate_gen_fuel.allocate_gen_fuel_by_gen_esc>). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The subset of `IDX_PM_ESC` groups whose `frac` values don't sum to 1 (empty if none are bad). Any bad groups are also logged as a warning. |

## `_transition_date_in_report_year(operational_status, transition_date, report_year)`

Make a boolean series indicating if a generator's transition falls in `report_year`.

For `"retired"`, true if the retirement date falls on or after the start of `report_year`. For `"proposed"`, true if the operating date falls on or before the end of `report_year`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `operational_status` | `Literal['retired', 'proposed']` | the `operational_status` value identifying the kind of transition (`"retired"` or `"proposed"`). Determines whether `transition_date` is compared against the start or the end of `report_year`. | *required* |
| `transition_date` | `Series` | the date the transition actually happened (`generator_retirement_date` for `"retired"`, or `generator_operating_date` for `"proposed"`). | *required* |
| `report_year` | `Series` | the calendar year each row's `transition_date` is being checked against. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | if `operational_status` is not `"retired"` or `"proposed"`. |

Returns:

| Type | Description |
| --- | --- |
| `Series` | A boolean series, True for rows whose `transition_date` falls within `report_year`. |

## `_warn_if_missing_pms(gens)`

Log warning if there are too many null `prime_mover_code` s.

Warn if prime mover codes in gens do not match the codes in the gf table this is something that should probably be fixed in the input data see [https://github.com/catalyst-cooperative/pudl/issues/1585](<https://github.com/catalyst-cooperative/pudl/issues/1585>) set a threshold and ignore 2001 bc most errors are 2001 errors.

This is an input data quality check that can't be migrated to dbt.

## `add_missing_energy_source_codes_to_gens(gens_at_freq, gf, bf)`

Add energy\_source\_codes to gens that were found only in the gf or bf tables.

In some cases, non-zero fuel consumption and net generation is reported in the EIA-923 generation and fuel table that is associated with an energy\_source\_code that is not associated with that plant-prime mover in the gens table, which would cause these data to get dropped when these two tables are merged. To fix this, for each plant-pm, this function identifies such esc, and adds them to the `gens_at_freq` table as new energy\_source\_code columns.

## `adjust_msw_energy_source_codes(gens, gf, bf_by_gens)`

Adjusts MSW codes.

Adjust the MSW codes in gens to match those used in gf and bf.

In recent years, EIA-923 started splitting out the `MSW` (municipal\_solid\_waste) into its consitituent components `MSB` (municipal\_solid\_waste\_biogenic) and `MSN` (municipal\_solid\_nonbiogenic). However, the EIA-860 Generators table still only uses the `MSW` code.

This function identifies which MSW codes are used in the gf and bf tables and creates records to match these.

## `agg_by_generator(net_gen_fuel_alloc, by_cols=IDX_GENS, sum_cols=DATA_COLUMNS)`

Aggregate the allocated gen fuel data to the generator level.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `net_gen_fuel_alloc` | `DataFrame` | result of [`allocate_gen_fuel_by_generator_energy_source`](<#pudl.analysis.allocate_gen_fuel.allocate_gen_fuel_by_generator_energy_source>) | *required* |
| `by_cols` | `list[str]` | list of columns to use as `pandas.groupby` arg `by` | `IDX_GENS` |
| `sum_cols` | `list[str]` | Data columns from that are being aggregated via a `pandas.groupby.sum()` | `DATA_COLUMNS` |

## `allocate_bf_data_to_gens(bf, gens, bga)`

Allocates boiler fuel data to the generator level.

Distributes boiler-level data from core\_eia923\_\_monthly\_boiler\_fuel to the generator level based on the boiler-generator association table and the nameplate capacity of the connected generators.

Because fuel consumption in the core\_eia923\_\_monthly\_boiler\_fuel table is reported per boiler\_id, we must first map this data to generators using the core\_eia860\_\_assn\_boiler\_generator table. For boilers that have a 1:m or m: m relationship with generators, we allocate the reported fuel to each associated generator based on the nameplate capacity of each generator. So if boiler "1" was associated with generator A (25 MW) and generator B (75 MW), 25% of the fuel consumption would be allocated to generator A and 75% would be allocated to generator B.

## `allocate_fuel_by_gen_esc(gen_pm_fuel)`

Allocate fuel\_consumption to generators/energy\_source\_code via three methods.

There are three main types of generators:

- "all bf": generators of plants which fully report to the core\_eia923\_\_monthly\_boiler\_fuel table.
- "some bf": generators of plants which partially report to the core\_eia923\_\_monthly\_boiler\_fuel table.
- "gf only": generators of plants which do not report at all to the core\_eia923\_\_monthly\_boiler\_fuel table.

Each different type of generator needs to be treated slightly differently, but all will end up with a `frac` column that can be used to allocate the `fuel_consumed_mmbtu_gf_tbl`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_pm_fuel` | `DataFrame` | output of [`prep_allocation_fraction`](<#pudl.analysis.allocate_gen_fuel.prep_allocation_fraction>). | *required* |

## `allocate_gen_fuel_asset_factory(freq, io_manager_key=None)`

Build yearly and monthly net generation & fuel consumption allocation assets.

## `allocate_gen_fuel_by_gen_esc(gen_pm_fuel)`

Allocate net generation to generators/energy\_source\_code via three methods.

There are three main types of generators:

- "all gen": generators of plants which fully report to the `core_eia923__monthly_generation` table. This includes records that report more MWh to the `core_eia923__monthly_generation` table than to the `core_eia923__monthly_generation_fuel` table (if we did not include these records, the ).
- "some gen": generators of plants which partially report to the `core_eia923__monthly_generation` table.
- "gf only": generators of plants which do not report at all to the `core_eia923__monthly_generation` table.

Each different type of generator needs to be treated slightly differently, but all will end up with a `frac` column that can be used to allocate the `net_generation_mwh_gf_tbl`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_pm_fuel` | `DataFrame` | output of [`prep_allocation_fraction`](<#pudl.analysis.allocate_gen_fuel.prep_allocation_fraction>). | *required* |

## `allocate_gen_fuel_by_generator_energy_source(gf, bf, gen, bga, gens, freq, debug=False)`

Allocate net gen from gen\_fuel table to the generator/energy\_source\_code level.

There are two main steps here:

- associate `core_eia923__monthly_generation_fuel` table data w/ generators
- allocate `core_eia923__monthly_generation_fuel` table data proportionally

The association process happens via [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>).

The allocation process (via [`allocate_gen_fuel_by_gen_esc`](<#pudl.analysis.allocate_gen_fuel.allocate_gen_fuel_by_gen_esc>)) entails generating a fraction for each record within a `IDX_PM_ESC` group. We have two data points for generating this ratio: the net generation in the core\_eia923\_\_monthly\_generation table and the capacity from the core\_eia860\_\_scd\_generators table. The end result is a `frac` column which is unique for each combination of generator, prime\_mover, and fuel and is used to allocate the associated net generation from the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gf` | `DataFrame` | Temporally aggregated [`out_eia923__generation_fuel_combined`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia923-generation-fuel-combined>) dataframe. | *required* |
| `bf` | `DataFrame` | Temporally aggregated [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>) dataframe. | *required* |
| `gen` | `DataFrame` | Temporally aggregated [`core_eia923__monthly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation>) dataframe. | *required* |
| `bga` | `DataFrame` | [`core_eia860__assn_boiler_generator`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-assn-boiler-generator>) dataframe. | *required* |
| `gens` | `DataFrame` | [`core_eia860__scd_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators>) dataframe. | *required* |
| `freq` | `AggregationFreq` | Frequency at which the tables are aggregated temporally. | *required* |
| `debug` | `bool` | If True, return additional debugging information. | `False` |

## `associate_generator_tables(gens_at_freq, gf, gen, bf, bga)`

Associate the three tables needed to assign net gen and fuel to generators.

The [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table's data is reported at the [`IDX_PM_ESC`](<#pudl.analysis.allocate_gen_fuel.IDX_PM_ESC>) granularity. Each generator in the [`core_eia860__scd_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators>) has one `prime_mover_code`, but potentially several `energy_source_code`s that are reported in several columns. We need to reshape the generators table such that each generator has a separate record corresponding to each of its reported energy\_source\_codes, so it can be merged with the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table. We do this using [`stack_generators`](<#pudl.analysis.allocate_gen_fuel.stack_generators>) employing [`pd.DataFrame.stack`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.stack.html#pandas.DataFrame.stack>).

The stacked generators table has a primary key of `["plant_id_eia", "generator_id", "report_date", "energy_source_code"]`. The table also includes the `prime_mover_code` column to enable merges with other tables, the `capacity_mw` column which we use to determine the allocation when there is no data in the granular data tables, and the `operational_status` column which we use to remove inactive plants from the association and allocation process.

The remaining data tables are all less granular than this stacked generators table and have varying primary keys. We add suffixes to the data columns in these data tables to identify the source table before broadcast merging these data columns into the stacked generators. This broadcasted data will be used later in the allocation process.

This function also removes inactive generators so that we don't associate any net generation or fuel to those generators. See [`remove_inactive_generators`](<#pudl.analysis.allocate_gen_fuel.remove_inactive_generators>) for more details.

There are some records in the data tables that have either `prime_mover_code`s or `energy_source_code`s that do no appear in the [`core_eia860__scd_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators>) table. We employ [`_allocate_unassociated_pm_records`](<#pudl.analysis.allocate_gen_fuel._allocate_unassociated_pm_records>) to make sure those records are associated.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gens_at_freq` | `DataFrame` | [`core_eia860__scd_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators>) table with cols: [`IDX_GENS`](<#pudl.analysis.allocate_gen_fuel.IDX_GENS>) and all of the `energy_source_code` columns and expanded to the same frequency. | *required* |
| `gf` | `DataFrame` | [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) table with columns: [`IDX_PM_ESC`](<#pudl.analysis.allocate_gen_fuel.IDX_PM_ESC>) and `net_generation_mwh` and `fuel_consumed_mmbtu`. | *required* |
| `gen` | `DataFrame` | [`core_eia923__monthly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation>) table with columns: [`IDX_GENS`](<#pudl.analysis.allocate_gen_fuel.IDX_GENS>) and `net_generation_mwh`. | *required* |
| `bf` | `DataFrame` | [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>) table with columns: [`IDX_B_PM_ESC`](<#pudl.analysis.allocate_gen_fuel.IDX_B_PM_ESC>) and fuel consumption columns. | *required* |
| `bga` | `DataFrame` | [`core_eia860__assn_boiler_generator`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-assn-boiler-generator>) table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | table of generators with stacked energy sources and broadcasted net generation and fuel data from the [`core_eia923__monthly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation>) and [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) tables. There are many duplicate values in this output which will later be used in the allocation process in [`allocate_gen_fuel_by_gen_esc`](<#pudl.analysis.allocate_gen_fuel.allocate_gen_fuel_by_gen_esc>) and [`allocate_fuel_by_gen_esc`](<#pudl.analysis.allocate_gen_fuel.allocate_fuel_by_gen_esc>). |

## `distribute_annually_reported_data_to_months_if_annual(df, key_columns, data_column_name, entity_reporting_frequency_col, freq)`

Allocates annually-reported data from the gen or bf table to each month.

Certain plants only report data to the generator table and boiler fuel table on an annual basis. Whether a given entity-year is an annual reporter is determined using a two-tier hierarchy:

1. The entity-level reporting frequency code reported directly on `df` (e.g. `reporting_frequency_code_generator` or `reporting_frequency_code_boiler`), where available. This has only been reported since 2018, but is highly reliable where present: the entity-year is treated as annual if and only if this code is "A".
2. Where that's missing -- the norm prior to 2018 -- whether the entity-year's *own* reported data looks like a single annual lump sum: exactly one month with a real (non-null, non-zero) value, and every other month strictly unreported (`NaN`). A reported zero doesn't count as "unreported": filing an explicit zero for a month is itself evidence that the entity reports monthly, not annually. Where even this pattern doesn't hold, the entity-year is left untouched, i.e. we assume it reports monthly.

The plant-level `reporting_frequency_code_plant` (from `core_eia860__scd_plants`) is deliberately *not* used as a fallback here, even though it's available going back to 2008. Validated against the entity-level codes available since 2018, it turned out to be a poor proxy for entity-level reporting frequency: it is *never* populated for entities that are genuinely annual reporters (they don't report to the EIA-923 fuel receipts and cost schedule the plant-level code is sourced from at all), while carrying roughly an 11% false-positive rate against entities known to report monthly. Simply assuming every entity-year with no other signal reports monthly is already far more accurate than using this plant-level code ever was. The data-driven heuristic above improves on "assume monthly" further, by recovering most genuine annual reporters that heuristic would otherwise miss, at a very low false-positive cost.

A plant/entity-year is treated as an annual reporter if its code is "A". Entities coded "AM" report true monthly values via the annual survey form, so they are treated the same as "M" entities: their data is left untouched. The monthly values reported by annual reporters are summed to the annual level, and then distributed evenly across all 12 months.

Some annual-flagged entity-years have fewer than 12 monthly rows to begin with: [`pudl.transform.eia923._yearly_to_monthly_records`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/eia923.html#pudl.transform.eia923._yearly_to_monthly_records>) drops any month whose raw value was null, so a true annual reporter -- whose lump sum is recorded in a single raw monthly column, with the rest blank -- often only has 1 surviving row, not 12. Dividing by however many rows happen to survive (rather than a hardcoded 12) was tried and rejected: in practice that row count reflects which raw columns happened to be null, not how many months the entity actually operated, so it doesn't reliably improve on just assuming the full year. Instead, for annual-flagged entity-years with fewer than 12 rows, the missing calendar months are inserted (as empty rows) before dividing, so the total is always spread across the full year it's meant to cover, and conservation no longer depends on how many rows happened to survive upstream.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | A dataframe of either generation or boiler-fuel data, loaded from [`out_eia923__monthly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia923-monthly-generation>) or [`out_eia923__yearly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia923-yearly-generation>) and [`out_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia923-monthly-boiler-fuel>) or [`out_eia923__yearly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia923-yearly-boiler-fuel>) or respectively. Must include the column named by `entity_reporting_frequency_col`. | *required* |
| `key_columns` | `list[str]` | a list of the primary key column names, either `["plant_id_eia","boiler_id","energy_source_code"]` or `["plant_id_eia","generator_id"]` | *required* |
| `data_column_name` | `str` | the name of the data column to allocate, either "net\_generation\_mwh" or "fuel\_consumed\_mmbtu" depending on the df specified | *required* |
| `entity_reporting_frequency_col` | `str` | the name of the entity-level reporting frequency code column already present on `df`, either `reporting_frequency_code_generator` or `reporting_frequency_code_boiler`. | *required* |
| `freq` | `AggregationFreq` | frequency of input df. Must be either `YS` or `MS`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Dataframe with the annually reported generation or fuel consumption values allocated to each month. |

## `group_duplicate_keys(df)`

Catches duplicate keys in the allocated data and groups them together.

Merging `net_gen_alloc` and `fuel_alloc` together requires unique keys in each df. Sometimes the allocation process creates duplicate keys. This function identifies when this happens, and aggregates the data on these keys to remove the duplicates.

## `identify_missing_gf_escs_in_gens(gens_at_freq, gf, bf)`

Identify energy\_source\_codes that exist in gf or bf but not gens.

## `identify_newly_operating_generators(gen_assoc)`

Identify any generators whose annual "proposed" label doesn't match other reporting.

Thin wrapper around [`_identify_transitioning_generators`](<#pudl.analysis.allocate_gen_fuel._identify_transitioning_generators>) for the `"proposed"` direction (keyed on `generator_operating_date`). See that function for the qualifying conditions, the date comparison used, and the month-retention behavior.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_assoc` | `DataFrame` | table of generators with stacked energy sources and broadcasted net generation data. Output of [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The subset of `gen_assoc` rows belonging to newly operating generators. |

## `identify_proposed_groups(gen_assoc)`

Identify entirely new PM/ESC groups that are proposed but already reporting data.

See [`_identify_entirely_transitioned_groups`](<#pudl.analysis.allocate_gen_fuel._identify_entirely_transitioned_groups>) for the shared logic.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_assoc` | `DataFrame` | table of generators with stacked energy sources and broadcasted net generation data. Output of [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The subset of `gen_assoc` rows belonging to entirely-proposed PM/ESC- group-years that reported anomalous gf-table generation, filtered to months with non-null gf-table generation. |

## `identify_retired_groups(gen_assoc)`

Identify entire PM/ESC groups that have previously retired but are reporting data.

See [`_identify_entirely_transitioned_groups`](<#pudl.analysis.allocate_gen_fuel._identify_entirely_transitioned_groups>) for the shared logic.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_assoc` | `DataFrame` | table of generators with stacked energy sources and broadcasted net generation data. Output of [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The subset of `gen_assoc` rows belonging to entirely-retired PM/ESC- group-years that reported anomalous gf-table generation, filtered to months with non-null gf-table generation. |

## `identify_retiring_generators(gen_assoc)`

Identify any generators whose annual "retired" label doesn't match other reporting.

Thin wrapper around [`_identify_transitioning_generators`](<#pudl.analysis.allocate_gen_fuel._identify_transitioning_generators>) for the `"retired"` direction (keyed on `generator_retirement_date`). See that function for the qualifying conditions, the date comparison used, and the month-retention behavior.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_assoc` | `DataFrame` | table of generators with stacked energy sources and broadcasted net generation data. Output of [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The subset of `gen_assoc` rows belonging to retiring generators. |

## `manually_fix_energy_source_codes(gf)`

Reassign fuel codes that differ between gen-fuel and gens tables.

## `prep_allocation_fraction(gen_assoc)`

Prepare the associated generators for allocation.

Make flags and aggregations to prepare for the [`allocate_gen_fuel_by_gen_esc`](<#pudl.analysis.allocate_gen_fuel.allocate_gen_fuel_by_gen_esc>) and [`allocate_fuel_by_gen_esc`](<#pudl.analysis.allocate_gen_fuel.allocate_fuel_by_gen_esc>) functions.

In [`allocate_gen_fuel_by_gen_esc`](<#pudl.analysis.allocate_gen_fuel.allocate_gen_fuel_by_gen_esc>), we will break the generators out into four types - see [`allocate_gen_fuel_by_gen_esc`](<#pudl.analysis.allocate_gen_fuel.allocate_gen_fuel_by_gen_esc>) docs for details. This function adds flags for splitting the generators.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_assoc` | `DataFrame` | a table of generators that have associated w/ energy sources, prime movers and boilers - result of [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>) | *required* |

## `remove_aggregated_sentinel_value(col, scalar=20.0)`

Replace the post-aggregation sentinel values in a column with zero.

## `remove_inactive_generators(gen_assoc)`

Remove the retired generators.

We don't want to associate and later allocate net generation or fuel to generators that are retired (or proposed! or any other `operational_status` besides `existing`). However, we do want to keep the generators that report operational statuses other than `existing` but which report non-zero data despite being `retired` or `proposed`. This includes several categories of generators/plants, which come in mirror-image pairs -- retiring/retired vs. newly operating/proposed -- built from shared logic ([`_identify_transitioning_generators`](<#pudl.analysis.allocate_gen_fuel._identify_transitioning_generators>) and [`_identify_entirely_transitioned_groups`](<#pudl.analysis.allocate_gen_fuel._identify_entirely_transitioned_groups>)):

- `retiring_generators`: generators that retire mid-year, or report data on or after their retirement date despite being labeled "retired" for the whole year.
- `retired_pm_esc_groups`: entire prime\_mover/energy\_source\_code groups that supposedly retired prior to the current year but which report data. A different group at the same plant with a different (or mixed, or mid-year-transitioning) status doesn't disqualify this one, since gf-table data is reported at PM/ESC granularity and so can never be ambiguous across groups. If a group has a mix of gens which are existing and retired, they are not included in this category.
- `newly_operating_generators`: generators that become operational mid-year, or report data before their operating date despite being labeled "proposed" for the whole year, or which start reporting non-zero data despite having no known operating date yet.
- `proposed_pm_esc_groups`: entire prime\_mover/energy\_source\_code groups that have a `proposed` status but which start reporting data before their operating date, scoped per PM/ESC group for the same reason as `retired_pm_esc_groups` above. If a group has a mix of gens which are existing and proposed, they are not included in this category.

When we do not have generator-specific generation for a proposed/retired generator that is not newly operating/retiring mid-year, we can also look at whether there is generation reported for this generator in the gf table. However, if a proposed/retired generator shares its prime\_mover/energy\_source\_code group with an existing generator, it is possible that the reported generation from the gf table belongs to that other generator instead. Thus, we want to only keep proposed/retired generators where the entire PM/ESC group is proposed/retired (in which case the gf- reported generation could only come from one of the new/retired generators). If the reported gf data is for a prime\_mover / energy\_source\_code combo that is unique to the retiring/newly-operating generator, we can identify it at the generator level.

We also want to keep unassociated plants that have no `generator_id` which will be associated via [`_allocate_unassociated_pm_records`](<#pudl.analysis.allocate_gen_fuel._allocate_unassociated_pm_records>).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_assoc` | `DataFrame` | table of generators with stacked energy sources and broadcasted net generation data from the core\_eia923\_\_monthly\_generation and core\_eia923\_\_monthly\_generation\_fuel tables. Output of [`associate_generator_tables`](<#pudl.analysis.allocate_gen_fuel.associate_generator_tables>). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | `gen_assoc` filtered down to existing generators, unassociated plants, and the retiring/retired/newly-operating/proposed categories described above. |

## `scale_allocated_net_gen_fuel_by_ownership(net_gen_fuel_alloc, gens, own_eia860)`

Scale allocated net gen at the generator/energy\_source\_code level by ownership.

It can be helpful to have a table of net generation and fuel consumption at the generator/fuel-type level (i.e. the result of [`allocate_gen_fuel_by_generator_energy_source`](<#pudl.analysis.allocate_gen_fuel.allocate_gen_fuel_by_generator_energy_source>)) to be associated and scaled with all of the owners of those generators. This allows the aggregation of fuel use to the utility level.

This function uses the allocated net generation at the generator/fuel-type level, merges that with a generators table to ensure all necessary columns are available, and then feeds that table into the helper function [`scale_by_ownership`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.scale_by_ownership>) to scale generators by their owners' ownership fraction.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `net_gen_fuel_alloc` | `DataFrame` | table of allocated generation and fuel consumption at the generator, prime mover, and energy source. From [`allocate_gen_fuel_by_generator_energy_source`](<#pudl.analysis.allocate_gen_fuel.allocate_gen_fuel_by_generator_energy_source>) | *required* |
| `gens` | `DataFrame` | `core_eia860__scd_generators` table with cols: [`IDX_GENS`](<#pudl.analysis.allocate_gen_fuel.IDX_GENS>), `capacity_mw` and `utility_id_eia` | *required* |
| `own_eia860` | `DataFrame` | `core_eia860__scd_ownership` table. | *required* |

## `select_input_data(gf, bf, gen, bga, gens)`

Select only the subset of input data needed for the allocation.

This includes both selecting only a subset of columns from most input tables, and restricting the dates to those which are available in all inputs. Otherwise we end up with a bunch of NA values since the generators table has up to a year of more recent data from the EIA-860M.

## `stack_generators(gens, cat_col='energy_source_code_num', stacked_col='energy_source_code')`

Stack the generator table with a set of columns.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gens` | `DataFrame` | core\_eia860\_\_scd\_generators table with cols: [`IDX_GENS`](<#pudl.analysis.allocate_gen_fuel.IDX_GENS>) and all of the `energy_source_code` columns | *required* |
| `cat_col` | `str` | name of category column which will end up having the column names of `cols_to_stack` | `'energy_source_code_num'` |
| `stacked_col` | `str` | name of column which will end up with the stacked data from `cols_to_stack` | `'energy_source_code'` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | pandas.DataFrame: a dataframe with these columns: idx\_stack, cat\_col, stacked\_col |

## `standardize_input_frequency(bf, gens, gen, freq)`

Standardize the frequency of the input tables.

Employ [`distribute_annually_reported_data_to_months_if_annual`](<#pudl.analysis.allocate_gen_fuel.distribute_annually_reported_data_to_months_if_annual>) on the boiler fuel and generation table. Employ [`pudl.helpers.expand_timeseries`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.expand_timeseries>) on the generators table. Also use the expanded generators table to ensure the generation table has all of the generators present.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `bf` | `DataFrame` | [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>) table | *required* |
| `gens` | `DataFrame` | [`core_eia860__scd_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators>) table | *required* |
| `gen` | `DataFrame` | [`core_eia923__monthly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation>) table | *required* |
| `freq` | `AggregationFreq` | the (time) frequency at which the tables will be aggregated. | *required* |

## `test_gen_fuel_allocation(gen, net_gen_alloc, ratio=0.05)`

Does the allocated MWh differ from the granular [`core_eia923__monthly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation>)?

This test should be migrated to dbt, since it compares data from two finished outputs.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen` | `DataFrame` | the `core_eia923__monthly_generation` table. | *required* |
| `net_gen_alloc` | `DataFrame` | the allocated net generation at the [`IDX_PM_ESC`](<#pudl.analysis.allocate_gen_fuel.IDX_PM_ESC>) level | *required* |
| `ratio` | `float` | the tolerance | `0.05` |
