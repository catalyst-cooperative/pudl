# `pudl.transform.eia860m`

Module to perform data cleaning functions on EIA860m data tables.

## `logger = get_logger(__name__)`

## `_append_puerto_rico_generators(generators, puerto_rico_generators)`

Append a raw Puerto Rico EIA-860M generator page to its mainland counterpart.

EIA-860M reports Puerto Rico generators on their own spreadsheet tabs, which are extracted as separate raw assets. They are combined with the mainland pages in the same way as in [`pudl.extract.eia860m.append_eia860m`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/extract/eia860m.html#pudl.extract.eia860m.append_eia860m>).

## `core_eia860m__changelog_generators(raw_eia860m__generator_proposed, raw_eia860m__generator_existing, raw_eia860m__generator_retired, raw_eia860m__puerto_rico_generator_proposed, raw_eia860m__puerto_rico_generator_existing, raw_eia860m__puerto_rico_generator_retired)`

Changelog of EIA-860M Generators based on operating status.

The monthly reported EIA-860M tables includes existing, proposed and retired generators, with Puerto Rico generators reported on separate tabs. This table combines all monthly reported data, including Puerto Rico, and preserves the first reported record when any new information about the generator was reported.

We are not putting this table through PUDL's standard normalization process for EIA tables (see [`pudl.transform.eia.harvest_entity_tables`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/eia.html#pudl.transform.eia.harvest_entity_tables>)). EIA-860M includes provisional data reported monthly so it changes frequently compared to the more stable annually reported EIA data. If we fed all of the EIA-860M data into the harvesting process, we would get failures because the records from EIA-80m are too inconsistent for our thresholds for harvesting canonical values for entities. A ramification of this table not being harvested is that if there are any entities (generators, plants, utilities) that were only ever reported in an older EIA-860M file, there will be no record of it in the PUDL entity or SCD tables. Therefore, this asset cannot have foreign key relationships with the rest of the core EIA tables.
