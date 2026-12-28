"""Definitions for the glue/crosswalk tables that connect data groups."""

from typing import Any

RESOURCE_METADATA: dict[str, dict[str, Any]] = {
    "core_epa__assn_eia_epacamd": {
        "description": {
            "additional_summary_text": "EPA units and EIA plants, boilers, and generators.",
            "additional_details_text": """This crosswalk table comes from the
PUDL fork of the EPA camd-eia-crosswalk Github repo:
https://github.com/catalyst-cooperative/camd-eia-crosswalk-latest.

The camd-eia-crosswalk README and our Data Source documentation page on
:doc:`../data_sources/epacems` depict the complicated relationship between EIA and EPA
data, specifically the nature of EPA vs. EIA "units" and the level of granularity that
one can connect the two sources.

The original EPA crosswalk runs on 2018 EIA data. We adapted the crosswalk code to run on
each new year of EIA data, capturing changes in plant information over time.

``report_year`` covers every year EIA-860 and EPA CEMS both report data (currently
2001-2025), not just the years we've so far re-run EPA's crosswalk-matching code
against (currently 2018-2024): years outside that native range are
backfilled/forward-filled from the nearest native year's matches, while the native
years are left completely unchanged. See
:doc:`../dev/pudl_id_mapping` for details.

A small, reviewed table of manual corrections is also layered on top of the
automated matches, to fix known gaps and errors that better matching logic alone
can't resolve. See the "Manual override table" section of
:doc:`../dev/pudl_id_mapping` for its format and validation.

Our version of the crosswalk clarifies some of the column names and removes unmatched
rows. The :func:`pudl.dagster.assets.core.glue.core_epa__assn_eia_epacamd` function doc strings explain
what changes are made from the EPA's version.""",
        },
        "schema": {
            "fields": [
                "report_year",
                "plant_id_epa",
                "emissions_unit_id_epa",
                "generator_id_epa",
                "plant_id_eia",
                "boiler_id",
                "generator_id",
            ],
        },
        "field_namespace": "glue",
        "etl_group": "glue",
        "sources": ["epacamd_eia"],
    },
    "core_epa__assn_eia_epacamd_subplant_ids": {
        "description": {
            "additional_summary_text": "EPA units and EIA units/generators, at the subplant level.",
            "additional_primary_key_text": """The primary keys would have been: plant_id_eia, generator_id, subplant_id and emissions_unit_id_epa, but there are some null records in the generator_id column. Every EPA CAMD unit is successfully mapped to an EIA generator; the ~1.5 percent of records with a null generator_id are EIA generators added for coverage (see :func:`pudl.dagster.assets.core.glue.core_epa__assn_eia_epacamd_subplant_ids`) that have no corresponding EPA CAMD unit at all, i.e. they don't report to CEMS.""",
            "additional_details_text": """This table is an augmented version of the core_epa__assn_eia_epacamd
crosswalk table which initially comes from the EPA's Github repo camd-eia-crosswalk:
https://github.com/USEPA/camd-eia-crosswalk.

This table identifies subplants within plant_ids, which are the smallest coherent units
for aggregation. A plant_id refers to a legal entity that often contains multiple distinct
power plants, even of different technology or fuel types.

EPA CEMS data combines information from several parts of a power plant:

* emissions from smokestacks
* fuel use from combustors
* electricity production from generators

But smokestacks, combustors, and generators can be connected in complex, many-to-many
relationships. This complexity makes attribution difficult for, as an example,
allocating pollution to energy producers. Furthermore, heterogeneity within plant_ids
make aggregation to the parent entity difficult or inappropriate.

This table inherits from the EPA's crosswalk, the IDs from EPA CAMD
core_epacems__hourly_emissions table itself, the core_eia860__assn_boiler_generator table and the
core_eia860__scd_generators table. While the core_epa__assn_eia_epacamd table is the core backbone of the table,
EPA CAMD IDs ensure there is complete coverage of EPA CAMD reporting units. The EIA 860
table addition ensures there is also complete coverage of those units as well.

For more information about the how this subplant_id is made, see the documentation for
:func:`pudl.dagster.assets.core.glue.make_subplant_ids`.

Unlike core_epa__assn_eia_epacamd, this table has no ``report_year`` column:
``subplant_id`` assignments don't vary by year. The subplant graph is built once from
a single, year-agnostic collapse of the crosswalk, rather than rebuilt independently
per year -- rebuilding it per year was found to renumber subplants unrelated to any
real year-to-year change, since subplant_id numbering depends on the full set of
connections seen at a plant. See :doc:`../dev/pudl_id_mapping` for details, including
a known limitation this creates for the small number of units whose mapping
legitimately differs across years, and the manual override table layered on top of
core_epa__assn_eia_epacamd that this table inherits, which closes gaps where an EPA
CEMS unit otherwise has no automated match at all.

But by analyzing the relationships between combustors and generators,
as provided in the core_epa__assn_eia_epacamd crosswalk, we can identify distinct power plants.
These are the smallest coherent units of aggregation.""",
        },
        "schema": {
            "fields": [
                "plant_id_eia",
                "plant_id_epa",
                "subplant_id",
                "unit_id_pudl",
                "emissions_unit_id_epa",
                "generator_id",
            ],
        },
        "field_namespace": "glue",
        "etl_group": "glue",
        "sources": ["epacamd_eia"],
    },
}
"""PUDL-specific resource attributes by PUDL identifier (``resource.name``).

Keys are in alphabetical order.

See :func:`pudl.metadata.helpers.build_foreign_keys` for the expected format of
``foreign_key_rules``.
"""
