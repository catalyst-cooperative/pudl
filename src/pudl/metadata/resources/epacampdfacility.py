"""Table definitions for the EPA CAMPD facility data group."""

from typing import Any

RESOURCE_METADATA: dict[str, dict[str, Any]] = {
    "core_epacampdfacility__entity_plants": {
        "description": {
            "additional_summary_text": (
                "Static attributes of EPA CAMPD facilities (plants)."
            ),
            "additional_details_text": """Harvested from the annual facility/unit
attribute snapshots. Contains the facility-level fields that are consistent across
report years: name, state, location, source category, owner/operator, and regional
identifiers. Keyed by ``plant_id_epa`` (the ORIS code).""",
        },
        "schema": {
            "fields": [
                "plant_id_epa",
                "plant_name_epa",
                "state",
                "latitude",
                "longitude",
                "source_category",
                "owner_operator",
                "epa_region",
                "nerc_region",
                "county",
                "county_code",
                "fips_code",
            ],
            "primary_key": ["plant_id_epa"],
        },
        "sources": ["epacampdfacility"],
        "field_namespace": "epacampdfacility",
        "etl_group": "epacampdfacility",
        "create_database_schema": True,
    },
    "core_epacampdfacility__scd_units": {
        "description": {
            "additional_summary_text": (
                "EPA CAMPD emissions unit attributes, by report year."
            ),
            "additional_details_text": """One row per CAMD unit-year, with unit type,
fuel, operating status, emission controls, and the associated generator IDs and
nameplate capacities. Keyed by ``(plant_id_epa, emissions_unit_id_epa, report_year)``.

The ``operating_status`` values are mapped to the CAMD codes ``OPR`` (operating),
``RET`` (retired), and ``LTCS`` (long-term cold storage).""",
        },
        "schema": {
            "fields": [
                "plant_id_epa",
                "emissions_unit_id_epa",
                "report_year",
                "unit_type",
                "primary_fuel_type",
                "secondary_fuel_type",
                "operating_status",
                "commercial_operation_date",
                "associated_stacks",
                "program_code",
                "primary_rep_info",
                "so2_phase",
                "nox_phase",
                "so2_controls",
                "nox_controls",
                "pm_controls",
                "hg_controls",
                "max_hourly_hi_rate_mmbtu_hr",
                "associated_generators_nameplate_capacity_mwe",
            ],
            "primary_key": [
                "plant_id_epa",
                "emissions_unit_id_epa",
                "report_year",
            ],
        },
        "sources": ["epacampdfacility"],
        "field_namespace": "epacampdfacility",
        "etl_group": "epacampdfacility",
        "create_database_schema": True,
    },
}
"""EPA CAMPD facility resource attributes by PUDL identifier (``resource.name``)."""
