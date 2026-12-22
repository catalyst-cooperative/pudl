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
report years.""",
        },
        "schema": {
            "fields": [
                "plant_id_epa",
                "plant_name_epa",
                "state",
                "state_id_fips",
                "county",
                "county_id_fips",
                "latitude",
                "longitude",
                "source_category",
                "epa_region_name",
                "nerc_region",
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
                "owner_operator",
                "so2_phase",
                "nox_phase",
                "so2_controls",
                "nox_controls",
                "pm_controls",
                "hg_controls",
                "max_hourly_hi_rate_mmbtu_hr",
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
    "core_epacampdfacility__scd_generators": {
        "description": {
            "additional_summary_text": (
                "EPA CAMPD generator nameplate capacities, by report year."
            ),
        },
        "schema": {
            "fields": [
                "plant_id_epa",
                "generator_id_epa",
                "report_year",
                "nameplate_capacity_mw",
            ],
            "primary_key": [
                "plant_id_epa",
                "generator_id_epa",
                "report_year",
            ],
        },
        "sources": ["epacampdfacility"],
        "field_namespace": "epacampdfacility",
        "etl_group": "epacampdfacility",
        "create_database_schema": True,
    },
    "core_epacampdfacility__assn_unit_generator": {
        "description": {
            "additional_summary_text": (
                "Association between EPA CAMD units and generators."
            ),
        },
        "schema": {
            "fields": [
                "plant_id_epa",
                "emissions_unit_id_epa",
                "generator_id_epa",
                "report_year",
            ],
            "primary_key": [
                "plant_id_epa",
                "emissions_unit_id_epa",
                "generator_id_epa",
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
