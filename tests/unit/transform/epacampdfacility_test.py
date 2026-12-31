"""Unit tests for the pudl.transform.epacampdfacility module."""

import pandas as pd
import pytest

import pudl.transform.epacampdfacility as epacampd


def _plant_df(rows: list[dict]) -> pd.DataFrame:
    """Build a plant-attribute DataFrame, filling static columns with defaults."""
    defaults = {
        "plant_name_epa": "Plant",
        "state": "AL",
        "state_id_fips": "01",
        "county": "Mobile",
        "county_id_fips": "01097",
        "latitude": 30.0,
        "longitude": -88.0,
        "source_category": "Electric Utility",
        "epa_region_name": "southeast",
        "nerc_region": "SERC",
    }
    cols = ["plant_id_epa", "report_year", *epacampd.STATIC_PLANT_COLS]
    return pd.DataFrame([{**defaults, **row} for row in rows], columns=cols)


def test_harvest_plants_is_lossless():
    """The harvest keeps the latest non-null value and never drops a value."""
    df = _plant_df(
        [
            {"plant_id_epa": 1, "report_year": 2000, "plant_name_epa": "Old Name"},
            {"plant_id_epa": 1, "report_year": 2001, "plant_name_epa": None},
            {"plant_id_epa": 1, "report_year": 2002, "plant_name_epa": "New Name"},
            {"plant_id_epa": 2, "report_year": 2000, "plant_name_epa": None},
            {"plant_id_epa": 2, "report_year": 2001, "plant_name_epa": None},
        ]
    )
    plants = epacampd._harvest_plants(df).set_index("plant_id_epa")

    # Latest non-null value wins, even when a later year is null.
    assert plants.loc[1, "plant_name_epa"] == "New Name"
    # A plant with no non-null value for a field stays null.
    assert pd.isna(plants.loc[2, "plant_name_epa"])
    # Fields with a single non-null value are preserved.
    assert plants.loc[2, "latitude"] == 30.0


def test_plant_value_conflicts():
    """Conflicts are counted per field, ignoring nulls and duplicates."""
    df = _plant_df(
        [
            {"plant_id_epa": 1, "report_year": 2000, "plant_name_epa": "A"},
            {"plant_id_epa": 1, "report_year": 2001, "plant_name_epa": "B"},
            {"plant_id_epa": 2, "report_year": 2000, "plant_name_epa": "C"},
            {"plant_id_epa": 2, "report_year": 2001, "plant_name_epa": "C"},
        ]
    )
    conflicts = epacampd._plant_value_conflicts(df)

    assert conflicts["plant_name_epa"] == 1  # only plant 1 changed
    assert conflicts["state"] == 0


def test_validate_harvest_raises_on_invariant_change():
    """A change in an invariant field raises an AssertionError."""
    df = _plant_df(
        [
            {"plant_id_epa": 1, "report_year": 2000, "latitude": 30.0},
            {"plant_id_epa": 1, "report_year": 2001, "latitude": 31.0},
        ]
    )
    with pytest.raises(AssertionError, match="latitude"):
        epacampd._validate_harvest(df)


def test_clean_unit_type():
    """Date annotations are stripped; type changes keep the old type."""
    assert (
        epacampd._clean_unit_type("Combustion turbine (Started May 04, 2010)")
        == "combustion_turbine"
    )
    assert epacampd._clean_unit_type("Combined cycle") == "combined_cycle"
    # Type change: keep the old type (the "(Ended ...)" part).
    assert (
        epacampd._clean_unit_type(
            "Cell burner boiler (Ended May 18, 2010), "
            "Dry bottom wall-fired boiler (Started May 18, 2010)"
        )
        == "cell_burner_boiler"
    )
    # Reversed order still resolves to the old type.
    assert (
        epacampd._clean_unit_type(
            "Combined cycle (Started Apr 01, 2013), "
            "Combustion turbine (Ended Apr 01, 2013)"
        )
        == "combustion_turbine"
    )
    # Old type carrying both start and end annotations.
    assert (
        epacampd._clean_unit_type(
            "Combustion turbine (Started Mar 01, 1999) (Ended Apr 24, 1999), "
            "Combined cycle (Started Apr 24, 1999)"
        )
        == "combustion_turbine"
    )
    # New type reported without an annotation.
    assert (
        epacampd._clean_unit_type(
            "Combined cycle, Combustion turbine (Ended Jan 01, 2005)"
        )
        == "combustion_turbine"
    )
    assert pd.isna(epacampd._clean_unit_type(pd.NA))


def test_snake_case():
    """Human-readable strings are converted to snake_case."""
    assert epacampd._snake_case("Phase 2") == "phase_2"
    assert epacampd._snake_case("Opt-In") == "opt_in"
    assert epacampd._snake_case("Early Election") == "early_election"
    assert epacampd._snake_case("Tangentially-fired") == "tangentially_fired"
    assert pd.isna(epacampd._snake_case(pd.NA))
