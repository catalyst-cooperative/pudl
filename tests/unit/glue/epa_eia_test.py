"""Tests for the deterministic EPA-EIA crosswalk matching logic."""

import pandas as pd

import pudl.glue.epa_eia as epa_eia


def test_special_char():
    """Non-word characters are removed and the result is uppercased."""
    assert epa_eia.special_char("un14") == "UN14"
    assert epa_eia.special_char("CT 2A") == "CT2A"
    assert epa_eia.special_char("CT-1") == "CT1"
    assert pd.isna(epa_eia.special_char(pd.NA))


def test_to_numeric():
    """Numeric strings are canonicalized; non-numeric strings are unchanged."""
    assert epa_eia.to_numeric("002") == "2"
    assert epa_eia.to_numeric("2") == "2"
    assert epa_eia.to_numeric("ABC1") == "ABC1"
    assert pd.isna(epa_eia.to_numeric(pd.NA))


def test_leading_letters():
    """Leading letters are stripped, keeping a trailing number or number+letter."""
    assert epa_eia.leading_letters("CT1A") == "1A"
    assert epa_eia.leading_letters("SGT1") == "1"
    assert epa_eia.leading_letters("GEN1A") == "1A"
    assert epa_eia.leading_letters("123ABC") == "123ABC"
    assert epa_eia.leading_letters("No 5") == "5"
    assert pd.isna(epa_eia.leading_letters(pd.NA))


def test_match_generators():
    """CAMD units match EIA generators across the four ID-modifier substeps."""
    camd = pd.DataFrame(
        {
            "plant_id_epa": [1, 1, 1, 2],
            "emissions_unit_id_epa": ["A", "B", "C", "D"],
            "generator_id_epa": ["1", "2", "CT-1", "3"],
        }
    )
    eia_gen = pd.DataFrame(
        {
            "plant_id_eia": [1, 1, 1, 2],
            "generator_id": ["1", "02", "CT1", "3"],
            "mod_eia_plant_id": [1, 1, 1, 2],
        }
    )
    matches = epa_eia.match_generators(camd, eia_gen)

    # "1" matches exactly; "2" matches "02" via to_numeric; "CT-1" matches
    # "CT1" via special_char; "3" matches exactly.
    assert len(matches) == 4
    assert set(matches["match_type_gen"]) == {
        f"{epa_eia.GEN_LABEL}a: Exact match",
        f"{epa_eia.GEN_LABEL}b: Modify IDs; remove special chars",
        f"{epa_eia.GEN_LABEL}c: Modify IDs; convert to numeric",
    }


def test_match_boilers():
    """CAMD units match EIA boilers on (plant, unit=boiler, generator)."""
    camd = pd.DataFrame(
        {
            "plant_id_epa": [1, 1],
            "emissions_unit_id_epa": ["A", "2"],
            "generator_id_epa": ["1", "2"],
        }
    )
    eia_boiler = pd.DataFrame(
        {
            "plant_id_eia": [1, 1],
            "boiler_id": ["A", "02"],
            "generator_id": ["1", "2"],
            "mod_eia_plant_id": [1, 1],
        }
    )
    matches = epa_eia.match_boilers(camd, eia_boiler)

    # "A" matches exactly; "2" matches "02" via to_numeric.
    assert len(matches) == 2
    assert set(matches["match_type_boiler"]) == {
        f"{epa_eia.BOILER_LABEL}a: Exact match",
        f"{epa_eia.BOILER_LABEL}c: Modify IDs; convert to numeric",
    }
