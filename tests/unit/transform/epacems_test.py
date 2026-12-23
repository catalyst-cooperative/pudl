"""Unit tests for the pudl.transform.epacems module."""

import polars as pl
import pytest

import pudl.transform.epacems as epacems


def test_harmonize_eia_epa_orispl():
    """Make sure that incorrect EPA ORISPL codes are fixed."""
    # The test df includes a value for plant_id_epa whose value for plant_id_eia
    # is different. Because the crosswalk gets trancated for the short tests based
    # on available plant/gen and plant/boiler keys, not all of the plant ids are
    # included. I had to find an example (2713-->58697) that would exist in the
    # version of the crosswalk created by the fast etl (i.e. the last few years).
    cems_test_df = pl.DataFrame(
        {
            "plant_id_epa": [2713, 3, 10, 1111],
            "emissions_unit_id_epa": ["01A", "1", "2", "no-match"],
        }
    )
    crosswalk_test_df = pl.DataFrame(
        {
            "plant_id_epa": [2713, 3, 10],
            "plant_id_eia": [58697, 3, 10],
            "emissions_unit_id_epa": ["01A", "1", "2"],
        }
    )
    # The harmonize_eia_epa_orispl function should create a new column for the
    # official plant_id_eia values and the combined id values for instances
    # where there is no match for the the plant_id_epa/emissions_unit_id_epa
    # combination.
    expected_df = pl.DataFrame(
        {
            "plant_id_epa": [2713, 3, 10, 1111],
            "emissions_unit_id_epa": ["01A", "1", "2", "no-match"],
            "plant_id_eia": [58697, 3, 10, 1111],
        }
    )
    actual_df = (
        epacems.harmonize_eia_epa_orispl(cems_test_df.lazy(), crosswalk_test_df.lazy())
    ).collect()
    assert expected_df.equals(actual_df)


def test_crosswalk_for_report_year_resolves_known_conflict_without_crashing():
    """A per-year slice should see one unambiguous value, even for a plant whose
    mapping genuinely changed between report years.

    This mirrors plant_id_epa 63628's EIA plant ID changing from 2953 (2018) to
    63628 (2019+, #5777): each year's own report_year slice should return that
    year's single correct value, not raise or silently collapse to one answer
    shared across both years, since _crosswalk_for_report_year is how CEMS/MATS now
    join against the annual core_epa__assn_eia_epacamd table.
    """
    crosswalk = pl.DataFrame(
        {
            "plant_id_epa": [63628, 63628],
            "plant_id_eia": [2953, 63628],
            "emissions_unit_id_epa": ["5A-1", "5A-1"],
            "report_year": [2018, 2019],
        }
    )
    assert epacems._crosswalk_for_report_year(crosswalk, 2018).to_dicts() == [
        {"plant_id_epa": 63628, "plant_id_eia": 2953, "emissions_unit_id_epa": "5A-1"}
    ]
    assert epacems._crosswalk_for_report_year(crosswalk, 2019).to_dicts() == [
        {"plant_id_epa": 63628, "plant_id_eia": 63628, "emissions_unit_id_epa": "5A-1"}
    ]


def test_crosswalk_for_report_year_raises_on_within_year_conflict():
    """A real conflict within a single report_year should still fail loudly.

    _crosswalk_for_report_year only resolves conflicts that are resolved by
    selecting a single report_year -- if two different plant_id_eia values are
    mapped to the same EPA unit within the *same* year, that's a genuine data
    problem, not a year-to-year difference, and should keep raising.
    """
    crosswalk = pl.DataFrame(
        {
            "plant_id_epa": [63628, 63628],
            "plant_id_eia": [2953, 63628],
            "emissions_unit_id_epa": ["5A-1", "5A-1"],
            "report_year": [2018, 2018],
        }
    )
    with pytest.raises(AssertionError, match="more than one plant_id_eia"):
        epacems._crosswalk_for_report_year(crosswalk, 2018)
