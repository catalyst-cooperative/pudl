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
    #
    # plant_id_epa 63628's EIA plant ID also changes between report years (#5777):
    # 2018's data should match against 2018's native mapping (2953), and 2019's data
    # should match against the mapping that applies from 2019 onward (63628).
    cems_test_df = pl.DataFrame(
        {
            "plant_id_epa": [2713, 3, 10, 1111, 63628, 63628],
            "emissions_unit_id_epa": ["01A", "1", "2", "no-match", "5A-1", "5A-1"],
            "year": [2020, 2020, 2020, 2020, 2018, 2019],
        }
    )
    crosswalk_test_df = pl.DataFrame(
        {
            "plant_id_epa": [2713, 3, 10, 63628, 63628],
            "plant_id_eia": [58697, 3, 10, 2953, 63628],
            "emissions_unit_id_epa": ["01A", "1", "2", "5A-1", "5A-1"],
            "report_year": [2020, 2020, 2020, 2018, 2019],
        }
    )
    # The harmonize_eia_epa_orispl function should create a new column for the
    # official plant_id_eia values and the combined id values for instances
    # where there is no match for the the plant_id_epa/emissions_unit_id_epa
    # combination, matched against each row's own report_year.
    expected_df = pl.DataFrame(
        {
            "plant_id_epa": [2713, 3, 10, 1111, 63628, 63628],
            "emissions_unit_id_epa": ["01A", "1", "2", "no-match", "5A-1", "5A-1"],
            "year": [2020, 2020, 2020, 2020, 2018, 2019],
            "plant_id_eia": [58697, 3, 10, 1111, 2953, 63628],
        }
    )
    actual_df = (
        epacems.harmonize_eia_epa_orispl(cems_test_df.lazy(), crosswalk_test_df.lazy())
    ).collect()
    assert expected_df.equals(actual_df)


def test_validate_crosswalk_uniqueness_allows_cross_year_difference():
    """A mapping is allowed to genuinely differ between report years.

    This mirrors plant_id_epa 63628's EIA plant ID changing from 2953 (2018) to
    63628 (2019+, #5777) -- that's a per-year difference, not a conflict, so
    validation (grouped by report_year when present, see
    :func:`epacems._validate_crosswalk_uniqueness`) should not raise.
    """
    crosswalk = pl.DataFrame(
        {
            "plant_id_epa": [63628, 63628],
            "plant_id_eia": [2953, 63628],
            "emissions_unit_id_epa": ["5A-1", "5A-1"],
            "report_year": [2018, 2019],
        }
    )
    epacems._validate_crosswalk_uniqueness(crosswalk)


def test_validate_crosswalk_uniqueness_raises_on_within_year_conflict():
    """A real conflict within a single report_year should still fail loudly.

    If two different plant_id_eia values are mapped to the same EPA unit within
    the *same* year, that's a genuine data problem, not a year-to-year
    difference, and should keep raising.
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
        epacems._validate_crosswalk_uniqueness(crosswalk)
