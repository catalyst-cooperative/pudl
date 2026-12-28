"""Unit tests for the pudl.transform.vcerare module."""

import datetime as dt

import pandas as pd
import polars as pl
import pytest

import pudl.transform.vcerare as vcerare


def test_standardize_census_names():
    """Make sure that census names are correctly standardized."""
    # Testing the following cases:
    # 1) rename
    # 2) no rename because the match is identical
    # 3) no rename because there's no match in the census data
    census_test_df = pd.DataFrame(
        {
            "county_id_fips": ["01001", "04002", "04003", "54003", "16004", "09025"],
            "area_name": [
                "St. John's Parish",  # Check overwrite
                "Totally Different St. John's",  # Check overwrite with same VCE name, different state
                "Example County",  # Check overwrite
                "Correctly Named County",  # Check overwrite
                "Real Fake",  # Check non-overwrite of identical county
                "Irrelevant County",  # Check that other census data isn't joined
            ],
            "state": ["AL", "AZ", "AZ", "WV", "ID", "PR"],
        }
    )
    vce_fips_test_df = pd.DataFrame(
        {
            "FIPS": ["01001", "04002", "04003", "54003", "16004", "25005"],
            "county_state_names": [
                "saint_johns_alabama",
                "saint_johns_arizona",
                "example_bad_arizona",
                "incorrectly_named_west_virginia",
                "real_fake_idaho",
                "another_massachusetts",  # Check what happens when there's no corresponding Census data
            ],
            "lat county": [1.1, 1.2, 1.2, 1.3, 1.4, 1.5],
            "long county": [0.0, 0.1, 0.1, 0.2, 0.3, 0.4],
        }
    )
    # The standardize_census_names function should overwrite the place name where the
    # census data contains county or parish data.
    expected_df = pd.DataFrame(
        {
            "county_state_names": pd.Categorical(
                values=[
                    "saint_johns_alabama",
                    "saint_johns_arizona",
                    "example_bad_arizona",
                    "incorrectly_named_west_virginia",
                    "real_fake_idaho",
                    "another_massachusetts",
                ]
            ),
            "latitude": [1.1, 1.2, 1.2, 1.3, 1.4, 1.5],
            "longitude": [0.0, 0.1, 0.1, 0.2, 0.3, 0.4],
            "county_id_fips": ["01001", "04002", "04003", "54003", "16004", "25005"],
            "state": pd.Categorical(["AL", "AZ", "AZ", "WV", "ID", "MA"]),
            "place_name": pd.Categorical(
                [
                    "st. john's",
                    "totally different st. john's",
                    "example",
                    "correctly named",
                    "real fake",
                    "another",
                ]
            ),
        }
    )

    vce_fips_test_df = vcerare._prep_lat_long_fips_df(vce_fips_test_df)
    actual_df = vcerare._standardize_census_names(vce_fips_test_df, census_test_df)

    # Ignore ordering of categoricals
    pd.testing.assert_frame_equal(
        expected_df, actual_df, check_dtype=False, check_categorical=False
    )


def _integer_hour_lf(report_year: int, n_hours: int) -> pl.LazyFrame:
    """Build a minimal capacity factor table with an integer hour_of_year column."""
    return pl.LazyFrame(
        {
            "hour_of_year": list(range(1, n_hours + 1)),
            "report_year": [report_year] * n_hours,
            "capacity_factor_solar_pv": [0.0] * n_hours,
        }
    )


def _datetime_hour_lf(report_year: int, n_hours: int) -> pl.LazyFrame:
    """Build a minimal capacity factor table with a datetime hour_of_year column."""
    start = dt.datetime(report_year, 1, 1)
    return pl.LazyFrame(
        {
            "hour_of_year": [start + dt.timedelta(hours=i) for i in range(n_hours)],
            "report_year": [report_year] * n_hours,
            "capacity_factor_solar_pv": [0.0] * n_hours,
        }
    )


def test_check_for_valid_counties_passes():
    """A wide table whose place-name columns are all in the FIPS table passes."""
    clean_fips_df = pd.DataFrame(
        {"county_state_names": ["adams_washington", "asotin_washington"]}
    )
    lf = pl.LazyFrame(
        {
            "hour_of_year": [1],
            "report_year": [2024],
            "adams_washington": [0.0],
            "asotin_washington": [0.0],
        }
    )
    result = vcerare._check_for_valid_counties(lf, clean_fips_df, "solar_pv")
    assert result.collect_schema().names() == lf.collect_schema().names()


def test_check_for_valid_counties_raises_on_unexpected_place_name():
    """A place-name column missing from the FIPS table raises AssertionError."""
    clean_fips_df = pd.DataFrame({"county_state_names": ["adams_washington"]})
    lf = pl.LazyFrame(
        {
            "hour_of_year": [1],
            "report_year": [2024],
            "adams_washington": [0.0],
            "not_a_real_county": [0.0],
        }
    )
    with pytest.raises(AssertionError, match="not_a_real_county"):
        vcerare._check_for_valid_counties(lf, clean_fips_df, "solar_pv")


@pytest.mark.parametrize(
    ("lf", "year", "last_datetime"),
    [
        # Non-leap year, integer hours: Dec 31 is kept, nothing clipped.
        (
            _integer_hour_lf(2023, 8760),
            2023,
            dt.datetime(2023, 12, 31, 23),
        ),
        # Leap year, integer hours already omitting Dec 31: nothing to clip.
        (
            _integer_hour_lf(2020, 8760),
            2020,
            dt.datetime(2020, 12, 30, 23),
        ),
        # Leap year, datetime hours including Dec 31 (8784): Dec 31 is clipped.
        (
            _datetime_hour_lf(2024, 8784),
            2024,
            dt.datetime(2024, 12, 30, 23),
        ),
        # Non-leap year, datetime hours (8760): nothing to clip.
        (
            _datetime_hour_lf(2025, 8760),
            2025,
            dt.datetime(2025, 12, 31, 23),
        ),
    ],
)
def test_add_time_cols(lf, year, last_datetime):
    """_add_time_cols yields exactly 8760 hours per year across input formats."""
    result = vcerare._add_time_cols(lf, "solar_pv", year).collect()

    assert result.height == 8760
    assert result["hour_of_year"].min() == 1
    assert result["hour_of_year"].max() == 8760
    assert result["hour_of_year"].dtype == pl.Int32
    assert result["datetime_utc"].max() == last_datetime


@pytest.mark.parametrize(
    ("lf_name", "year", "expected"),
    [
        ("offshore_wind", 2017, [None, None]),
        ("offshore_wind", 2019, [0.0, 0.0]),
        ("onshore_wind", 2017, [0.0, 0.0]),
    ],
)
def test_null_all_zero_offshore_wind(lf_name, year, expected):
    """Only the known all-zero years of offshore wind data are nulled."""
    cf_col = f"capacity_factor_{lf_name}"
    result = vcerare._null_all_zero_offshore_wind(
        pl.LazyFrame({cf_col: [0.0, 0.0]}), lf_name, year
    ).collect()

    assert result[cf_col].to_list() == expected
    assert result[cf_col].dtype == pl.Float64


def test_null_all_zero_offshore_wind_raises_on_corrected_data():
    """Nonzero values in a year we expect to be all zeros raise AssertionError."""
    lf = pl.LazyFrame({"capacity_factor_offshore_wind": [0.0, 0.5]})
    with pytest.raises(AssertionError, match="Found 1 nonzero"):
        vcerare._null_all_zero_offshore_wind(lf, "offshore_wind", 2016)
