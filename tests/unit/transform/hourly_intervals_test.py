"""Regression cases for UTC interval labels in hourly tables."""

import duckdb
import pandas as pd
import pytest

from pudl.transform.eia930 import _balance_hour_starts, _hour_starts
from pudl.transform.ferc714 import HourlyPlanningAreaDemand
from pudl.transform.gridpathratoolkit import _transform_capacity_factors


def test_ferc714_csv_xbrl_boundary():
    """Two source eras span a single UTC day at the ERCOT boundary."""
    frame = pd.DataFrame(
        {
            "respondent_id_ferc714_csv": [58, 58, None, None],
            "respondent_id_ferc714_xbrl": [None, None, "A", "A"],
            "report_date": pd.to_datetime(
                [
                    "2020-12-31 22:00",
                    "2020-12-31 23:00",
                    "2021-01-01 01:00",
                    "2021-01-01 02:00",
                ]
            ),
            "utc_offset": [pd.Timedelta("-6h")] * 4,
            "demand_mwh": [45475.0, 44504.0, 43719.849616, 43321.050347],
        }
    )
    actual = HourlyPlanningAreaDemand.construct_utc_datetime(frame.copy())
    assert actual["datetime_utc"].tolist() == list(
        pd.date_range("2021-01-01 04:00", periods=4, freq="h")
    )
    assert actual["demand_mwh"].equals(frame["demand_mwh"])
    assert actual["report_date"].equals(frame["report_date"])


@pytest.mark.parametrize("both_present", [True, False])
def test_ferc714_rejects_ambiguous_source(both_present):
    """Neither missing IDs nor already filled IDs identify a source."""
    frame = pd.DataFrame(
        {
            "respondent_id_ferc714_csv": [1 if both_present else None],
            "respondent_id_ferc714_xbrl": ["A" if both_present else None],
        }
    )
    with pytest.raises(AssertionError, match="native respondent ID"):
        HourlyPlanningAreaDemand.construct_utc_datetime(frame)


def test_eia930_balance_and_other_pages_agree():
    """All three EIA-930 pages map raw midnight back to the prior day."""
    source = pd.DataFrame(
        {
            "datetime_utc": pd.to_datetime(
                ["2021-01-01 00:00", "2024-03-01 00:00", None]
            ),
            "demand_mwh": [11, 12, 13],
        }
    )
    before = source.copy()
    expected = pd.to_datetime(["2020-12-31 23:00", "2024-02-29 23:00", None])
    with duckdb.connect() as conn:
        balance = _balance_hour_starts(conn.from_df(source)).df()
    for actual in [balance, _hour_starts(source)]:
        pd.testing.assert_series_equal(
            actual["datetime_utc"],
            pd.Series(expected),
            check_names=False,
            check_dtype=False,
        )
        assert actual["demand_mwh"].tolist() == [11, 12, 13]
    pd.testing.assert_frame_equal(source, before)


def test_gridpath_hour_endings():
    """The first and last Pacific Standard Time hours start at 08 and 07 UTC."""
    profiles = pd.DataFrame(
        {
            "year": [2020] * 2,
            "month": [12] * 2,
            "day": [31] * 2,
            "hour": [1, 24],
            "solar": [0.1, 0.2],
        }
    )
    actual = _transform_capacity_factors(profiles, pd.Timedelta("-8h"))
    assert actual["datetime_utc"].tolist() == [
        pd.Timestamp("2020-12-31 08:00"),
        pd.Timestamp("2021-01-01 07:00"),
    ]
    assert actual["capacity_factor"].tolist() == [0.1, 0.2]


@pytest.mark.parametrize("hour", [0, 1.5, 25, None])
def test_gridpath_rejects_unexpected_hour(hour):
    """Stop when incoming data no longer uses whole hour endings."""
    profile = pd.DataFrame(
        {"year": [2022], "month": [6], "day": [11], "hour": [hour], "wind": [0.1]}
    )
    with pytest.raises(AssertionError, match="GridPath hour endings"):
        _transform_capacity_factors(profile, pd.Timedelta("-8h"))
