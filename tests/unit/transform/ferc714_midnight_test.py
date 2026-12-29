"""Regression cases for FERC 714 date-only instants (issue #5905)."""

import pandas as pd
import pytest

from pudl.settings import Ferc714DataConfig
from pudl.transform.ferc714 import HourlyPlanningAreaDemand


@pytest.mark.parametrize("dtype", ["string", "string[pyarrow]"])
def test_midnight_forms(dtype: str) -> None:
    """Distinguish midnight at the beginning and end of leap day."""
    cls = HourlyPlanningAreaDemand
    values = [
        "2024-02-29",
        "2024-02-29T00:00:00",
        "2024-02-29T24:00:00",
        "2024-02-29T23:59:59",
        "2024-02-29T13:00:00",
        "2024-03-01T00:00:00",
    ]
    df = pd.DataFrame({"report_date": pd.Series(values, dtype=dtype)})
    cleaned = df.pipe(cls.convert_dates_to_zero_offset_hours_xbrl).pipe(
        cls.convert_dates_to_zero_seconds_xbrl
    )
    start = pd.Timestamp("2024-02-29")
    end = pd.Timestamp("2024-03-01")
    assert cleaned.report_date.tolist() == [
        end,
        start,
        end,
        end,
        start + pd.Timedelta(hours=13),
        end,
    ]


def test_last_filing_midnight() -> None:
    """Keep the last interval and exclude instants beyond that boundary."""
    year = max(Ferc714DataConfig().xbrl_years)
    df = pd.DataFrame(
        {
            "report_date": [f"{year}-12-31", f"{year + 1}-01-01T01:00:00"],
            "report_year": year,
        }
    )
    cls = HourlyPlanningAreaDemand
    cleaned = df.pipe(cls.convert_dates_to_zero_offset_hours_xbrl).pipe(
        cls.spot_fix_records_xbrl
    )
    assert cleaned.report_date.tolist() == [pd.Timestamp(year + 1, 1, 1)]
    assert cleaned.report_year.tolist() == [year]


def test_invalid_hour24() -> None:
    """Do not silently advance malformed times."""
    frame = pd.DataFrame({"report_date": ["2024-02-29T24:10:00"]})
    with pytest.raises(ValueError):
        HourlyPlanningAreaDemand.convert_dates_to_zero_offset_hours_xbrl(frame)


def test_partial_hour() -> None:
    """Only convert the very last second of the day."""
    cls = HourlyPlanningAreaDemand
    frame = pd.DataFrame({"report_date": ["2024-02-29T21:59:59"]})
    with pytest.raises(AssertionError, match="whole-hour"):
        frame.pipe(cls.convert_dates_to_zero_offset_hours_xbrl).pipe(
            cls.convert_dates_to_zero_seconds_xbrl
        )
