"""Unit tests for RUS Form 7 transforms."""

import pandas as pd
import pytest

from pudl.transform.rus7 import _core_rus7__yearly_service_interruptions


@pytest.mark.parametrize("year, expected", [(2006, 90), (2007, 90), (2008, 1.5)])
def test_saidi_minutes(year: int, expected: float) -> None:
    """Part G reported hours per consumer until the switch to minutes in 2008."""
    raw = pd.DataFrame(
        {
            "borrower_id_rus": ["AK0001"],
            "borrower_name_rus": ["Example"],
            "report_year": [year],
            "report_month": [12],
            "planned_annual_saidi_minutes": [1.5],
            "total_five_year_average_saidi_minutes": [1.5],
        }
    )
    result = _core_rus7__yearly_service_interruptions(raw)
    assert isinstance(result, pd.DataFrame)
    assert result.saidi_minutes.tolist() == [expected, expected]
