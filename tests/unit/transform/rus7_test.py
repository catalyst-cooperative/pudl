"""Unit tests for the :mod:`pudl.transform.rus7` module."""

import pandas as pd
import pytest

from pudl.transform.rus7 import _core_rus7__yearly_energy_purchased


def test_energy_purchased_units():
    """Check that the average energy cost agrees with the total cost and quantity."""
    raw = pd.DataFrame(
        {
            "report_year": [2020],
            "report_month": [12],
            "borrower_id_rus": ["AL0001"],
            "borrower_name_rus": ["Some Electric Coop"],
            "is_supplier_eia_respondent": ["Y"],
            "fuel_type": ["Wind"],
            "fuel_type_code_rus": ["14"],
            "purchased_kwh": [2_000_000],
            "purchased_energy_cost_total": [100_000],
            "average_energy_cost_cents_per_kwh": [5.0],
        }
    )
    out = _core_rus7__yearly_energy_purchased(raw).iloc[0]  # type: ignore[missing-attribute]
    assert out.purchased_mwh == pytest.approx(2_000)
    assert out.average_energy_cost_dollars_per_mwh == pytest.approx(50)
    assert out.average_energy_cost_dollars_per_mwh == pytest.approx(
        out.purchased_energy_cost_total / out.purchased_mwh
    )
