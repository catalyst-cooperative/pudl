"""Tests for Glue functions."""

from io import StringIO
from typing import cast

import pandas as pd
from dagster import AssetCheckResult

from pudl.transform.phmsagas import (
    _check_all_raw_columns_being_transformed,
    _core_phmsagas__yearly_distribution,
    _drop_duplicate_reports,
    backfill_zero_operator_id_phmsa,
)


def test_backfill_zero_operator_id_phmsa():
    """Test backfill_zero_operator_id_phmsa."""
    test_df = pd.read_csv(
        StringIO(
            """report_date,operator_id_phmsa,operator_name_phmsa
    2025-01-01,1,Gas Guy
    2024-01-01,1,Gas Guy
    2023-01-01,1,Gas Guy
    2022-01-01,1,Gas Guy
    2021-01-01,1,
    2025-01-01,2,Gas Guyz
    2024-01-01,2,Gas Guyz
    2023-01-01,0,Gas Guyz
    2025-01-01,3,lil weirdo
    2024-01-01,4,Lil Weirdoz
    2023-01-01,0,lil weirdoz
    2023-01-01,0,shrug
    """
        ),
        parse_dates=["report_date"],
    ).convert_dtypes()

    expected_out = pd.read_csv(
        StringIO(
            """report_date,operator_id_phmsa,operator_name_phmsa
    2025-01-01,1,Gas Guy
    2024-01-01,1,Gas Guy
    2023-01-01,1,Gas Guy
    2022-01-01,1,Gas Guy
    2021-01-01,1,
    2025-01-01,2,Gas Guyz
    2024-01-01,2,Gas Guyz
    2023-01-01,2,Gas Guyz
    2025-01-01,3,Lil Weirdo
    2024-01-01,4,Lil Weirdoz
    2023-01-01,4,Lil Weirdoz
    2023-01-01,0,Shrug
    """
        ),
        parse_dates=["report_date"],
    ).convert_dtypes()
    out = backfill_zero_operator_id_phmsa(test_df).drop(
        columns=["operator_id_phmsa_old"]
    )
    pd.testing.assert_frame_equal(out, expected_out)


def _run_check(raw_df: pd.DataFrame) -> AssetCheckResult:
    """Invoke the asset check directly, which the decorator types as ``object``."""
    return cast(AssetCheckResult, _check_all_raw_columns_being_transformed(raw_df))


def test_check_all_raw_columns_being_transformed_passes():
    """The check passes when every raw column is accounted for in the transform."""
    result = _run_check(
        pd.DataFrame({"report_year": [2020], "main_other_material_detail": ["x"]})
    )
    assert result.passed
    assert result.metadata["num_untransformed_columns"].value == 0


def test_check_all_raw_columns_being_transformed_fails_and_reports_columns():
    """The check fails, rather than raising, and lists the untransformed columns."""
    result = _run_check(
        pd.DataFrame({"report_year": [2020], "zzz_new_col": [1], "aaa_new_col": [2]})
    )
    assert not result.passed
    assert result.metadata["num_untransformed_columns"].value == 2
    assert result.metadata["untransformed_columns"].value == [
        "aaa_new_col",
        "zzz_new_col",
    ]
    assert result.description is not None
    assert "2 raw columns" in result.description


def test_core_yearly_distribution_strips_operating_state():
    """Padded operating_state values (as in the 1994-1997 raw files) are stripped."""
    raw = pd.DataFrame(
        {
            "report_year": [1995, 1995, 2005],
            "report_id": [19950001, 19950002, 20050001],
            "operator_id_phmsa": [1, 2, 3],
            "operator_name_phmsa": ["Gas Co", "Other Gas Co", "Third Gas Co"],
            "commodity": [pd.NA, pd.NA, "Natural Gas"],
            "operating_state": ["TX" + " " * 38, "TX OK" + " " * 35, "CO"],
            "main_total_miles": [10.0, 20.0, 30.0],
            "services_total": [100, 200, 300],
        }
    )
    out = cast(pd.DataFrame, _core_phmsagas__yearly_distribution(raw)).sort_values(
        "report_id"
    )
    assert out["operating_state"].tolist() == ["TX", "TX OK", "CO"]


def test_drop_duplicate_reports():
    """A report that duplicates a later filing for the same system is dropped."""
    df = pd.DataFrame(
        {
            "report_id": [11, 12, 21, 22, 31, 32, 41, 42, 51, 52, 61, 62],
            "operator_id_phmsa": [1, 1, 2, 2, 0, 0, 0, 0, 5, 5, 6, 6],
            "report_date": pd.to_datetime(["1997-01-01"] * 12),
            "operating_state": ["GA", "GA", "OK", "OK", "TX", "TX", "TX", "TX"]
            + ["KS", "KS", "AK", "AK"],
            "main_total_miles": [34.0, 34.0, 72.0, 1.5, 9.0, 9.0, 8.0, 8.0]
            + [3.0, 3.0, 0.0, 0.0],
            "services_total": [1164, 1164, 580, 46, 10, 10, 20, 20, 136, 136, 0, 0],
            # A reported quantity that a correction might change.
            "main_plastic_miles": [30.0, 31.0, 70.0, 1.5, 9.0, 9.0, 8.0, 7.0]
            + [3.0, 3.0, 0.0, 0.0],
            "filing_date": [
                "2005-09-12",  # 11: initial filing...
                "2005-12-30",  # 12: ...corrected later: keep 12
                None,
                None,
                None,
                None,
                None,
                None,
                "2006-07-08",  # 51: filed later than 52: keep 51
                "2006-04-06",
                None,
                None,
            ],
            "filing_correction_date": [None] * 12,
        }
    )
    out = _drop_duplicate_reports(df)
    # 11 superseded by 12; operator 2 reports two different systems; operator 0 reports
    # are only duplicates when identical (31/32), and the higher id is kept without
    # filing dates; 52 was filed before 51; reports with no mains are left alone.
    assert sorted(out.report_id) == [12, 21, 22, 32, 41, 42, 51, 61, 62]
