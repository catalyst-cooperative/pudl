"""Unit tests for pudl.validate.quality."""

import pandas as pd
import pytest

from pudl.validate import quality as pv


@pytest.mark.parametrize(
    "rows,cols,max_null_fraction",
    [
        # All values present — never null
        ({"a": [1, 2], "b": [3, 4]}, "all", 0.9),
        # One null in a two-column row: fraction is 0.5, below threshold of 0.6
        ({"a": [None, 2], "b": [3, 4]}, "all", 0.6),
        # Subset cols — nulls in unchecked column are ignored
        ({"a": [None, 2], "b": [3, 4]}, ["b"], 0.9),
        # Threshold of exactly 1.0 — any fraction passes
        ({"a": [None, None], "b": [None, None]}, "all", 1.0),
    ],
)
def test_no_null_rows_passes(rows, cols, max_null_fraction):
    """no_null_rows returns the input DataFrame unchanged when no row is too null."""
    df = pd.DataFrame(rows)
    result = pv.no_null_rows(df, cols=cols, max_null_fraction=max_null_fraction)
    pd.testing.assert_frame_equal(result, df)


@pytest.mark.parametrize(
    "rows,cols,max_null_fraction,expected_null_count",
    [
        # Every column null in first row: fraction 1.0 > 0.9 threshold
        ({"a": [None, 1], "b": [None, 2]}, "all", 0.9, 1),
        # Both rows are fully null
        ({"a": [None, None], "b": [None, None]}, "all", 0.9, 2),
        # Only the checked column is null; unchecked col has values
        ({"a": [None, 1], "b": [3, 4]}, ["a"], 0.9, 1),
        # Three-column row with two nulls: fraction 0.67 > 0.6 threshold
        ({"a": [None, 1], "b": [None, 2], "c": [3, 4]}, "all", 0.6, 1),
    ],
)
def test_no_null_rows_raises(rows, cols, max_null_fraction, expected_null_count):
    """no_null_rows raises ExcessiveNullRowsError when rows exceed the null threshold."""
    df = pd.DataFrame(rows)
    with pytest.raises(pv.ExcessiveNullRowsError) as exc_info:
        pv.no_null_rows(df, cols=cols, max_null_fraction=max_null_fraction)
    assert len(exc_info.value.null_rows) == expected_null_count
