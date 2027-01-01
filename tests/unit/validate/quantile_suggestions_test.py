"""Unit tests for pudl.validate.quantile_suggestions."""

import polars as pl
import pytest

from pudl.validate import quantile_suggestions as qs

# Pyrefly only looks for modules in src.
from .conftest import limits, make_distribution  # type: ignore[missing-import]


@pytest.mark.parametrize(
    "edge,spread,margin,is_max,expected",
    [
        # The room is 25% of 4, and 3% of the value.
        (10, 4, 0.25, True, 11.5),
        (10, 4, 0.25, False, 9),
        (10, 4, 0.5, True, 12),
        # Even if it never varies, leave a little room.
        (1000, 0, 0.25, True, 1030),
        (1000, 0, 0.25, False, 970),
        # Negative values are a mirror image.
        (-10, 4, 0.25, False, -11.5),
        (-10, 4, 0.25, True, -9),
        # Subtracting would make this negative.
        (1, 8, 0.25, False, 0.4),
        # We can't suggest anything useful.
        (0, 4, 0.25, True, None),
        (1e-11, 4, 0.25, False, None),
    ],
)
def test_suggest_limit(edge, spread, margin, is_max, expected):
    """Limits are round numbers outside of the normal range, on the same side of 0."""
    assert qs.suggest_limit(edge, spread, margin, is_max) == expected


@pytest.mark.parametrize("edge", [3e-7, 0.0456, 1, 9.99, 123.4, 8.7e9])
@pytest.mark.parametrize("spread", [0, 0.01, 0.3, 1, 5])
def test_suggestions_are_outside_of_range(edge, spread):
    """Rounding never uses up more than half of the room."""
    for sign in (1, -1):
        for is_max in (True, False):
            limit = qs.suggest_limit(sign * edge, spread * edge, 0.25, is_max)
            assert limit is not None
            assert limit * sign > 0
            assert (limit > sign * edge) == is_max
            assert abs(limit / (sign * edge) - 1) > 0.01


def test_sample_halves(by_year):
    """Suggestions depend on how much the category varies, but not on its limits."""
    constraints: qs.Constraints = {"a": limits((0.5, 5, 5)), "b": limits((0.5, 4, 7))}
    a, b = qs.sample_halves(by_year, constraints).rows(named=True)
    # Every year is the same in a.
    assert (a["years"], a["now"], a["lowest"], a["highest"]) == (10, 5, 5, 5)
    assert (a["passes"], a["suggested_min"], a["suggested_max"]) == (1, 4.85, 5.15)
    assert b["suggested_min"] < b["lowest"] < 4 < b["now"] < 7 < b["highest"]
    assert b["highest"] < b["suggested_max"]
    assert 0 < b["passes"] < 1

    looser = qs.sample_halves(by_year, constraints, margin=1)
    assert looser["suggested_max"][1] > b["suggested_max"]
    quantiles = qs.sample_halves(by_year, qs.any_value(["b"], [0.5]))
    for column in ("lowest", "highest", "suggested_min", "suggested_max"):
        assert quantiles[column].to_list() == [b[column]]


def test_sample_halves_without_enough_years(by_year):
    """A few years don't show what's normal."""
    data = by_year.filter(pl.col("part") < "2018")
    result = qs.sample_halves(data, {c: limits((0.5, 1, None)) for c in "bz"})
    assert result["years"].to_list() == [3, None]
    assert result["now"].to_list() == [2, None]
    assert result["suggested_min"].to_list() == [None, None]


def test_sample_halves_without_categories():
    """The only category of an ungrouped test is null."""
    data = make_distribution([(None, year, 10, 1) for year in range(2020, 2024)])
    result = qs.sample_halves(data, {None: limits((0.5, 1, None))})
    assert result.select("years", "now", "passes", "suggested_max").rows() == [
        (4, 10, 1, 10.3)
    ]
