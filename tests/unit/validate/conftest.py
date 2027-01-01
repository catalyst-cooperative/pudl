"""Small distributions and tables for testing how we check quantiles."""

import polars as pl
import pytest

from pudl.validate import quantile_tests as qt


def make_distribution(rows: list[tuple]) -> pl.DataFrame:
    """Make a distribution from its category, part, value and weight."""
    return (
        pl.DataFrame(rows, schema=["category", "part", "value", "weight"], orient="row")
        .cast({"category": pl.String, "part": pl.String})
        .cast({"value": pl.Float64, "weight": pl.Float64})
        .with_columns(records=pl.lit(1))
        .sort("category", "value")
        .with_columns(cumulative_weight=pl.col("weight").cum_sum().over("category"))
    )


def limits(*constraints: tuple) -> list[qt.QuantileConstraint]:
    """Make constraints from their quantile, minimum and maximum."""
    return [
        qt.QuantileConstraint(quantile=q, min_value=low, max_value=high)
        for q, low, high in constraints
    ]


@pytest.fixture
def by_year() -> pl.DataFrame:
    """Values from 1 to 10 in every year for "a", and a trend in "b"."""
    years = range(2015, 2025)
    return make_distribution(
        [("a", y, v, 1) for y in years for v in range(1, 11)]
        + [("b", y, y - 2014, 1) for y in years]
    )


@pytest.fixture
def outages(tmp_path, mocker) -> qt.QuantileTest:
    """A test of a small table with zeros, nulls and bad weights."""
    pl.DataFrame(
        {
            "kind": ["a"] * 6 + ["b"],
            "minutes": [0.0, 60, 100, 140, None, -1, 5],
            "customers": [1, 1, 1, 1, 1, 0, 1],
        }
    ).write_parquet(tmp_path / "outages.parquet")
    paths = mocker.patch("pudl.validate.distributions.PudlPaths").return_value
    paths.parquet_path.return_value = tmp_path
    return qt.QuantileTest(
        table="outages",
        column="minutes",
        group_by="kind",
        weight_column="customers",
        constraints={"a": limits((0.5, 50, 150))},
    )
