"""Unit tests for pudl.validate.quality."""

from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
import pytest

from pudl import PUDL_DBT_PATH
from pudl.validate import quality as pv

CONSTRAINT = {"quantile": 0.5, "min_value": 1}


@pytest.mark.parametrize(
    "data,weights,quantile,expected",
    [
        # Basic test case - single non-zero weight
        ([1, 2, 3, 4, 5], [0, 0, 0, 1, 0], 0.5, 4),
        # Uniform weights - should behave like regular quantile
        ([1, 2, 3, 4, 5], [1, 1, 1, 1, 1], 0.5, 3),
        ([1, 2, 3, 4], [1, 1, 1, 1], 0.5, 2),
        # Edge cases for quantiles
        ([1, 2, 3, 4, 5], [1, 1, 1, 1, 1], 0.0, 1),
        ([1, 2, 3, 4, 5], [1, 1, 1, 1, 1], 1.0, 5),
        # Non-uniform weights
        ([1, 2, 3], [1, 1, 3], 0.5, 3),
        ([10, 20, 40], [1, 1, 3], 0.3, 20),
        # Single data point
        ([5], [1], 0.5, 5),
        ([5], [1], 0.0, 5),
        ([5], [1], 1.0, 5),
        # Two data points
        ([1, 3], [1, 1], 0.5, 1),
        ([1, 3], [1, 3], 0.5, 3),
        ([1, 3], [3, 1], 0.5, 1),
        # Repeated values, including when they have most of the weight
        ([1, 1, 2, 2], [1, 1, 1, 1], 0.5, 1),
        ([1, 1, 2, 2], [1, 1, 1, 1], 0.51, 2),
        ([1, 5, 5, 5, 9], [1, 2, 5, 1, 1], 0.15, 5),
        ([5, 5, 6], [48, 48, 4], 0.05, 5),
        ([5, 5, 6], [48, 48, 4], 0.95, 5),
        # Input order doesn't matter
        ([3, 1, 2], [1, 1, 1], 0.5, 2),
    ],
)
def test_weighted_quantile(data, weights, quantile, expected):
    """Test the weighted quantile function with various inputs."""
    data_series = pl.Series(data, dtype=pl.Float64)
    weights_series = pl.Series(weights, dtype=pl.Float64)
    result = pv.weighted_quantile(data_series, weights_series, quantile)
    assert np.isclose(result, expected)


@pytest.mark.parametrize(
    "data,weights,quantile,expected_error",
    [
        # Invalid quantile values
        ([1, 2, 3], [1, 1, 1], -0.1, ValueError),
        ([1, 2, 3], [1, 1, 1], 1.1, ValueError),
        # Mismatched lengths
        ([1, 2, 3], [1, 1], 0.5, ValueError),
        ([1, 2], [1, 1, 1], 0.5, ValueError),
    ],
)
def test_weighted_quantile_errors(data, weights, quantile, expected_error):
    """Test that weighted_quantile raises appropriate errors for invalid inputs."""
    data_series = pl.Series(data, dtype=pl.Float64)
    weights_series = pl.Series(weights, dtype=pl.Float64)
    with pytest.raises(expected_error):
        pv.weighted_quantile(data_series, weights_series, quantile)


@pytest.mark.parametrize(
    "data,weights,quantile",
    [
        # All NaN data
        ([np.nan, np.nan, np.nan], [1, 1, 1], 0.5),
        # All zero weights
        ([1, 2, 3], [0, 0, 0], 0.5),
        # Empty series
        ([], [], 0.5),
    ],
)
def test_weighted_quantile_nan_cases(data, weights, quantile):
    """Test that weighted_quantile returns NaN for degenerate cases."""
    data_series = pl.Series(data, dtype=pl.Float64)
    weights_series = pl.Series(weights, dtype=pl.Float64)
    result = pv.weighted_quantile(data_series, weights_series, quantile)
    assert np.isnan(result)


@pytest.mark.parametrize(
    "data,weights,quantile,expected",
    [
        # Data with inf values - function filters out inf but processes remaining data
        ([1, np.inf, 3], [1, 1, 1], 1.0, 3),
        ([1, -np.inf, 3], [1, 1, 1], 0.0, 1),
        # NaN weights - function filters out rows with NaN weights
        ([1, 2, 3], [1, np.nan, 1], 0.51, 3),
        # Null data or weights - function filters out those rows too
        ([None, 2, 3], [1, 1, 1], 0.0, 2),
        ([1, 2, 3], [1, None, 1], 0.51, 3),
        # Mix of NaN and inf - function filters out problematic rows
        ([1, np.nan, np.inf, 4], [1, 1, 1, 1], 0.5, 1),
        # Zero and negative weights - function filters out those rows
        ([1, 2, 3], [0, 1, 1], 0.0, 2),
        ([1, 2, 3], [-5, 1, 1], 0.5, 2),
    ],
)
def test_weighted_quantile_filtering(data, weights, quantile, expected):
    """Test that weighted_quantile filters out problematic rows of data and weights."""
    data_series = pl.Series(data, dtype=pl.Float64)
    weights_series = pl.Series(weights, dtype=pl.Float64)
    result = pv.weighted_quantile(data_series, weights_series, quantile)
    assert result == expected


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


################################################################################
# Exploring the expect_quantile_constraints dbt tests
################################################################################
@pytest.fixture
def fuel_parquet(tmp_path) -> Path:
    """A tiny table with ties, categories, and records that should be ignored."""
    pd.DataFrame(
        [
            ("BIT", 20.0, 1.0, 2020),
            ("BIT", 20.0, 2.0, 2021),
            ("BIT", 24.0, 7.0, 2021),
            ("SUB", 17.0, 5.0, 2020),
            ("SUB", 18.0, 5.0, 2021),
            (None, 99.0, 5.0, 2021),
            ("BIT", np.nan, 5.0, 2021),
            ("BIT", np.inf, 5.0, 2021),
            ("BIT", 99.0, 0.0, 2021),
            ("BIT", 99.0, -1.0, 2021),
            ("BIT", 99.0, None, 2021),
        ],
        columns=["fuel", "heat", "units", "year"],
    ).to_parquet(tmp_path / "fuel.parquet")
    return tmp_path


def test_weighted_distribution(fuel_parquet):
    """Ties are pooled, and records without a usable value or weight are ignored."""
    relation = pv.dbt_relation("fuel", dbt_root=Path(), parquet_path=fuel_parquet)
    distribution = pv.weighted_distribution(relation, "heat", "units", "fuel")
    assert distribution.rows() == [
        ("BIT", 20.0, 3.0, 2, 3.0),
        ("BIT", 24.0, 7.0, 1, 10.0),
        ("SUB", 17.0, 5.0, 1, 5.0),
        ("SUB", 18.0, 5.0, 1, 10.0),
    ]
    # The condition applies to the whole expression, even if it contains an OR.
    distribution = pv.weighted_distribution(
        relation, "heat", "units", "fuel", row_condition="year = 2020 OR year = 1999"
    )
    assert distribution.rows() == [
        ("BIT", 20.0, 1.0, 1, 1.0),
        ("SUB", 17.0, 5.0, 1, 5.0),
    ]
    # With no weights or categories, all records with a value count equally.
    distribution = pv.weighted_distribution(relation, "heat")
    assert distribution["category"].to_list() == [None] * 5
    assert distribution["records"].sum() == distribution["weight"].sum() == 9


def test_dbt_relation(tmp_path, fuel_parquet):
    """Tests can refer to intermediate models, as well as to PUDL tables."""
    model_dir = tmp_path / "dbt" / "models" / "pudl"
    model_dir.mkdir(parents=True)
    (model_dir / "validate_fuel.sql").write_text(
        "SELECT heat * 2 AS double_heat FROM {{ source('pudl', 'fuel') }}"
    )
    relation = pv.dbt_relation("validate_fuel", tmp_path / "dbt", fuel_parquet)
    assert pv.weighted_distribution(relation, "double_heat")["value"].min() == 34.0
    with pytest.raises(FileNotFoundError, match="missing_table"):
        pv.dbt_relation("missing_table", tmp_path / "dbt", fuel_parquet)


@pytest.mark.parametrize("quantile", [0, 0.01, 0.25, 0.3, 0.5, 0.95, 1])
def test_distribution_quantile_matches_weighted_quantile(fuel_parquet, quantile):
    """The two ways to calculate a weighted quantile need to agree."""
    rng = np.random.default_rng(seed=0)
    df = pl.DataFrame({"x": rng.integers(0, 50, 500), "w": rng.random(500)})
    df.write_parquet(fuel_parquet / "random.parquet")
    relation = pv.dbt_relation("random", Path(), fuel_parquet)
    distribution = pv.weighted_distribution(relation, "x", "w")
    assert pv.distribution_quantile(distribution, quantile) == pv.weighted_quantile(
        df["x"], df["w"], quantile
    )


def test_distribution_quantiles(fuel_parquet):
    """Many quantiles at once are the same as one at a time, even if there's no data."""
    relation = pv.dbt_relation("fuel", Path(), fuel_parquet)
    distribution = pv.weighted_distribution(relation, "heat", "units")
    quantiles = np.arange(1, 1000) / 1000
    assert pv.distribution_quantiles(distribution, quantiles) == [
        pv.distribution_quantile(distribution, quantile) for quantile in quantiles
    ]
    assert pv.distribution_quantiles(distribution.clear(), quantiles) == []
    assert pv.distribution_quantile(distribution.clear(), 0.5) is None


def test_evaluate_quantile_constraints(fuel_parquet):
    """Bounds are inclusive, and a category with no data doesn't pass."""
    relation = pv.dbt_relation("fuel", Path(), fuel_parquet)
    distribution = pv.weighted_distribution(relation, "heat", "units", "fuel")
    constraints: dict[str | None, list[pv.QuantileConstraint]] = {
        "BIT": [
            pv.QuantileConstraint(quantile=0.3, min_value=20, max_value=20),
            pv.QuantileConstraint(quantile=0.31, max_value=23),
        ],
        "LIG": [pv.QuantileConstraint(quantile=0.5, min_value=0)],
    }
    results = pv.evaluate_quantile_constraints(distribution, constraints)
    assert results["quantile_value"].to_list() == [20.0, 24.0, None]
    assert results["passes"].to_list() == [True, False, False]


def test_weighted_histogram(fuel_parquet):
    """Values outside of the bins still count towards the total weight."""
    relation = pv.dbt_relation("fuel", Path(), fuel_parquet)
    distribution = pv.weighted_distribution(relation, "heat", "units", "fuel")
    bit = pv.select_category(distribution, "BIT")
    assert pv.weighted_histogram(bit, [19, 21, 23, 25]) == pytest.approx([0.3, 0, 0.7])
    assert pv.weighted_histogram(bit, [19, 21]) == pytest.approx([0.3])


def _distribution(values) -> pl.DataFrame:
    """Make a distribution with equal weights, like a category with no weight column."""
    return (
        pl.DataFrame({"value": values}, schema={"value": pl.Float64})
        .group_by("value")
        .agg(weight=pl.len().cast(pl.Float64), records=pl.len())
        .sort("value")
        .with_columns(cumulative_weight=pl.col("weight").cum_sum())
    )


@pytest.mark.parametrize("n_records,n_bins", [(20, 10), (1_000, 20), (1_000_000, 80)])
@pytest.mark.parametrize("log_scale", [True, False])
def test_histogram_bins_depend_on_records(n_records, n_bins, log_scale):
    """Categories with fewer records get fewer bins, within limits."""
    # Irrational values, so that they don't look rounded.
    values = np.linspace(np.sqrt(2), 10 * np.sqrt(2), n_records)
    if log_scale:
        values = np.geomspace(np.sqrt(2), 10 * np.sqrt(2), n_records)
    edges = pv.histogram_bin_edges(
        _distribution(values), values[0], values[-1], log_scale
    )
    assert len(edges) - 1 == pytest.approx(n_bins, abs=2)
    assert edges[0] <= values[0] or edges[0] == pytest.approx(values[0])
    assert edges[-1] >= values[-1] or edges[-1] == pytest.approx(values[-1])


@pytest.mark.parametrize("step,high", [(0.01, 0.3), (0.1, 7), (1, 250), (100, 9000)])
def test_histogram_bins_fit_rounded_data(step, high):
    """Evenly spread rounded data should look flat, instead of having gaps."""
    n_values = round(high / step) + 1
    values = np.tile(np.arange(n_values) * step, 200)
    distribution = _distribution(values.round(6))
    edges = pv.histogram_bin_edges(distribution, 0, high)
    counts = pv.weighted_histogram(distribution, edges)
    # The first and last bins can extend past the data.
    assert counts[1:-1] == pytest.approx(counts[1])
    assert counts[1] > 0
    assert counts.sum() == pytest.approx(1)


@pytest.mark.parametrize("values", [[], [0], [2.5] * 60, [-3, 0, 4]])
def test_histogram_bins_with_little_data(values):
    edges = pv.histogram_bin_edges(_distribution(values), -5, 5)
    assert (np.diff(edges) > 0).all()
    assert edges[0] <= -5
    assert edges[-1] >= 5
    assert 5 <= len(edges) <= 105


def test_log_histogram_bins_with_zeros():
    """Zeros can't be shown on a log scale, but shouldn't cause an error."""
    edges = pv.histogram_bin_edges(_distribution([0, 0, 1, 10]), 0.5, 20, True)
    assert edges[[0, -1]] == pytest.approx([0.5, 20])
    assert (np.diff(edges) > 0).all()


@pytest.mark.parametrize(
    "constraint,match",
    [
        ({"quantile": 0.5}, "needs a min_value"),
        ({"quantile": 95, "max_value": 1}, "less than or equal to 1"),
        ({"quantile": 0.5, "min_value": 2, "max_value": 1}, "greater than"),
        ({"quantile": 0.5, "min": 2}, "Extra inputs"),
    ],
)
def test_bad_quantile_constraints(constraint, match):
    with pytest.raises(ValueError, match=match):
        pv.QuantileConstraint(**constraint)


@pytest.mark.parametrize(
    "arguments,match",
    [
        ({"constraints": []}, "at least one constraint"),
        ({"group_by": "fuel", "constraints": {"BIT": []}}, "at least one constraint"),
        ({"constraints": {"BIT": [CONSTRAINT]}}, "no group_by"),
        ({"group_by": "fuel", "constraints": [CONSTRAINT]}, "needs a category"),
        ({"weight": "mmbtu", "constraints": [CONSTRAINT]}, "Extra inputs"),
        (
            {"group_by": "fuel", "constraints": {"BIT": {"description": "Coal"}}},
            "at least one constraint",
        ),
        (
            {
                "group_by": "fuel",
                "constraints": {"BIT": {"note": "Coal", "quantiles": [CONSTRAINT]}},
            },
            "Extra inputs",
        ),
    ],
)
def test_bad_quantile_tests(arguments, match):
    with pytest.raises(ValueError, match=match):
        pv.QuantileTest.from_dbt("table", "column", {"arguments": arguments})


def test_quantile_test_metadata():
    """Categories can have metadata, whether or not others do."""
    provenance = {"source": "llm", "model": "some-model", "edited": True}
    test = pv.QuantileTest.from_dbt(
        "table",
        "column",
        {
            "config": {"meta": {"provenance": {"source": "manual"}}},
            "arguments": {
                "group_by": "fuel",
                "constraints": {
                    "BIT": {
                        "description": "Bituminous\ncoal",
                        "provenance": provenance,
                        "quantiles": [CONSTRAINT],
                    },
                    "SUB": [CONSTRAINT],
                },
            },
        },
    )
    constraint = pv.QuantileConstraint(**CONSTRAINT)
    assert test.constraints == {"BIT": [constraint], "SUB": [constraint]}
    assert test.category_metadata == {
        "BIT": pv.CategoryMetadata.model_validate(
            {"description": "Bituminous coal", "provenance": provenance}
        )
    }


@pytest.mark.parametrize(
    "provenance,match",
    [
        ({"source": "guess"}, "Input should be"),
        ({"source": "llm"}, "need the ID"),
        ({"source": "programmatic", "model": "some-model"}, "Only an llm"),
        ({"source": "manual", "edited": True}, "Only generated"),
    ],
)
def test_bad_provenance(provenance, match):
    """Provenance is checked for categories, and for whole tests."""
    with pytest.raises(ValueError, match=match):
        pv.CategoryMetadata(provenance=provenance)
    definition = {
        "config": {"meta": {"provenance": provenance}},
        "arguments": {"constraints": [CONSTRAINT]},
    }
    with pytest.raises(ValueError, match=match):
        pv.QuantileTest.from_dbt("table", "column", definition)


def test_load_quantile_tests():
    """All of our real quantile tests are valid. The dbt macro doesn't check this."""
    tests = pv.load_quantile_tests(PUDL_DBT_PATH)
    assert tests
    assert all(tests.values())
