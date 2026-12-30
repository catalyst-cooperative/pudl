"""Unit tests for pudl.validate.quality."""

from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
import pytest
import yaml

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
# Exploring and editing the expect_quantile_constraints dbt tests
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


CONSTRAINT_ROWS = [
    {"category": "BIT", "quantile": 0.05, "min_value": 18.0},
    {"category": "BIT", "quantile": 0.95, "max_value": 29.0},
    {"category": "NG", "quantile": 0.5, "min_value": 1.0},
    {"category": "SUB", "quantile": 0.5, "min_value": 16.0},
]


@pytest.mark.parametrize(
    "edit,expected",
    [
        pytest.param(
            {"action": "add", "category": "BIT", "quantile": 0.5},
            [("BIT", 0.05), ("BIT", 0.5), ("BIT", 0.95), ("NG", 0.5), ("SUB", 0.5)],
            id="add_between",
        ),
        pytest.param(
            {"action": "add", "category": "NG", "quantile": 0.05},
            [("BIT", 0.05), ("BIT", 0.95), ("NG", 0.05), ("NG", 0.5), ("SUB", 0.5)],
            id="add_before",
        ),
        pytest.param(
            {"action": "add", "category": "DFO", "quantile": 0.5},
            [("BIT", 0.05), ("BIT", 0.95), ("NG", 0.5), ("SUB", 0.5), ("DFO", 0.5)],
            id="add_new_category",
        ),
        pytest.param(
            {"action": "remove", "category": "NG", "quantile": 0.5},
            [("BIT", 0.05), ("BIT", 0.95), ("SUB", 0.5)],
            id="remove",
        ),
        pytest.param(
            {
                "action": "change",
                "category": "BIT",
                "quantile": 0.05,
                "changes": {"quantile": 0.99},
            },
            [("BIT", 0.95), ("BIT", 0.99), ("NG", 0.5), ("SUB", 0.5)],
            id="change_order",
        ),
        pytest.param(
            {
                "action": "change",
                "category": "NG",
                "quantile": 0.5,
                "changes": {"quantile": 0.6},
            },
            [("BIT", 0.05), ("BIT", 0.95), ("NG", 0.6), ("SUB", 0.5)],
            id="change_only_row_in_category",
        ),
        pytest.param(
            {
                "action": "change",
                "category": "NG",
                "quantile": 0.1,
                "changes": {"quantile": 0.6},
            },
            [("BIT", 0.05), ("BIT", 0.95), ("NG", 0.5), ("SUB", 0.5)],
            id="change_missing_row",
        ),
    ],
)
def test_edit_constraint_rows_order(edit, expected):
    rows = pv.edit_constraint_rows(CONSTRAINT_ROWS, edit)
    assert [(row["category"], row["quantile"]) for row in rows] == expected
    assert len(CONSTRAINT_ROWS) == 4  # The original doesn't change.


def test_edit_constraint_rows_values():
    """Edits find the right row, even if its number is out of date."""
    rows = [
        {"quantile": 0.5, "min_value": 1.0, "description": "first"},
        {"quantile": 0.5, "min_value": 2.0, "description": "second"},
    ]
    edit = {"action": "change", "quantile": 0.5, "changes": {"min_value": 3.0}}
    assert pv.edit_constraint_rows(rows, edit | {"row": 1}) == [
        rows[0],
        {"quantile": 0.5, "min_value": 3.0, "description": "second"},
    ]
    assert pv.edit_constraint_rows(rows, edit | {"row": 7})[0]["min_value"] == 3.0
    # Adding a row that already exists changes it instead.
    added = pv.edit_constraint_rows(rows[:1], edit | {"action": "add", "row": None})
    assert added == [{"quantile": 0.5, "min_value": 3.0, "description": "first"}]


SCHEMA_YAML = """\
sources:
  - name: pudl
    tables:
      - name: fuel
        data_tests:
          - expect_columns_not_all_null
        columns:
          - name: heat
            data_tests:
              - not_null
              # Comments should survive.
              - expect_quantile_constraints:
                  name: fuel__heat__fuel__quantiles
                  arguments:
                    weight_column: units
                    group_by: fuel
                    constraints:
                      BIT:
                        - quantile: 0.5
                          min_value: 20.0
                          max_value: 26.0

              # This comment is about the next test.
              - expect_quantile_constraints:
                  name: fuel__heat__quantiles
                  description: |-
                    A long description that takes up more than one line in the file, because it has
                    a lot to say.
                  arguments:
                    constraints:
                      - quantile: 0.95
                        max_value: 30.0 # Why 30?
          - name: units
            data_tests:
              - not_null
models:
  - name: validate_fuel
    columns:
      - name: double_heat
"""


@pytest.fixture
def heat_tests() -> list[pv.QuantileTest]:
    return pv._get_quantile_tests(yaml.safe_load(SCHEMA_YAML))


def test_replace_quantile_test(heat_tests):
    """Changing a bound changes only that line, and preserves comments elsewhere."""
    original, other = heat_tests
    changed = original.model_copy(deep=True)
    changed.constraints["BIT"][0].max_value = 27.5
    updated = pv.update_quantile_test_yaml(SCHEMA_YAML, changed, original)
    assert updated == SCHEMA_YAML.replace("max_value: 26.0", "max_value: 27.5")
    # Replace the second one too, now that the file has changed.
    changed = other.model_copy(update={"description": "Short."})
    updated = pv.update_quantile_test_yaml(updated, changed, other)
    assert pv._get_quantile_tests(yaml.safe_load(updated))[1] == changed
    assert "# This comment is about the next test." in updated
    # Nothing to do.
    assert pv.update_quantile_test_yaml(SCHEMA_YAML, original, original) == SCHEMA_YAML


@pytest.mark.parametrize(
    "description",
    [
        "Short.",
        'Punctuation: it\'s "quoted" # and not a comment',
        "Long enough that it has to be wrapped when it is saved. " * 5,
        "Two lines.\nThis is the second one.\n",
        "Two paragraphs.\n\n" + "The second one is longer than the first. " * 5,
    ],
)
def test_save_descriptions(heat_tests, description):
    """Descriptions may be wrapped when they're saved, but their text is unchanged."""
    original = heat_tests[0]
    metadata = pv.CategoryMetadata.model_validate(
        {
            "description": description,
            "provenance": {"source": "programmatic", "edited": True},
        }
    )
    changed = original.model_copy(
        update={"description": description, "category_metadata": {"BIT": metadata}}
    )
    updated = pv.update_quantile_test_yaml(SCHEMA_YAML, changed, original)
    saved = pv._get_quantile_tests(yaml.safe_load(updated))[0]
    # Each paragraph is a single line when we read it.
    paragraphs = [" ".join(p.split()) for p in description.split("\n\n")]
    assert saved.description == "\n\n".join(paragraphs)
    assert saved.category_metadata["BIT"].description == saved.description
    assert saved.category_metadata["BIT"].provenance == metadata.provenance
    assert saved.constraints == original.constraints


@pytest.mark.parametrize(
    "table,column",
    [
        ("fuel", "heat"),  # Already has quantile tests
        ("fuel", "units"),  # Has other tests
        ("fuel", "year"),  # Not in the file yet
        ("validate_fuel", "double_heat"),  # Has no tests
    ],
)
def test_add_quantile_test(heat_tests, table, column):
    new = pv.QuantileTest(
        table=table,
        column=column,
        name="new_quantiles",
        constraints={None: [pv.QuantileConstraint(quantile=0.5, min_value=1.0)]},
    )
    updated = pv.update_quantile_test_yaml(SCHEMA_YAML, new)
    tests = pv._get_quantile_tests(yaml.safe_load(updated))
    assert len(tests) == 3
    assert new in tests
    # All of the original lines are still there, in the same order.
    remaining = iter(updated.splitlines())
    assert all(line in remaining for line in SCHEMA_YAML.splitlines())


def test_add_quantile_test_without_columns():
    schema_yaml = "sources:\n  - name: pudl\n    tables:\n      - name: fuel\n"
    new = pv.QuantileTest(
        table="fuel",
        column="heat",
        constraints={None: [pv.QuantileConstraint(quantile=0.5, min_value=1.0)]},
    )
    updated = pv.update_quantile_test_yaml(schema_yaml, new)
    assert pv._get_quantile_tests(yaml.safe_load(updated)) == [new]


def test_update_quantile_test_errors(heat_tests):
    original, other = heat_tests
    with pytest.raises(ValueError, match="already a quantile test named"):
        pv.update_quantile_test_yaml(
            SCHEMA_YAML, original.model_copy(update={"name": other.name}), original
        )
    stale = original.model_copy(update={"weight_column": "something_else"})
    with pytest.raises(KeyError, match="changed since it was read"):
        pv.update_quantile_test_yaml(SCHEMA_YAML, original, stale)
    with pytest.raises(KeyError, match="not in this schema file"):
        pv.update_quantile_test_yaml(
            SCHEMA_YAML, original.model_copy(update={"table": "gas", "name": "new"})
        )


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
    """All of our real tests are valid, and can be written back without any changes."""
    tests = pv.load_quantile_tests(PUDL_DBT_PATH)
    assert tests
    for path, path_tests in tests.items():
        schema = yaml.safe_load(path.read_text())
        assert pv._drop_quantile_tests(schema) != schema
        for test in path_tests:
            definition = test.to_dbt()
            assert pv.QuantileTest.from_dbt(test.table, test.column, definition) == test


def test_read_human_schema(tmp_path):
    """Models are defined in the file of the table that they're based on."""
    table_dir = tmp_path / "models" / "pudl" / "eia" / "out_eia__fuel"
    table_dir.mkdir(parents=True)
    (table_dir / "validate_eia__fuel.sql").touch()
    path, text = pv.read_human_schema("out_eia__fuel", tmp_path)
    assert path == (
        tmp_path / "schema_inputs/pudl/eia/out_eia__fuel" / "schema.human.yml"
    )
    assert yaml.safe_load(text) == {
        "sources": [{"name": "pudl", "tables": [{"name": "out_eia__fuel"}]}]
    }
    path.parent.mkdir(parents=True)
    path.write_text("version: 2")
    assert pv.read_human_schema("validate_eia__fuel", tmp_path) == (path, "version: 2")
    with pytest.raises(FileNotFoundError, match="No dbt schema"):
        pv.read_human_schema("out_eia__missing", tmp_path)
