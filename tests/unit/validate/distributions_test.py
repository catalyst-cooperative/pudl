"""Unit tests for pudl.validate.distributions."""

from pathlib import Path
from types import SimpleNamespace

import duckdb
import jinja2
import numpy as np
import pandas as pd
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from pudl import PUDL_DBT_PATH
from pudl.validate import distributions as dist
from pudl.validate import quantile_tests as qt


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
    relation = dist.dbt_relation("fuel", dbt_root=Path(), parquet_path=fuel_parquet)
    distribution = dist.weighted_distribution(relation, "heat", "units", "fuel")
    assert distribution.rows() == [
        ("BIT", 20.0, 3.0, 2, 3.0),
        ("BIT", 24.0, 7.0, 1, 10.0),
        ("SUB", 17.0, 5.0, 1, 5.0),
        ("SUB", 18.0, 5.0, 1, 10.0),
    ]
    # The condition applies to the whole expression, even if it contains an OR.
    distribution = dist.weighted_distribution(
        relation, "heat", "units", "fuel", row_condition="year = 2020 OR year = 1999"
    )
    assert distribution.rows() == [
        ("BIT", 20.0, 1.0, 1, 1.0),
        ("SUB", 17.0, 5.0, 1, 5.0),
    ]
    # With no weights or categories, all records with a value count equally.
    distribution = dist.weighted_distribution(relation, "heat")
    assert distribution["category"].to_list() == [None] * 5
    assert distribution["records"].sum() == distribution["weight"].sum() == 9


def test_dbt_relation(tmp_path, fuel_parquet):
    """Tests can refer to intermediate models, as well as to PUDL tables."""
    model_dir = tmp_path / "dbt" / "models" / "pudl"
    model_dir.mkdir(parents=True)
    (model_dir / "validate_fuel.sql").write_text(
        "SELECT heat * 2 AS double_heat FROM {{ source('pudl', 'fuel') }}"
    )
    relation = dist.dbt_relation("validate_fuel", tmp_path / "dbt", fuel_parquet)
    assert dist.weighted_distribution(relation, "double_heat")["value"].min() == 34.0
    with pytest.raises(FileNotFoundError, match="missing_table"):
        dist.dbt_relation("missing_table", tmp_path / "dbt", fuel_parquet)


def quantile_constraint_results(relation: str, **kwargs) -> pl.DataFrame:
    """Run the SQL of the dbt macro that our quantile tests use, without needing dbt."""
    macro = (PUDL_DBT_PATH / "macros/quantile_constraint_results.sql").read_text()
    call = "{{ quantile_constraint_results(relation, **kwargs) }}"
    env = jinja2.Environment(extensions=["jinja2.ext.do"])  # noqa: S701
    query = env.from_string(macro + call).render(
        relation=relation,
        kwargs=kwargs,
        # Simple versions of the only two dbt functions that the macro calls.
        dbt=SimpleNamespace(
            string_literal=lambda text: f"'{text}'",
            escape_single_quotes=lambda text: text.replace("'", "''"),
        ),
    )
    with duckdb.connect() as con:
        return con.sql(query).pl()


@pytest.mark.parametrize("weight_column", ["weight", None])
@pytest.mark.parametrize("group_by", ["category", None])
# The unusable records match the second part of the condition.
@pytest.mark.parametrize("row_condition", ["value = 12 OR value < 9", None])
def test_sql_and_python_quantiles_agree(
    tmp_path, weight_column, group_by, row_condition
):
    """The dbt tests and our Python tools need to give the same results.

    If this fails, then the ``quantile_constraint_results`` dbt macro doesn't match
    :func:`pudl.validate.distributions.weighted_distribution`,
    :func:`pudl.validate.distributions.distribution_quantile` or
    :func:`pudl.validate.distributions.evaluate_quantile_constraints`.
    """
    rng = np.random.default_rng(seed=0)
    n_random = 500
    records = [
        # The cumulative weight is exactly 0.25, 0.5, 0.75 and 1 of the total.
        *[("exact", value, 1.0) for value in (1.0, 2.0, 3.0, 4.0)],
        # Most of the weight is in a tie at the smallest value.
        *[("tied", value, weight) for value, weight in [(5, 48), (5, 48), (6, 4)]],
        # The quotes need to be escaped in SQL.
        ("o'ne", 7.0, 3.0),
        # Some of these have weights that aren't positive.
        *zip(
            ["random"] * n_random,
            rng.integers(0, 15, n_random),
            rng.random(n_random) - 0.1,
            strict=True,
        ),
        # None of these are usable, and "bad" has no other records.
        *[
            (category, value, weight)
            for category in ("exact", "bad")
            for value, weight in [
                (0, 0),
                (0, -1),
                (0, None),
                (0, np.nan),
                (0, np.inf),
                (None, 1),
                (np.nan, 1),
                (np.inf, 1),
                (-np.inf, 1),
            ]
        ],
    ]
    pl.DataFrame(
        records,
        schema={"category": pl.String, "value": pl.Float64, "weight": pl.Float64},
        orient="row",
    ).write_parquet(tmp_path / "records.parquet")
    relation = dist.dbt_relation("records", Path(), tmp_path)

    quantiles = [0, 0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.96, 0.99, 1]
    limits = [
        *[{"quantile": q, "min_value": 3} for q in quantiles],
        *[{"quantile": q, "max_value": 5} for q in quantiles],
        *[{"quantile": q, "min_value": 4, "max_value": 7} for q in quantiles],
    ]
    categories = ["exact", "tied", "o'ne", "random", "bad", "missing"]
    from_sql = quantile_constraint_results(
        relation,
        column_name="value",
        constraints=dict.fromkeys(categories, limits) if group_by else limits,
        weight_column=weight_column,
        row_condition=row_condition,
        group_by=group_by,
    )
    from_python = dist.evaluate_quantile_constraints(
        dist.weighted_distribution(
            relation, "value", weight_column, group_by, row_condition
        ),
        dict.fromkeys(
            categories if group_by else [None],
            [qt.QuantileConstraint(**limit) for limit in limits],
        ),
    )
    assert len(from_python) == len(limits) * (len(categories) if group_by else 1)
    assert_frame_equal(
        from_sql.cast(from_python.schema), from_python, check_row_order=False
    )


def test_distribution_quantiles(fuel_parquet):
    """Many quantiles at once are the same as one at a time, even if there's no data."""
    relation = dist.dbt_relation("fuel", Path(), fuel_parquet)
    distribution = dist.weighted_distribution(relation, "heat", "units")
    quantiles = np.arange(1, 1000) / 1000
    assert dist.distribution_quantiles(distribution, quantiles) == [
        dist.distribution_quantile(distribution, quantile) for quantile in quantiles
    ]
    assert dist.distribution_quantiles(distribution.clear(), quantiles) == []
    assert dist.distribution_quantile(distribution.clear(), 0.5) is None


def test_evaluate_quantile_constraints(fuel_parquet):
    """Bounds are inclusive, and a category with no data doesn't pass."""
    relation = dist.dbt_relation("fuel", Path(), fuel_parquet)
    distribution = dist.weighted_distribution(relation, "heat", "units", "fuel")
    constraints: dict[str | None, list[qt.QuantileConstraint]] = {
        "BIT": [
            qt.QuantileConstraint(quantile=0.3, min_value=20, max_value=20),
            qt.QuantileConstraint(quantile=0.31, max_value=23),
        ],
        "LIG": [qt.QuantileConstraint(quantile=0.5, min_value=0)],
    }
    results = dist.evaluate_quantile_constraints(distribution, constraints)
    assert results["quantile_value"].to_list() == [20.0, 24.0, None]
    assert results["passes"].to_list() == [True, False, False]


def test_weighted_histogram(fuel_parquet):
    """Values outside of the bins still count towards the total weight."""
    relation = dist.dbt_relation("fuel", Path(), fuel_parquet)
    distribution = dist.weighted_distribution(relation, "heat", "units", "fuel")
    bit = dist.select_category(distribution, "BIT")
    assert dist.weighted_histogram(bit, [19, 21, 23, 25]) == pytest.approx(
        [0.3, 0, 0.7]
    )
    assert dist.weighted_histogram(bit, [19, 21]) == pytest.approx([0.3])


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
    edges = dist.histogram_bin_edges(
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
    edges = dist.histogram_bin_edges(distribution, 0, high)
    counts = dist.weighted_histogram(distribution, edges)
    # The first and last bins can extend past the data.
    assert counts[1:-1] == pytest.approx(counts[1])
    assert counts[1] > 0
    assert counts.sum() == pytest.approx(1)


@pytest.mark.parametrize("values", [[], [0], [2.5] * 60, [-3, 0, 4]])
def test_histogram_bins_with_little_data(values):
    edges = dist.histogram_bin_edges(_distribution(values), -5, 5)
    assert (np.diff(edges) > 0).all()
    assert edges[0] <= -5
    assert edges[-1] >= 5
    assert 5 <= len(edges) <= 105


def test_log_histogram_bins_with_zeros():
    """Zeros can't be shown on a log scale, but shouldn't cause an error."""
    edges = dist.histogram_bin_edges(_distribution([0, 0, 1, 10]), 0.5, 20, True)
    assert edges[[0, -1]] == pytest.approx([0.5, 20])
    assert (np.diff(edges) > 0).all()


def test_check_quantile_test(tmp_path, fuel_parquet):
    """Get the same results as from checking the distribution directly."""
    test = qt.QuantileTest(
        table="fuel",
        column="heat",
        weight_column="units",
        group_by="fuel",
        constraints={"BIT": [{"quantile": 0.5, "min_value": 20.0, "max_value": 26.0}]},
    )
    results = dist.check_quantile_test(test, tmp_path, fuel_parquet)
    distribution = dist.weighted_distribution(
        dist.dbt_relation("fuel", tmp_path, fuel_parquet), "heat", "units", "fuel"
    )
    assert results.equals(
        dist.evaluate_quantile_constraints(distribution, test.constraints)
    )
    assert len(results) == 1


@pytest.mark.parametrize("log_scale", [True, False])
def test_get_x_range(log_scale):
    """Show the limits, but not a few extreme values."""
    values = [float(value) for value in (*range(1, 1000), 1e9)]
    data = pl.DataFrame({"value": values}).with_columns(
        weight=1.0, cumulative_weight=pl.int_range(1, 1001).cast(pl.Float64)
    )
    results = pl.DataFrame(
        {"quantile_value": [500.0], "min_value": [None], "max_value": [2000.0]},
        schema_overrides={"min_value": pl.Float64},
    )
    low, high = dist.get_x_range(data, results, log_scale)
    assert low < 6 < 2000 < high < 5000
    assert low > 0 or not log_scale


def test_get_x_range_without_data():
    """There's still something to draw."""
    empty = pl.DataFrame(
        schema=dict.fromkeys(("value", "weight", "cumulative_weight"), pl.Float64)
    )
    limits = pl.DataFrame(
        schema=dict.fromkeys(("quantile_value", "min_value", "max_value"), pl.Float64)
    )
    assert dist.get_x_range(empty, limits, log_scale=False) == (0, 1)
    assert dist.get_x_range(empty, limits, log_scale=True) == (0.1, 1)


@pytest.mark.parametrize(
    "value,expected", [(0, 0), (-12345.6, -12350), (0.0123, 0.012)]
)
def test_significant_digits(tmp_path, value, expected):
    """Values of any size can be rounded."""
    path = tmp_path / "table.parquet"
    pl.DataFrame({"x": [value]}, schema={"x": pl.Float64}).write_parquet(path)
    digits = 4 if value < 0 else 2
    result = dist.weighted_distribution(
        f"read_parquet('{path}')", "x", significant_digits=digits
    )
    assert result["value"].to_list() == [expected]


def test_read_column_types(fuel_parquet):
    """Get the names and types that DuckDB uses."""
    types = dist.read_column_types(f"read_parquet('{fuel_parquet}')")
    assert set(types.values()) >= {"VARCHAR", "DOUBLE"}
