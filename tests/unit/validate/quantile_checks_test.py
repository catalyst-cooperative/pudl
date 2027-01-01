"""Unit tests for pudl.validate.quantile_checks."""

import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from pudl.validate import distribution_summaries as ds
from pudl.validate import distributions as dist
from pudl.validate import quantile_checks as qc

# Pyrefly only looks for modules in src.
from .conftest import limits, make_distribution  # type: ignore[missing-import]


def test_leave_out_parts(by_year):
    """Counting parts 0 times is the same as never having had them."""
    expected = by_year.filter(pl.col("part") > "2016").drop("cumulative_weight")
    result = qc.reweight_parts(by_year, {"2015": 0, "2016": 0})
    assert result.drop("cumulative_weight").equals(expected)
    assert result.group_by("category").agg(pl.col("cumulative_weight").max()).sort(
        "category"
    ).rows() == [("a", 80), ("b", 8)]
    assert qc.reweight_parts(by_year, dict.fromkeys(by_year["part"], 0)).is_empty()


def test_leave_out_missing_parts():
    """Records that don't belong to any part can be left out too."""
    data = make_distribution([("a", None, 1, 1), ("a", "2020", 2, 1)])
    assert qc.reweight_parts(data, {None: 0})["value"].to_list() == [2]
    assert qc.reweight_parts(data, {"2020": 0})["value"].to_list() == [1]


def test_repeat_parts(by_year):
    """Parts that count more have a bigger share, and move the median toward them."""
    result = qc.reweight_parts(by_year, {"2023": 4, "2024": 4})
    shares = dict(
        ds.quantiles_by_part(dist.select_category(result, "b"), [])[
            "part", "share"
        ].rows()
    )
    assert shares["2024"] == pytest.approx(4 / 16)
    assert shares["2015"] == pytest.approx(1 / 16)
    # The median moves toward the years that count more.
    data = dist.select_category(result, "b")
    assert dist.distribution_quantile(data, 0.5) == 8


def test_reweight_parts(by_year):
    by_year = dist.select_category(by_year, "a")
    result = qc.reweight_parts(by_year, {"2023": 0, "2024": 3})
    before = dict(by_year.group_by("part").agg(pl.col("weight").sum()).rows())
    after = dict(result.group_by("part").agg(pl.col("weight").sum()).rows())
    assert "2023" not in after
    assert after["2024"] == pytest.approx(3 * before["2024"])
    assert after["2022"] == before["2022"]
    assert result["cumulative_weight"].max() == pytest.approx(result["weight"].sum())
    assert qc.reweight_parts(by_year, {}).equals(by_year)


def test_simulate_error():
    """Only the chosen share of the chosen part changes."""
    data = make_distribution([("a", "1", 1, 1), ("a", "2", 2, 4)])
    wrong = qc.simulate_errors(data, {"2": 10}, share=0.25)
    assert wrong.select("part", "value", "weight", "cumulative_weight").rows() == [
        ("1", 1, 1, 1),
        ("2", 2, 3, 4),
        ("2", 20, 1, 5),
    ]
    assert len(qc.simulate_errors(data, 10)) == 2


def test_simulate_error_in_large_table():
    """Polars divides large tables among several threads, which can break some filters."""
    schema = {"category": pl.String, "part": pl.String}
    data = pl.DataFrame({"value": np.arange(1.0, 50_001)}).with_columns(
        pl.lit(None, dtype).alias(name) for name, dtype in schema.items()
    )
    data = data.with_columns(weight=1.0, records=1, cumulative_weight=pl.col("value"))
    wrong = qc.simulate_errors(data, 1)
    assert wrong["weight"].sum() == len(data)
    assert dist.distribution_quantile(wrong, 0.5) == 25_000


def test_simulate_errors(by_year):
    """Making several errors at once is the same as making them one at a time."""
    columns = ["category", "part", "value", "weight"]
    both = qc.simulate_errors(by_year, {"2023": 10, "2024": 0.1}, share=0.5)
    first = qc.simulate_errors(by_year, {"2023": 10}, 0.5)
    second = qc.simulate_errors(first, {"2024": 0.1}, 0.5)
    for result, expected in (
        (both, second),
        (qc.simulate_errors(by_year, {}), by_year),
    ):
        assert_frame_equal(
            result.select(columns).sort(columns), expected.select(columns).sort(columns)
        )


def test_sample_parts(by_year):
    """Quantiles only vary between draws if the parts are different from each other."""
    constraints: qc.Constraints = {
        "a": limits((0.5, 5, 5)),
        "b": limits((0.5, 4, 7)),
    }
    result = qc.sample_parts(by_year, constraints, n_parts=3, n_draws=50)
    a, b = (result.filter(pl.col("category") == name) for name in "ab")
    assert a["draw"].to_list() == list(range(50))
    assert a["passes"].all()
    assert b["quantile_value"].n_unique() > 3
    assert set(b["passes"]) == {True, False}
    for row in b.rows(named=True):
        assert len(set(row["drawn"])) == 3
        # In b, the value is the number of years since 2014.
        assert row["quantile_value"] == int(row["drawn"][1]) - 2014
    assert result.equals(qc.sample_parts(by_year, constraints, 3, 50))
    assert not result.equals(qc.sample_parts(by_year, constraints, 3, 50, seed=1))


def test_sample_half_of_each_category(by_year):
    """A short history isn't compared with the number of years in the whole table."""
    short = make_distribution(
        [("c", year, year - 2019, 1) for year in range(2020, 2024)]
    )
    data = pl.concat([by_year, short])
    constraints: qc.Constraints = {c: limits((0.5, 1, None)) for c in "bc"}
    result = qc.sample_parts(data, constraints)
    n_drawn = result.group_by("category").agg(pl.col("drawn").list.len().unique())
    assert dict(n_drawn.rows()) == {"b": [5], "c": [2]}
    # Choosing 5 of the 4 years would always give the same answer.
    values = result.filter(pl.col("category") == "c")["quantile_value"]
    assert set(values) == {1, 2, 3}


def test_sample_everything(by_year):
    """There's only one way to choose all of the parts, or more than there are."""
    constraints: qc.Constraints = {"b": limits((0.5, 1, None))}
    result = qc.sample_parts(by_year, constraints, n_parts=99, n_draws=5)
    assert result["quantile_value"].to_list() == [5] * 5


def test_sample_nothing(by_year):
    """Categories without any data have nothing to draw."""
    assert qc.sample_parts(by_year, {"c": limits((0.5, 1, None))}, 3).is_empty()


def test_leave_one_out():
    """Find the part that a constraint depends on."""
    data = make_distribution(
        [(None, "big", 10, 6), (None, "small", 1, 3), (None, "tiny", 1, 1)]
    )
    constraints: qc.Constraints = {None: limits((0.5, 5, None))}
    result = qc.leave_one_out(data, constraints)
    assert result["left_out"].to_list() == ["big", "small", "tiny"]
    assert result["passes"].to_list() == [False, True, True]
    assert result["share"].to_list() == [0.6, 0.3, 0.1]
    assert len(qc.leave_one_out(data, constraints, n_parts=1)) == 1
    assert qc.leave_one_out(data, {}).is_empty()


@pytest.mark.parametrize("n_last,expected", [(1, "2023"), (10, "2024")])
def test_recent_full_years(n_last, expected):
    """Skip the last year if it's incomplete."""
    rows = [("a", year, v, 1) for year in range(2020, 2024) for v in range(10)]
    rows += [("a", 2024, v, 1) for v in range(n_last)]
    years = qc.recent_full_years(make_distribution(rows))
    assert len(years) == 3
    assert years[-1] == expected


def test_project_forward(by_year):
    """A trend moves the quantiles, but nothing else does."""
    # Adding a multiple of 3 years avoids rounding errors in the weights.
    future = qc.project_forward(by_year, n_years=9)
    weights = future.group_by("category").agg(pl.col("weight").sum())
    assert dict(weights.rows()) == pytest.approx({"a": 190, "b": 19})
    for category, now, later in [("a", 5, 5), ("b", 5, 8)]:
        medians = [
            dist.distribution_quantile(dist.select_category(data, category), 0.5)
            for data in (by_year, future)
        ]
        assert medians == [now, later]


def test_describe_limits(by_year):
    """Test each limit separately, to find out which errors make it fail."""
    described = qc.describe_limits(by_year, {"a": limits((0.5, 4, 9), (0.05, 2, None))})
    low, high, failing = described.rows(named=True)
    assert (low["limit"], low["too_small"], low["too_big"]) == ("min_value", 1.5, None)
    assert (high["limit"], high["too_small"], high["too_big"]) == ("max_value", None, 2)
    assert (low["share_below"], low["lowest_year"], low["highest_year"]) == (
        (pytest.approx(0.4),) * 3
    )
    assert low["wrong_sign"] is None  # There are no negative values.
    assert [low["passes"], high["passes"], failing["passes"]] == [True, True, False]


@pytest.mark.parametrize(
    "values,constraint,expected",
    [
        ([1, 2, 3], (0.5, 1, 3), None),
        ([1, 2, 3], (0.5, 5, None), "already fails"),
        ([0, 0, 3], (0.5, 0, None), "can never fail"),
        ([1, 2, 3], (0.05, 0, None), "can never fail"),
        # This would find values that have the wrong sign.
        ([-1, 2, 3], (0.5, 0, None), None),
    ],
)
def test_find_bad_limits(values, constraint, expected):
    """Limits have to pass now, but be able to fail."""
    data = make_distribution([(None, 1, value, 1) for value in values])
    described = qc.describe_limits(data, {None: limits(constraint)})
    problems = qc.find_bad_limits(described)
    assert len(problems) == (expected is not None)
    assert expected is None or expected in problems[0]


def test_limits_without_data(by_year):
    """A category that doesn't exist can't pass."""
    described = qc.describe_limits(by_year, {"z": limits((0.5, 1, None))})
    assert qc.find_bad_limits(described) == [
        "z: the min_value of 1 on quantile 0.5 has no data to check."
    ]


def test_measure_sensitivity(by_year):
    """Find the smallest errors that are caught."""
    constraints: qc.Constraints = {
        "a": limits((0.05, 0.8, None), (0.95, None, 18)),
        "b": limits((0.5, None, 1)),  # This already fails.
    }
    described = qc.describe_limits(by_year, constraints)
    sensitivity = qc.measure_sensitivity(by_year, constraints, described)
    a, b = sensitivity.rows(named=True)
    assert a == {
        "category": "a",
        "all_too_big": 2,
        "all_too_small": 1.5,
        "share_10x_too_big": 0.1,
        "share_10x_too_small": 0.1,
        "years": 10,
        "years_10x_too_big_missed": 0,
        "years_10x_too_small_missed": 0,
    }
    assert set(b.values()) == {"b", None}
