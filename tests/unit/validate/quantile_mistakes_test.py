"""Unit tests for pudl.validate.quantile_mistakes."""

import numpy as np
import polars as pl
import pytest

from pudl.validate import distributions as dist
from pudl.validate import quantile_checks as qc
from pudl.validate import quantile_mistakes as qm
from pudl.validate import quantile_tests as qt

# Pyrefly only looks for modules in src.
from .conftest import limits, make_distribution  # type: ignore[missing-import]


def test_summarize_mistakes(by_year):
    """Average the sizes of mistakes that are in the same direction."""
    data = dist.select_category(
        by_year, "a"
    )  # This has the same weight in all 10 years.
    mistakes = {"2015": 10, "2016": 1000, "2017": 0.1, "2018": -1, "1900": 10}
    sizes, share = qm.summarize_mistakes(data, mistakes, share=0.5)
    assert sizes == {"too small": 0.1, "too big": pytest.approx(100)}
    assert share == pytest.approx(0.5 * 4 / 10)
    assert qm.summarize_mistakes(data, {"2018": -1}) == ({"wrong sign": 1}, 0.1)
    assert qm.summarize_mistakes(data, {}) == ({}, 0)


def test_summarize_mistakes_uses_weights():
    """Years with more data matter more."""
    data = make_distribution([("a", "2020", 1, 3), ("a", "2021", 1, 1)])
    sizes, share = qm.summarize_mistakes(data, {"2020": 10, "2021": 1000})
    assert sizes == {"too big": pytest.approx(10 ** (3 / 4 * 1 + 1 / 4 * 3))}
    assert share == 1


MANY_LIMITS = limits(
    (0.05, 0.25, None),
    (0.05, None, 1),
    (0.5, 0.8, 1.6),
    (0.95, None, 6),
    (0.95, 2, None),
)


@pytest.fixture
def different_years() -> pl.DataFrame:
    """A distribution with positive and negative values, which is different each year."""
    rng = np.random.default_rng(0)
    return make_distribution(
        [
            ("a", str(2020 + i), value, 1)
            for i in range(6)
            for value in rng.lognormal(0.15 * i, 1, size=200 + 40 * i) - 0.05 * i
        ]
    )


def spread_mistakes(data, mistakes, share, size, wrong) -> pl.DataFrame:
    """Make as much of the data wrong as we need, one row at a time.

    Args:
        data: One category of a distribution.
        mistakes: What the values in some years are multiplied by.
        share: How much of the data in those years is wrong.
        size: What the rest is multiplied by after that.
        wrong: How much of all of the data is wrong.
    """
    rows = data.select("part", "value", "weight").rows()
    total = sum(weight for *_, weight in rows)
    chosen = share * sum(w for year, _, w in rows if year in mistakes) / total
    first = min(wrong / chosen, 1) if chosen else 0
    second = max(wrong - chosen, 0) / (1 - chosen)
    result = []
    for year, value, weight in rows:
        by_choice = share * first * weight if year in mistakes else 0
        by_spreading = second * (weight - by_choice)
        result += [
            ("a", year, value * mistakes.get(year, 1), by_choice),
            ("a", year, value * size, by_spreading),
            ("a", year, value, weight - by_choice - by_spreading),
        ]
    return make_distribution([row for row in result if row[-1] > 0])


@pytest.mark.parametrize("share", [1, 0.3])
@pytest.mark.parametrize(
    "mistakes",
    [
        {},
        {"2025": 10},
        {"2020": 10, "2025": 10},
        {"2021": 1.5, "2024": 1000, "2025": 2},
        {"2020": 0.1, "2024": 100},
        {"2020": 0.5, "2021": 0.001, "2024": 1.5, "2025": 10},
        {"2023": -1},
        {"2022": 2, "2023": -1},
    ],
)
@pytest.mark.parametrize("sizes", [[1.01, 1.5, 10, 1000], [0.99, 0.5, 0.1, 0.001]])
def test_find_passing_shares(different_years, mistakes, sizes, share):
    """The formula has to match what happens if we simulate the mistakes."""
    is_too_big = sizes[0] > 1
    same = {y: f for y, f in mistakes.items() if f > 0 and (f > 1) == is_too_big}
    if not same:  # Use the opposite mistakes instead.
        same = {y: 1 / f for y, f in mistakes.items() if f > 0}
    averages, _ = qm.summarize_mistakes(different_years, same)
    average = next(iter(averages.values()), 1)
    _, chosen = qm.summarize_mistakes(different_years, mistakes, share)
    result = qm.find_passing_shares(
        different_years, MANY_LIMITS, sizes, mistakes, share
    )
    n_stages = 2 if mistakes else 1
    assert len(result) == 6 * len(sizes) * n_stages
    for quantile, name, value, size, start, end, pass_from, pass_to in result.rows():
        assert start <= pass_from <= pass_to <= end
        constraint = qt.QuantileConstraint(quantile=quantile, **{name: value})
        now = mistakes | {
            year: factor ** (np.log(size) / np.log(average))
            for year, factor in same.items()
        }
        edges = [edge for edge in (pass_from, pass_to) if start < edge < end]
        near_edges = [edge + step for edge in edges for step in (-0.003, 0.003)]
        inside = [start + step * (end - start) for step in (0.01, 0.5, 0.99)]
        for wrong in (*inside, *near_edges):
            if not start < wrong < end or any(abs(wrong - e) < 0.002 for e in edges):
                continue
            data = spread_mistakes(different_years, now, share, size, wrong)
            results = dist.evaluate_quantile_constraints(data, {"a": [constraint]})
            expected = pass_from < wrong < pass_to
            assert results["passes"].all() == expected
    stages = result["stage_from"].unique().sort().to_list()
    assert stages == pytest.approx([0, chosen] if mistakes else [0])


@pytest.mark.parametrize(
    "mistakes",
    [{"2021": 1000}, {"2020": 1.5, "2025": 100}, {"2020": 0.1, "2024": 3, "2025": -1}],
)
@pytest.mark.parametrize("share", [1, 0.2])
def test_passing_shares_agree_with_simulation(different_years, mistakes, share):
    """At the size and share of the mistakes, both directions have the same result."""
    wrong = qc.simulate_errors(different_years, mistakes, share)
    sizes, chosen = qm.summarize_mistakes(different_years, mistakes, share)
    for limit in MANY_LIMITS:
        results = dist.evaluate_quantile_constraints(wrong, {"a": [limit]})
        for size in sizes.values():
            passing = qm.combine_limits(
                qm.find_passing_shares(
                    different_years, [limit], [size], mistakes, share
                )
            )
            first, second = passing.rows(named=True)
            assert first["stage_to"] == second["stage_from"] == pytest.approx(chosen)
            passes = first["pass_from"] < first["pass_to"] == first["stage_to"]
            assert passes == results["passes"].all()


def test_find_passing_shares_that_already_fail(by_year):
    data = dist.select_category(by_year, "a")
    passing = qm.find_passing_shares(data, limits((0.5, None, -1)), [10])
    assert passing.select("pass_from", "pass_to").rows() == [(0, 0)]


def test_combine_limits():
    """A share has to be in the ranges of all of the limits."""
    columns = ["quantile", "limit", "value", "factor", "pass_from", "pass_to"]
    rows = [
        (0.05, "min_value", 1, 2, 0, 0.6),
        (0.95, "max_value", 9, 2, 0.2, 1),
        (0.05, "min_value", 1, 3, 0, 0.3),
        (0.95, "max_value", 9, 3, 0.5, 1),
    ]
    combined = qm.combine_limits(pl.DataFrame(rows, schema=columns, orient="row"))
    assert combined.rows() == [(2, 0.2, 0.6), (3, 0.4, 0.4)]


def test_find_first_failure(by_year):
    """Find the smallest share that fails, in either stage."""
    data = dist.select_category(by_year, "a")

    def find(constraint, mistakes, size=1000):
        return qm.find_first_failure(
            qm.find_passing_shares(data, limits(constraint), [size], mistakes)
        )

    at_most_10 = (0.95, None, 10)
    assert find(at_most_10, {}) == pytest.approx(0.05)
    assert find(at_most_10, {"2015": 1000}) == pytest.approx(0.05)  # Half of that year
    assert find((0.8, None, 10), {"2015": 1000}) == pytest.approx(0.2)  # Another year
    assert find(at_most_10, {"2015": 0.001}, size=0.001) is None
    assert find((0.5, None, -1), {"2015": 1000}) == 0  # It already fails.
