"""Unit tests for pudl.validate.distribution_summaries."""

import polars as pl
import pytest

from pudl.validate import distribution_summaries as ds
from pudl.validate import distributions as dist

# Pyrefly only looks for modules in src.
from .conftest import make_distribution  # type: ignore[missing-import]


def test_share_of_weight():
    """Parts count separately, and there might not be any data."""
    data = make_distribution([("a", "x", 1, 3), ("a", "y", 1, 1), ("a", "y", 5, 4)])
    share, by_part = ds.share_of_weight(data, pl.col("value") < 3)
    assert share == 0.5
    assert sorted(by_part) == [0.2, 1]
    share, by_part = ds.share_of_weight(data.clear(), pl.col("value") < 3)
    assert share is None
    assert by_part.is_empty()


def test_quantiles_by_part():
    """Each part has its own quantiles, which use the same definition as dbt."""
    rows = [("a", "x", v, w) for v, w in [(10, 2), (20, 3), (30, 5), (40, 10)]]
    result = ds.quantiles_by_part(
        make_distribution([*rows, ("a", "y", 1, 60)]), [0.05, 0.5, 1]
    )
    assert result.rows() == [
        ("a", "x", 4, 0.25, 10, 30, 40),
        ("a", "y", 1, 0.75, 1, 1, 1),
    ]


@pytest.mark.parametrize("quantile", [0, 0.05, 0.31, 0.5, 0.95, 1])
def test_quantiles_match(by_year, quantile):
    """This calculates quantiles in the same way as the other functions."""
    whole = by_year.with_columns(part=pl.lit("all"))
    for category, *_, value in ds.quantiles_by_part(whole, [quantile]).rows():
        data = dist.select_category(by_year, category)
        assert value == dist.distribution_quantile(data, quantile)


def test_summarize_categories(by_year):
    """Categories with little data or a lot of variation are easy to recognize."""
    by_plant = make_distribution([("a", "p1", 1, 9), ("a", "p2", 2, 1), ("b", 3, 1, 1)])
    summary = ds.summarize_categories(by_year, by_plant)
    assert summary["category"].to_list() == ["a", "b"]
    a, b = summary.rows(named=True)
    assert (a["records"], a["years"], a["yearly_variation"]) == (100, 10, 0)
    assert (a["entities"], a["largest_entity"], a["largest_share"]) == (2, "p1", 0.9)
    assert b["yearly_variation"] == pytest.approx(3.03 / 9, rel=0.01)


def test_summarize_ungrouped():
    """It also works without any categories."""
    data = make_distribution([(None, "2020", 1, 1), (None, "2021", 2, 1)])
    summary = ds.summarize_categories(data, data)
    assert summary.select("category", "records", "years", "entities").rows() == [
        (None, 2, 2, 2)
    ]


def test_excluded_share():
    """Parts where everything is excluded still count."""
    everything = make_distribution(
        [("a", "1", 0, 1), ("a", "1", 5, 3), ("a", "2", 0, 1)]
    )
    result = ds.excluded_share(everything, everything.filter(pl.col("value") > 0))
    assert result.rows() == [("a", "1", 0.5, 0.25), ("a", "2", 1, 1)]


def test_find_peaks():
    """Find both peaks, and how much of the data is in each of them."""
    shape = [(-2, 1), (-1, 3), (0, 5), (1, 3), (2, 1)]
    rows = [("two", 1, 10 + v / 2, 2 * w) for v, w in shape]
    rows += [("two", 1, 20 + v / 2, w) for v, w in shape]
    rows += [("one", 1, v, w) for v, w in shape] + [("flat", 1, 5, 1)]
    peaks = ds.find_peaks(make_distribution(rows))
    two = peaks.filter(pl.col("category") == "two")
    assert two["peak"].to_list() == pytest.approx([10, 20], abs=0.5)
    assert two["share"].to_list() == pytest.approx([2 / 3, 1 / 3])
    assert two["high"][0] == two["low"][1]
    assert peaks["category"].to_list().count("flat") == 0


def test_persistent_peaks():
    """Say how many years a peak is in, because some are only a change over time."""
    shape = [(-2, 1), (-1, 3), (0, 5), (1, 3), (2, 1)]
    years = range(2020, 2024)
    rows = [
        ("both", y, x + v / 2, w) for y in years for x in (10, 20) for v, w in shape
    ]
    rows += [
        ("jump", y, (10 if y < 2023 else 20) + v / 2, w)
        for y in years
        for v, w in shape
    ]
    peaks = ds.find_peaks(make_distribution(rows)).select(
        "category", "lowest_year", "highest_year", "years_present", "years"
    )
    assert peaks.sort("category", "years_present").rows() == [
        ("both", 0.5, 0.5, 4, 4),
        ("both", 0.5, 0.5, 4, 4),
        ("jump", 0, 1, 1, 4),
        ("jump", 0, 1, 3, 4),
    ]


def test_smooth_parts():
    """Each part has its own curve, whose area is its share of the weight in the bins."""
    data = make_distribution([("a", "2021", 5, 1), ("a", "2020", 2, 3)])
    curves = ds.smooth_parts(data, range(-20, 31), sigma=2)
    assert curves["part"].unique(maintain_order=True).to_list() == ["2020", "2021"]
    for part, value in (("2020", 2), ("2021", 5)):
        curve = curves.filter(pl.col("part") == part)
        assert curve["share"].sum() == pytest.approx(1)
        assert curve.sort("share")["value"].to_list()[-1] == value + 0.5


def test_common_values():
    """List the values with the most weight, but not the rare ones."""
    rows = [("a", 1, 5, 60), ("a", 2, 5, 10), ("a", 1, 7, 29), ("a", 1, 9, 1)]
    data = make_distribution(rows)
    assert ds.common_values(data).rows() == [("a", 5, 2, 0.7), ("a", 7, 1, 0.29)]
    assert len(ds.common_values(data, n_values=1)) == 1


def test_describe_range():
    """Show which parts are in a range, and which are only there."""
    data = make_distribution(
        [("a", "p1", 1, 3), ("a", "p2", 1, 1), ("a", "p2", 9, 9), ("a", "p3", 9, 1)]
    )
    assert ds.describe_range(data, "a", 0, 2).rows() == [
        ("p1", 1, 0.75, 1),
        ("p2", 1, 0.25, 0.1),
    ]
