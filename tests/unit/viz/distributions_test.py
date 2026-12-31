"""Tests of the interactive charts of distributions."""

from typing import Any

import numpy as np
import plotly.graph_objects as go
import polars as pl
import pytest

from pudl.validate import distributions as dist
from pudl.validate import quantile_checks as qc
from pudl.validate import quantile_mistakes as qm
from pudl.validate import quantile_tests as qt
from pudl.viz.distributions import (
    _find_bands,
    _find_runs,
    _spread_out,
    describe_factor,
    describe_limit,
    draw_detection,
    format_factor,
)


@pytest.mark.parametrize(
    "factor,short,long",
    [
        (1000, "×1k", "1,000 times too big"),
        (0.001, "÷1k", "1,000 times too small"),
        (1.5, "×1.5", "1.5 times too big"),
        (1 / 1.1, "÷1.1", "1.1 times too small"),
        (-1, "×−1", "The wrong sign"),
    ],
)
def test_factors(factor, short, long):
    """Mistakes have a short name and a long one."""
    assert format_factor(factor) == short
    assert describe_factor(factor) == long


def test_describe_limit():
    """Limits use the notation of a quantile function."""
    assert describe_limit(0.05, "min_value", 18) == "Q(0.05) ≥ 18"
    assert describe_limit(0.95, "max_value", 28.05) == "Q(0.95) ≤ 28.05"


@pytest.mark.parametrize("n", [1, 3, 20])
def test_spread_out(n):
    """Labels stay in order, far enough apart, and on the chart."""
    rng = np.random.default_rng(n)
    for _ in range(50):
        heights = sorted(rng.uniform(0, 2, size=n), reverse=True)
        places = _spread_out(heights, gap=0.1, low=0, high=2)
        assert len(places) == n
        assert all(a - b > 0.1 - 1e-9 for a, b in zip(places, places[1:], strict=False))
        assert places[-1] >= -1e-9 and places[0] <= 2 + 1e-9


def test_spread_out_leaves_space_alone():
    """Labels that aren't too close don't move."""
    assert _spread_out([1.5, 1, 0.2], gap=0.1, low=0, high=2) == [1.5, 1, 0.2]


def test_find_runs():
    """Find each group of true values."""
    assert _find_runs([True, True, False, True]) == [slice(0, 2), slice(3, 4)]
    assert _find_runs([False]) == []


# ----------------------------- How bad does a mistake have to be? -----------------------------

LIMITS = [
    qt.QuantileConstraint(quantile=0.05, min_value=20),
    qt.QuantileConstraint(quantile=0.5, min_value=22, max_value=26),
    qt.QuantileConstraint(quantile=0.95, max_value=28),
]


@pytest.fixture(scope="module")
def by_year() -> pl.DataFrame:
    """The heat content of coal in each of 10 years, from 1,440 deliveries."""
    rng = np.random.default_rng(0)
    data = pl.DataFrame(
        {
            "category": pl.Series([None] * 1440, dtype=pl.String),
            "part": [str(year) for year in range(2016, 2026) for _ in range(144)],
            "value": 24 + 1.2 * rng.normal(size=1440).clip(-3, 3),
            "weight": rng.lognormal(3, 1, size=1440),
            "records": 1,
        }
    )
    return data.sort("value").with_columns(cumulative_weight=pl.col("weight").cum_sum())


def find_passing(by_year, mistakes, share=1.0, limits=LIMITS):
    """Find what passes in both directions, like the notebook does."""
    sizes, wrong = qm.summarize_mistakes(by_year, mistakes, share)
    steps = 10 ** np.linspace(0, 3, 40)
    passing = pl.concat(
        qm.find_passing_shares(
            by_year,
            limits,
            sorted({*(steps**side).tolist(), sizes.get(name, 1.0)}),
            mistakes,
            share,
        ).with_columns(side=side)
        for name, side in (("too small", -1), ("too big", 1))
    )
    return passing, sizes, wrong


MISTAKES = [
    {},
    {"2025": 1000},
    {"2025": 1000, "2024": 10, "2023": 2},
    {"2016": 0.1, "2025": 1000},
    {"2016": 0.9, "2017": 1.1, "2018": -1},
    {"2020": -1},
    {str(year): 1.01 for year in range(2016, 2026)},
]


@pytest.mark.parametrize("share", [1, 0.02])
@pytest.mark.parametrize("mistakes", MISTAKES)
def test_mistakes_are_on_the_line(by_year, mistakes, share):
    """There's one line, all of your mistakes are on it, and it says which years they're in."""
    passing, sizes, wrong = find_passing(by_year, mistakes, share)
    years = dict.fromkeys(mistakes, wrong / max(len(mistakes), 1))
    fig = draw_detection(passing, "weight", years, wrong, sizes, fails=True)
    layout: Any = fig.layout
    data: Any = fig.data
    dashed = [shape for shape in layout.shapes if shape.line.dash == "dash"]
    markers = [trace for trace in data if trace.mode == "markers+text"]
    assert len(dashed) == (1 if mistakes else 0)
    assert len(markers) == len(sizes)
    for marker in markers:
        assert marker.y[0] == pytest.approx(dashed[0].y0) == pytest.approx(100 * wrong)
    labels = " ".join(note.text for note in layout.annotations)
    assert all(year in labels for year in mistakes)
    assert ("Total" in labels) == (len(mistakes) > 1)


@pytest.mark.parametrize("share", [1, 0.3])
@pytest.mark.parametrize("mistakes", MISTAKES[1:])
def test_gray_area_agrees_with_the_test(by_year, mistakes, share):
    """A mistake is in the gray area exactly when the test would pass."""
    passing, sizes, wrong = find_passing(by_year, mistakes, share)
    results = dist.evaluate_quantile_constraints(
        qc.simulate_errors(by_year, mistakes, share), {None: LIMITS}
    )
    for name, size in sizes.items():
        side = -1 if name == "too small" else 1
        is_gray = any(
            row["low"] < row["high"] and row["low"] <= wrong <= row["high"] + 1e-9
            for band in _find_bands(passing.filter(side=side))
            for row in band.filter(factor=size).iter_rows(named=True)
        )
        assert is_gray == results["passes"].all()


def test_gray_area_has_no_gap(by_year):
    """Tiny mistakes always pass, below the line for the years you chose and above it."""
    passing, _, wrong = find_passing(by_year, {"2025": 1000})
    assert 0 < wrong < 1
    for side in (-1, 1):
        area, other_area = _find_bands(passing.filter(side=side))
        assert area.filter(factor=1).select("low", "high").rows() == [(0, 1)]
        assert not other_area["is_drawn"].any()


def find_labels(fig: go.Figure) -> dict[int, list[float]]:
    """Get the heights of the labels on each side, in pixels."""
    layout: Any = fig.layout
    low, high = layout.yaxis.range
    heights = {-1: [], 1: []}
    for note in layout.annotations:
        if note.text.startswith("Q("):
            heights[int(np.sign(note.x))].append(335 * note.y / (high - low))
    return heights


CLOSE_LIMITS = [
    qt.QuantileConstraint(quantile=quantile, min_value=20)
    for quantile in (0.05, 0.07, 0.082, 0.2)
]


@pytest.mark.parametrize("limits", [LIMITS, CLOSE_LIMITS], ids=["usual", "close"])
@pytest.mark.parametrize("mistakes", MISTAKES)
def test_limit_labels_dont_overlap(by_year, mistakes, limits):
    """Each label has its own space, or is left out."""
    passing, sizes, wrong = find_passing(by_year, mistakes, limits=limits)
    fig = draw_detection(passing, wrong=wrong, sizes=sizes)
    heights = find_labels(fig)
    assert heights[-1], "Values that are too small always make a minimum fail."
    for side in heights.values():
        assert all(np.diff(sorted(side)) > 14)
