"""Tests of the ridgelines that are in tables."""

import re

import numpy as np
import polars as pl
import pytest

from pudl.viz.ridges import Axis, draw_axis, draw_range, draw_ridge, find_tallest
from pudl.viz.theme import format_number


@pytest.mark.parametrize(
    "axis,value,place",
    [
        (Axis(10, 20), 15, 50),
        (Axis(10, 20), 25, 150),
        (Axis(1, 100, log_scale=True), 10, 50),
        (Axis(1, 100, log_scale=True), 0, -np.inf),
        (Axis(1, 100, log_scale=True), -5, -np.inf),
    ],
)
def test_place(axis, value, place):
    """Values that aren't on a log scale are off its left side."""
    assert axis.place(value) == pytest.approx(place)


@pytest.mark.parametrize(
    "axis,ends",
    [
        (Axis(15.86, 28.86), [16, 28]),
        (Axis(0.98, 1.09), [0.98, 1.08]),
        (Axis(-3.2, 7.9), [-3, 7]),
        (Axis(-0.001, 4), [0, 4]),
        (Axis(0.03, 700, log_scale=True), [0.05, 500]),
        (Axis(6, 9, log_scale=True), []),
    ],
)
def test_ends(axis, ends):
    """There's one round number near each end."""
    assert axis.ends() == ends


@pytest.mark.parametrize("log_scale", [True, False])
@pytest.mark.parametrize("low,high", [(1, 2), (0.013, 870), (5, 5.02), (99, 100_000)])
def test_axis_labels_are_inside(low, high, log_scale):
    """All of the labels are on the axis, in order, and there aren't too many."""
    axis = Axis(low, high, log_scale)
    for ticks in (axis.ends(), axis.ticks(5)):
        assert ticks == sorted(set(ticks))
        assert all(-0.01 <= axis.place(tick) <= 100.01 for tick in ticks)
        assert len(ticks) <= 6
        # No two of them look the same.
        assert len({format_number(tick) for tick in ticks}) == len(ticks)


def test_find_tallest():
    """One very narrow peak shouldn't make the other ridges flat."""
    curves = pl.DataFrame({"part": ["a", "b", "c"], "share": [0.1, 0.12, 0.9]})
    assert find_tallest(curves) == pytest.approx(0.36)
    assert find_tallest(curves.with_columns(share=0.0)) == 1


def test_draw_ridge_escapes_text():
    """Names of companies can have characters that mean something else in HTML."""
    curve = pl.DataFrame({"value": [0, 5, 10], "share": [0.0, 1.0, 0.0]})
    ridge = draw_ridge(
        curve,
        Axis(0, 10),
        1,
        "#ffffff",
        tooltip="<b>O'Neil & Co",
        note="<i>",
        ticks=[5],
    )
    assert "<b>O'Neil" not in ridge
    assert "&lt;b&gt;O&#x27;Neil &amp; Co" in ridge
    assert "<b>&lt;i&gt;</b>" in ridge
    assert "M50.00,0V100" in ridge


def test_draw_axis():
    """Labels line up with the ridges."""
    assert "left:25.00%'>5<" in draw_axis(Axis(0, 20), [5], "x & y")


def read_labels(low, high):
    """Get the text and place of the labels below a slider from 0 to 100."""
    picture = draw_range(np.arange(101), np.ones(100), low, high, False, "")
    labels = re.findall(r"<(span|b) style='--at:([\d.]+)%;[^>]*>([^<]*)<", picture)
    return {(tag, text): float(at) for tag, at, text in labels}


@pytest.mark.parametrize(
    "low,high,labels",
    [
        (
            30,
            70,
            {("span", "0"): 0, ("b", "30"): 30, ("b", "70"): 70, ("span", "100"): 100},
        ),
        (0, 100, {("b", "0"): 0, ("b", "100"): 100}),  # Don't write them twice.
        (50, 51, {("span", "0"): 0, ("b", "50 – 51"): 50.5, ("span", "100"): 100}),
        (99, 100, {("span", "0"): 0, ("b", "99 – 100"): 99.5}),
    ],
)
def test_range_labels(low, high, labels):
    """Labels don't overlap, even if the ends of the slider are close to each other."""
    assert read_labels(low, high) == labels
