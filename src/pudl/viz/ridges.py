"""Ridgelines where every ridge is in a row of a table, next to a control or some numbers.

Plotly can't put controls beside its ridges, so these are HTML and SVG instead. Each ridge
is in the same row as what it's about, so they always line up, even if the table is sorted.
Put them in a table with the ``ridge-table`` class. The styles are in ``notebook.css``.
"""

import html
from collections.abc import Sequence
from dataclasses import dataclass

import numpy as np
import polars as pl

from pudl.viz.theme import COLORS, fade, format_number

OVERLAP = 1.7
"""How tall the ridges are, compared to their rows."""


@dataclass
class Axis:
    """The x-axis that all of the ridges in a table share."""

    low: float
    high: float
    log_scale: bool = False

    def place(self, value: float) -> float:
        """Find where a value goes, from 0 on the left to 100 on the right."""
        if self.log_scale:
            if value <= 0:
                return -np.inf
            low, high, value = np.log10([self.low, self.high, value])
        else:
            low, high = self.low, self.high
        return float(100 * (value - low) / (high - low))

    def ends(self) -> list[float]:
        """Choose one round number near each end, for when there's little space.

        They have at most one decimal, unless the whole axis is too short for that.
        """
        inside = np.array([])
        if self.log_scale:
            powers = np.arange(
                np.floor(np.log10(self.low)), np.ceil(np.log10(self.high)) + 1
            )
            ticks = np.sort(np.outer(10.0**powers, [1, 2, 5]).ravel())
            inside = ticks[(ticks >= self.low) & (ticks <= self.high)]
        else:
            # Use the roundest numbers that are still close to both ends.
            space = 0.12 * (self.high - self.low)
            power = np.floor(np.log10(self.high - self.low))
            for step in np.outer(
                10.0 ** np.arange(power, power - 3, -1), [5, 2, 1]
            ).flat:
                first = np.ceil(self.low / step - 1e-9) * step
                last = np.floor(self.high / step + 1e-9) * step
                inside = np.array([first, last])
                if first - self.low <= space and self.high - last <= space:
                    break
        ticks = [float(f"{tick:.6g}") + 0.0 for tick in inside]  # Without -0
        return sorted({ticks[0], ticks[-1]}) if ticks else []

    def ticks(self, n: int) -> list[float]:
        """Choose about ``n`` round numbers."""
        if self.log_scale:
            powers = np.arange(
                np.floor(np.log10(self.low)), np.ceil(np.log10(self.high)) + 1
            )
            ticks = 10.0**powers
            inside = ticks[(ticks >= self.low) & (ticks <= self.high)]
            if len(inside) >= 2:
                return inside[:: int(np.ceil(len(inside) / n))].tolist()
        rough = (self.high - self.low) / n
        power = 10.0 ** np.floor(np.log10(rough))
        step = power * next(m for m in (1, 2, 5, 10) if m * power >= rough)
        first = np.ceil(self.low / step) * step
        ticks = np.arange(first, self.high + step / 1e6, step)
        return [float(f"{tick:.6g}") + 0.0 for tick in ticks]  # Without -0


def draw_axis(axis: Axis, ticks: list[float], title: str = "") -> str:
    """Draw the numbers and the title that go below the last ridge."""
    numbers = "".join(
        f"<span style='left:{axis.place(tick):.2f}%'>{format_number(tick)}</span>"
        for tick in ticks
    )
    return (
        f"<div class='ridge-axis'><div>{numbers}</div><p>{html.escape(title)}</p></div>"
    )


def find_tallest(curves: pl.DataFrame) -> float:
    """Choose the height of the tallest ridge.

    Curves with a very narrow peak would make all of the others flat, so those get cut off.
    """
    peaks = curves.group_by("part").agg(pl.col("share").max())["share"].to_numpy()
    return float(min(peaks.max(), 3 * np.median(peaks))) or 1


def draw_ridge(
    curve: pl.DataFrame,
    axis: Axis,
    tallest: float,
    color: str,
    opacity: float = 0.35,
    tooltip: str = "",
    note: str = "",
    ticks: Sequence[float] = (),
) -> str:
    """Draw the distribution of one part of the data.

    Args:
        curve: One part of the output of :func:`~pudl.validate.distribution_summaries.smooth_parts`.
        axis: The x-axis.
        tallest: The output of :func:`find_tallest`.
        color: The color of the ridge.
        opacity: How much color to fill it with. If it's 0, the outline is faint too.
        tooltip: What to say when the mouse is over it.
        note: Something to say at the right end.
        ticks: Where to draw lines behind it, to match :func:`draw_axis`.
    """
    # The SVG is 100 units wide and 100 units tall, and gets stretched to fill its cell.
    x = [axis.place(value) for value in curve["value"]]
    y = 100 - 100 * OVERLAP * (curve["share"].to_numpy() / tallest).clip(max=1)
    line = "L".join(f"{a:.1f},{b:.1f}" for a, b in zip(x, y, strict=True))
    grid = "".join(
        f"<path d='M{axis.place(tick):.2f},0V100' stroke='{COLORS['grid']}'/>"
        for tick in ticks
    )
    outline = fade(color, 1 if opacity else 0.35)
    return (
        f"<div class='ridge' data-tooltip='{html.escape(tooltip, quote=True)}'>"
        "<svg viewBox='0 0 100 100' preserveAspectRatio='none' aria-hidden='true'>"
        f"{grid}"
        # The first one hides the ridge behind this one, because the second is transparent.
        f"<path d='M0,100L{line}L100,100Z' fill='{COLORS['background']}'/>"
        f"<path d='M0,100L{line}L100,100Z' fill='{fade(color, opacity)}'/>"
        f"<path d='M0,100L{line}L100,100' fill='none' stroke='{outline}' stroke-width='1.5'/>"
        f"</svg>{f'<b>{html.escape(note)}</b>' if note else ''}</div>"
    )


def draw_range(
    edges: np.ndarray,
    shares: np.ndarray,
    low: float,
    high: float,
    log_scale: bool,
    slider: str,
) -> str:
    """Draw a small histogram with a slider below it, and highlight what's selected.

    Args:
        edges: The edges of the histogram's bins.
        shares: The share of the weight in each bin.
        low: The low end of the selected range.
        high: The high end of the selected range.
        log_scale: Whether the x-axis has a log scale.
        slider: The HTML of a slider that goes from the first edge to the last one.
    """
    axis = Axis(float(edges[0]), float(edges[-1]), log_scale)
    left, right = max(axis.place(low), 0), min(axis.place(high), 100)
    tallest = shares.max() or 1
    points = [
        f"{axis.place(edge):.2f},{100 - 100 * share / tallest:.1f}"
        for start, end, share in zip(edges[:-1], edges[1:], shares, strict=True)
        for edge in (start, end)
    ]
    path = f"M0,100L{'L'.join(points)}L100,100Z"

    # The labels are centered below the ends of the slider, but don't go past its edges. If they'd
    # overlap, combine them. Digits are about 1.4% as wide as the slider when it's narrow.
    texts = [format_number(value) for value in (low, high)]
    halves = [0.7 * len(text) for text in texts]
    centers = np.clip([left, right], halves, [100 - half for half in halves])
    if centers[1] - centers[0] < sum(halves) + 2:
        labels = [((left + right) / 2, " – ".join(texts))]
    else:
        labels = [(left, texts[0]), (right, texts[1])]

    def is_free(position, text):
        """Check whether there's space for the number at one edge of the histogram."""
        return all(
            abs(position - place) > 1.4 * (len(text) + len(other)) + 1
            for place, other in labels
        )

    edge_labels = [(0, format_number(edges[0])), (100, format_number(edges[-1]))]
    chosen = "".join(
        f"<{tag} style='--at:{position:.2f}%;--width:{len(text)}ch'>{text}</{tag}>"
        for tag, group in (
            ("span", [label for label in edge_labels if is_free(*label)]),
            ("b", labels),
        )
        for position, text in group
    )
    return (
        "<div class='range-picker'>"
        "<svg viewBox='0 0 100 100' preserveAspectRatio='none' aria-hidden='true'>"
        f"<clipPath id='selected-range'><rect x='{left:.2f}' y='0' "
        f"width='{max(right - left, 0.3):.2f}' height='100'/></clipPath>"
        f"<path d='{path}' fill='{fade(COLORS['data'], 0.18)}' "
        f"stroke='{fade(COLORS['data'], 0.5)}'/>"
        f"<path d='{path}' fill='{fade(COLORS['data'], 0.75)}' stroke='{COLORS['data']}' "
        "clip-path='url(#selected-range)'/></svg>"
        f"{slider}<div class='range-labels'>{chosen}</div></div>"
    )
