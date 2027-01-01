"""Interactive charts of one distribution and its limits, made with Plotly.

Distributions are on top, and below them is one row for each constraint, whose bar is the
range that it allows. The statistics all come from other modules in
:mod:`pudl.validate`. This only draws them.
"""

from dataclasses import dataclass

import numpy as np
import plotly.graph_objects as go
import polars as pl
from plotly.subplots import make_subplots

from pudl.validate.quantile_mistakes import combine_limits
from pudl.viz.ridges import OVERLAP, find_tallest
from pudl.viz.theme import COLORS, blend, fade, format_number, format_share, style

ROW_HEIGHT = 34
"""How tall each constraint is, in pixels."""


def _add_histogram(fig, name, edges, shares, color, opacity, units, width=1.5):
    """Draw the outline of a histogram, and fill it in."""
    percent = 100 * np.append(shares, shares[-1])
    hover = [
        f"<b>{name}</b><br>{format_number(low)} to {format_number(high)}"
        f"<br>{format_share(share)} of the {units}"
        for low, high, share in zip(edges[:-1], edges[1:], shares, strict=True)
    ]
    fig.add_scatter(
        name=name,
        x=edges,
        y=percent,
        mode="lines",
        line={"color": color, "width": width, "shape": "hv"},
        fill="tozeroy",
        fillcolor=fade(color, opacity),
        hovertext=[*hover, hover[-1]],
        hoverinfo="text",
        row=1,
        col=1,
    )


def _get_limits(row: dict, low: float, high: float) -> tuple[float, float]:
    """Get the ends of the range that a constraint allows, as far as they're visible."""
    start = low if row["min_value"] is None else row["min_value"]
    end = high if row["max_value"] is None else row["max_value"]
    return float(np.clip(start, low, high)), float(np.clip(end, low, high))


def _describe_result(name: str, row: dict) -> str:
    """Explain one constraint in a tooltip."""
    limits = [
        f"{label} {format_number(row[key])}"
        for label, key in (("at least", "min_value"), ("at most", "max_value"))
        if row[key] is not None
    ]
    return (
        f"<b>{name}: quantile {row['quantile']:g}</b>"
        f"<br>Value: {format_number(row['quantile_value'])}"
        f"<br>Should be {' and '.join(limits)}"
        f"<br>{'✓ Passes' if row['passes'] else '✗ Fails'}"
    )


def _add_band(
    fig: go.Figure, edges: np.ndarray, band: tuple[np.ndarray, np.ndarray]
) -> None:
    """Show the range that each bar of a histogram is usually in."""
    for y, fill in ((band[0], None), (band[1], "tonexty")):
        fig.add_scatter(
            name="Middle 90% of the tries",
            x=edges,
            y=100 * np.append(y, y[-1]),
            mode="lines",
            line={"width": 0, "shape": "hv"},
            fill=fill,
            fillcolor=fade(COLORS["changed"], 0.45),
            hoverinfo="skip",
            showlegend=fill is not None,
            row=1,
            col=1,
        )


def _describe_edges(
    fig: go.Figure,
    edges: tuple[float, float],
    beyond: tuple[float, float],
    before: tuple[float, float],
) -> None:
    """Say how much of the weight is beyond each edge, and highlight it if that changed."""
    for x, edge, share, old_share, text, side in zip(
        (0, 1),
        edges,
        beyond,
        before,
        ("← {} is below {}", "{} is above {} →"),
        ("left", "right"),
        strict=True,
    ):
        if share < 0.001:
            continue
        has_changed = abs(share - old_share) >= 0.001
        fig.add_annotation(
            x=x,
            y=1,
            xref="x domain",
            yref="y domain",
            text=text.format(format_share(share), format_number(edge)),
            showarrow=False,
            xanchor=side,
            yanchor="bottom",
            font={"size": 14, "color": COLORS["changed" if has_changed else "muted"]},
        )


def _get_draws(draws: pl.DataFrame, row: dict) -> pl.DataFrame:
    """Get the results for one constraint from every random selection."""
    return draws.filter(
        (pl.col("quantile") == row["quantile"])
        & pl.col("min_value").eq_missing(pl.lit(row["min_value"], pl.Float64))
        & pl.col("max_value").eq_missing(pl.lit(row["max_value"], pl.Float64))
    ).drop_nulls("quantile_value")


def _add_limits(fig, rows, low, high, values):
    """Draw the range that each constraint allows, with its limits at the ends.

    A limit's label goes beside it, or below it if one of the ``values`` that we're going
    to mark in that row would cover the label.
    """
    is_log = fig.layout.xaxis.type == "log"

    def scale(x):
        return np.log10(x) if is_log else np.asarray(x, dtype=float)

    label_width = 0.1 * (scale(high) - scale(low))
    for position, row in enumerate(rows):
        start, end = _get_limits(row, low, high)
        marks = scale(np.clip(values[position], low, high))
        fig.add_scatter(
            x=[start, end],
            y=[position, position],
            mode="lines",
            line={"color": COLORS["allowed"], "width": 9},
            hoverinfo="skip",
            row=2,
            col=1,
        )
        for name, x, anchor, arrow in (
            ("min_value", start, "right", "triangle-left"),
            ("max_value", end, "left", "triangle-right"),
        ):
            if row[name] is None:  # There's no limit on this side.
                fig.add_scatter(
                    x=[x],
                    y=[position],
                    mode="markers",
                    marker={"symbol": arrow, "size": 14, "color": COLORS["allowed"]},
                    hovertext="No limit on this side",
                    hoverinfo="text",
                    cliponaxis=False,
                    row=2,
                    col=1,
                )
            else:
                # The names of the quantiles are to the left of the lowest value.
                if anchor == "right":
                    marks = np.append(marks, scale(low))
                distance = marks - scale(x) if anchor == "left" else scale(x) - marks
                is_covered = ((distance >= 0) & (distance < label_width)).any()
                shift = -6 if anchor == "right" else 6
                fig.add_annotation(
                    x=float(scale(x)),
                    y=position,
                    text=format_number(row[name]),
                    showarrow=False,
                    xanchor="center" if is_covered else anchor,
                    xshift=0 if is_covered else shift,
                    yshift=-15 if is_covered else 0,
                    font={"size": 14, "color": COLORS["text"]},
                    row=2,
                    col=1,
                )


def _add_values(fig, name, results, low, high, is_reference=False):
    """Mark the value of each quantile. If it's beyond the edge, say what it is."""
    for position, row in enumerate(results):
        value = row["quantile_value"]
        if value is None:
            continue
        x = float(np.clip(value, low, high))
        color = COLORS["pass"] if row["passes"] else COLORS["fail"]
        symbol = "circle" if row["passes"] else "x"
        if value != x and not is_reference:
            is_low = value < x
            text = format_number(value)
            fig.add_annotation(
                x=np.log10(x) if fig.layout.xaxis.type == "log" else x,
                y=position,
                text=f"← {text}" if is_low else f"{text} →",
                showarrow=False,
                xanchor="left" if is_low else "right",
                yshift=16,
                font={"size": 14, "color": color},
                row=2,
                col=1,
            )
        if is_reference:
            marker = {
                "symbol": "circle-open",
                "size": 13,
                "color": COLORS["bright"],
                "line": {"width": 2},
            }
        else:
            marker = {
                "symbol": symbol,
                "size": 14 if symbol == "circle" else 13,
                "color": color,
                "line": {"color": COLORS["background"], "width": 1.5},
            }
            if value == x:  # Connect it to the distribution.
                fig.add_shape(
                    type="line",
                    x0=x,
                    x1=x,
                    y0=0,
                    y1=1,
                    yref="y domain",
                    line={"color": color, "width": 1.5, "dash": "dot"},
                    row=1,
                    col=1,
                )
        fig.add_scatter(
            x=[x],
            y=[position],
            mode="markers",
            marker=marker,
            hovertext=_describe_result(name, row),
            hoverinfo="text",
            cliponaxis=False,
            row=2,
            col=1,
        )


def _add_draws(fig, draws, rows, low, high):
    """Draw a dot for the value of each quantile in every random selection."""
    rng = np.random.default_rng(0)
    for position, row in enumerate(rows):
        same = _get_draws(draws, row)
        fig.add_scatter(
            x=np.clip(same["quantile_value"], low, high),
            y=position + rng.uniform(-0.28, 0.28, len(same)),
            mode="markers",
            marker={
                "size": 5,
                "opacity": 0.6,
                "color": [
                    COLORS["changed"] if passes else COLORS["fail"]
                    for passes in same["passes"]
                ],
            },
            hovertext=[
                f"<b>{label}</b><br>{format_number(value)}"
                f"<br>{'✓ Passes' if passes else '✗ Fails'}"
                for label, value, passes in same.select(
                    "label", "quantile_value", "passes"
                ).rows()
            ],
            hoverinfo="text",
            row=2,
            col=1,
        )


def draw_distribution(
    edges: np.ndarray,
    shares: np.ndarray,
    results: pl.DataFrame,
    x_title: str,
    log_scale: bool = False,
    changed_shares: np.ndarray | None = None,
    changed_results: pl.DataFrame | None = None,
    changed_name: str = "After the change",
    draws: pl.DataFrame | None = None,
    band: tuple[np.ndarray, np.ndarray] | None = None,
    units: str = "weight",
    beyond: tuple[float, float] = (0, 0),
    beyond_before: tuple[float, float] = (0, 0),
    draws_name: str = "",
    is_adjustable: bool = False,
) -> go.Figure:
    """Draw a histogram with the constraints below it.

    Args:
        edges: The edges of the histogram's bins.
        shares: The share of the weight in each bin.
        results: The output of :func:`~pudl.validate.distributions.evaluate_quantile_constraints`.
        x_title: The name of the column, and its unit.
        log_scale: Whether the x-axis has a log scale.
        changed_shares: Another histogram to compare with the first one.
        changed_results: The output of :func:`~pudl.validate.distributions.evaluate_quantile_constraints` for that one.
        changed_name: What to call it.
        draws: Many outputs of :func:`~pudl.validate.distributions.evaluate_quantile_constraints`, with a ``label`` for each
            one, to show as small dots.
        band: The lowest and highest typical share of the weight in each bin.
        units: What the shares are shares of: the weight, or records if there isn't one.
        beyond: The share of the weight that's below and above what the chart shows, after
            the change if there is one.
        beyond_before: The same thing before the change.
        draws_name: What to call the small dots in the legend, if they need a name.
        is_adjustable: Always leave space for the legend and for what's beyond the edges, so
            that the chart doesn't move when someone changes something.
    """
    order = sorted(results.to_dicts(), key=lambda row: row["quantile"])
    low, high = float(edges[0]), float(edges[-1])
    top, bottom = 260, ROW_HEIGHT * len(order) + 14
    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.02,
        row_heights=[top, bottom],
    )
    if log_scale:
        fig.update_xaxes(type="log")
    if band is not None:
        _add_band(fig, edges, band)
    is_comparison = changed_shares is not None
    _add_histogram(
        fig,
        "All of the data",
        edges,
        shares,
        COLORS["data"],
        0.08 if band is not None else 0.3,
        units,
    )
    if changed_shares is not None:
        _add_histogram(
            fig,
            changed_name,
            edges,
            changed_shares,
            COLORS["changed"],
            0.12,
            units,
            width=2,
        )
    changed = []
    if changed_results is not None:
        changed = sorted(changed_results.to_dicts(), key=lambda row: row["quantile"])
    values = [
        [
            other["quantile_value"]
            for other in (row, *changed[position : position + 1])
            if other["quantile_value"] is not None
        ]
        + ([] if draws is None else _get_draws(draws, row)["quantile_value"].to_list())
        for position, row in enumerate(order)
    ]
    _add_limits(fig, order, low, high, values)
    if draws is not None:
        _add_draws(fig, draws, order, low, high)
        if (
            draws_name
        ):  # The dots can have different colors, so the legend needs its own.
            fig.add_scatter(
                name=draws_name,
                x=[None],
                y=[None],
                mode="markers",
                marker={"size": 7, "color": COLORS["changed"]},
                row=1,
                col=1,
            )
    _add_values(
        fig,
        "All of the data",
        order,
        low,
        high,
        is_reference=is_comparison or draws is not None,
    )
    if changed_results is not None:
        _add_values(fig, changed_name, changed, low, high)

    has_legend = is_comparison or band is not None or bool(draws_name)
    has_beyond = max(beyond) >= 0.001 or is_adjustable
    # Make room for the legend, and for saying what's beyond the edges.
    margin = 12 + 26 * has_legend + 26 * has_beyond
    height = top + bottom + 88 + margin
    style(fig, height=height, showlegend=has_legend).update_layout(margin_t=margin)
    if has_beyond:
        fig.update_layout(legend_y=1 + 26 / (top + bottom))
        before = beyond_before if is_comparison else beyond
        _describe_edges(fig, (low, high), beyond, before)
    limits = np.log10([low, high]) if log_scale else np.array([low, high])
    # Plotly hides anything that's outside of the axis, even if it's only by a rounding error.
    limits += np.array([-1e-6, 1e-6]) * (limits[1] - limits[0])
    fig.update_xaxes(range=limits)
    fig.update_xaxes(title_text=x_title, row=2, col=1)
    fig.update_yaxes(
        title_text=f"Share of {units}", ticksuffix="%", rangemode="tozero", row=1, col=1
    )
    fig.update_yaxes(
        tickvals=list(range(len(order))),
        ticktext=[f"{row['quantile']:g}" for row in order],
        range=[len(order) - 0.4, -0.6],
        title_text="Quantile",
        showgrid=False,
        fixedrange=True,
        row=2,
        col=1,
    )
    # Every trace needs a name, but only the histograms belong in the legend.
    fig.for_each_trace(lambda t: t.update(showlegend=False) if not t.name else None)
    return fig


def draw_ridgeline(
    curves: pl.DataFrame,
    quantiles: pl.DataFrame,
    x_title: str,
    log_scale: bool = False,
    labels: dict[str, str] | None = None,
    everything: str | None = None,
    units: str = "weight",
) -> go.Figure:
    """Draw the distribution of each part of the data above the next one.

    Args:
        curves: The output of :func:`~pudl.validate.distribution_summaries.smooth_parts`. The first part is at the top.
        quantiles: The output of :func:`~pudl.validate.distribution_summaries.quantiles_by_part`, to show when the mouse is over a part.
        x_title: The name of the column, and its unit.
        log_scale: Whether the x-axis has a log scale.
        labels: What to call each part, if it isn't its own name.
        everything: Which part is all of the data, to draw it in a different color.
        units: What the shares are shares of: the weight, or records if there isn't one.
    """
    labels = labels or {}
    parts = curves["part"].unique(maintain_order=True).to_list()
    names = [name for name in quantiles.columns if name.startswith("q")]
    rows = {row["part"]: row for row in quantiles.to_dicts()}
    tallest = find_tallest(curves)
    fig = go.Figure()
    for position, part in enumerate(parts):
        curve = curves.filter(pl.col("part").eq_missing(pl.lit(part)))
        baseline = -position
        x = curve["value"].to_numpy()
        height = (curve["share"].to_numpy() / tallest).clip(max=1) * OVERLAP
        is_everything = everything is not None and part == everything
        color = COLORS["data"] if is_everything else COLORS["part"]
        row = rows[part]
        label = labels.get(part, part) or "Unknown"
        hover = "".join(
            f"<br>Quantile {name[1:]}: {format_number(row[name])}" for name in names
        )
        fig.add_scatter(
            x=np.concatenate([x[:1], x, x[-1:]]),
            y=np.concatenate([[baseline], baseline + height, [baseline]]),
            mode="lines",
            line={"color": color, "width": 1.5},
            fill="toself",
            # This has to hide the curves behind it, so it can't be transparent.
            fillcolor=blend(color, 0.28 if is_everything else 0.25),
            hoveron="fills+points",
            text=f"<b>{label}</b><br>{row['records']:,} records"
            f"<br>{format_share(row['share'])} of the {units}{hover}",
            hoverinfo="text",
        )
    style(fig, height=max(26 * len(parts) + 100, 260))
    if log_scale:
        fig.update_xaxes(type="log")
    x = curves["value"].to_numpy()
    limits = [x.min(), x.max()]
    fig.update_xaxes(
        title_text=x_title, range=np.log10(limits) if log_scale else limits
    )
    fig.update_yaxes(
        tickvals=[-position for position in range(len(parts))],
        ticktext=[labels.get(part, part) or "Unknown" for part in parts],
        range=[-len(parts) + 0.6, OVERLAP + 0.1],
        fixedrange=True,
    )
    return fig


def draw_history(
    quantiles: pl.DataFrame, results: pl.DataFrame, y_title: str
) -> go.Figure:
    """Draw each quantile's value in every year, compared to the limits.

    Args:
        quantiles: The output of :func:`~pudl.validate.distribution_summaries.quantiles_by_part`, where the parts are years.
        results: The output of :func:`~pudl.validate.distributions.evaluate_quantile_constraints` for all of the data.
        y_title: The name of the column, and its unit.
    """
    # The highest quantiles are at the top, like the highest values.
    order = sorted(results.to_dicts(), key=lambda row: -row["quantile"])
    height = max(140 * len(order), 220)
    fig = make_subplots(
        rows=len(order),
        cols=1,
        shared_xaxes=True,
        vertical_spacing=34 / height if len(order) > 1 else 0,
        subplot_titles=[f"<b>Quantile {row['quantile']:g}</b>" for row in order],
    )
    fig.update_annotations(
        x=0, xanchor="left", font={"size": 14, "color": COLORS["text"]}
    )
    years = quantiles["part"].cast(pl.Int64, strict=False).to_list()
    for i, row in enumerate(order, start=1):
        name = f"q{row['quantile']:g}"
        values = quantiles[name].to_list()
        known = [
            v for v in (*values, row["min_value"], row["max_value"]) if v is not None
        ]
        margin = 0.12 * (max(known) - min(known)) or 1
        low, high = min(known) - margin, max(known) + margin
        start, end = _get_limits(row, low, high)
        fig.add_hrect(
            y0=start,
            y1=end,
            fillcolor=COLORS["allowed"],
            opacity=0.3,
            line_width=0,
            layer="below",
            row=i,
            col=1,
        )
        fig.add_hline(
            y=row["quantile_value"],
            line={"color": COLORS["data"], "width": 2, "dash": "dash"},
            row=i,
            col=1,
        )
        is_inside = [
            v is not None
            and (row["min_value"] is None or v >= row["min_value"])
            and (row["max_value"] is None or v <= row["max_value"])
            for v in values
        ]
        fig.add_scatter(
            x=years,
            y=values,
            mode="lines+markers",
            line={"color": COLORS["muted"], "width": 1.5},
            marker={
                "size": 9,
                "symbol": ["circle" if inside else "x" for inside in is_inside],
                "color": [COLORS["pass" if inside else "fail"] for inside in is_inside],
                "line": {"color": COLORS["background"], "width": 1},
            },
            hovertext=[
                f"<b>{year}, quantile {row['quantile']:g}</b><br>{format_number(value)}, "
                f"{'inside' if inside else 'outside'} the allowed range"
                f"<br>{records:,} records"
                for year, value, records, inside in zip(
                    years, values, quantiles["records"], is_inside, strict=True
                )
            ],
            hoverinfo="text",
            row=i,
            col=1,
        )
        fig.update_yaxes(
            range=[low, high],
            nticks=5,
            row=i,
            col=1,
        )
    style(fig, height=height + 90, hovermode="x", hoversubplots="axis")
    fig.update_layout(margin_t=30)
    fig.update_xaxes(title_text=f"Year (values are {y_title})", row=len(order), col=1)
    return fig


def _spread_out(
    heights: list[float], gap: float, low: float, high: float
) -> list[float]:
    """Move labels apart, so that they're at least ``gap`` away from each other.

    Args:
        heights: Where the labels should be, from the highest to the lowest.
        gap: The least space between the middles of two labels.
        low: The lowest place that a label can be.
        high: The highest place that a label can be.
    """
    groups = []  # Labels that touch each other, as the top of the group and its heights
    for height in heights:
        group = [height]
        while True:
            size = gap * (len(group) - 1)
            # Center the group on where its labels should be.
            top = min(max(sum(group) / len(group) + size / 2, low + size), high)
            if not groups or groups[-1][0] - gap * len(groups[-1][1]) >= top - 1e-9:
                break
            group = groups.pop()[1] + group
        groups.append((top, group))
    return [top - gap * i for top, group in groups for i in range(len(group))]


def _find_bands(passing: pl.DataFrame) -> list[pl.DataFrame]:
    """Find the areas where all of the limits pass.

    Args:
        passing: The output of :func:`~pudl.validate.quantile_mistakes.find_passing_shares` for one direction.

    Returns:
        One or two dataframes, sorted by ``factor``, with the ``low`` and ``high`` edges of an
        area. Usually there's only one, but a test that fails can pass again if there are even
        more mistakes. If nothing passes, the edges are the same. ``is_drawn`` is whether
        something passes there or right beside it.
    """
    stages = [
        data.sort("factor")
        for _, data in combine_limits(passing)
        .sort("stage_from")
        .group_by("stage_from", maintain_order=True)
    ]
    first, last = stages[0], stages[-1]
    # If something passes on both sides of where the stages meet, it's all one area.
    is_joined = (first["pass_to"] == first["stage_to"]) & (
        last["pass_from"] == last["stage_from"]
    )
    middle = (last["pass_from"] + last["pass_to"]) / 2
    edges = [(first["pass_from"], first["pass_to"])]
    if len(stages) == 2:
        edges = [
            (first["pass_from"], last["pass_to"].zip_with(is_joined, first["pass_to"])),
            (
                middle.zip_with(is_joined, last["pass_from"]),
                middle.zip_with(is_joined, last["pass_to"]),
            ),
        ]
    passes = pl.col("low") < pl.col("high")
    return [
        pl.DataFrame(
            {"factor": first["factor"], "low": low, "high": high}
        ).with_columns(
            is_drawn=passes
            | passes.shift(1, fill_value=False)
            | passes.shift(-1, fill_value=False)
        )
        for low, high in edges
    ]


def _find_runs(flags: list[bool]) -> list[slice]:
    """Find where each group of true values starts and ends."""
    edges = np.flatnonzero(np.diff([0, *map(int, flags), 0]))
    return [slice(*run) for run in edges.reshape(-1, 2).tolist()]


@dataclass(frozen=True)
class _DetectionScale:
    """Where things go in :func:`draw_detection`."""

    lowest_share: float
    """The share at the bottom of the chart. The top is always 100%."""

    @classmethod
    def fit(cls, wrong: float) -> _DetectionScale:
        """Show at least 1% to 100%, but some years have far less than that."""
        lowest = 10.0 ** np.floor(np.log10(min(wrong or 1, 0.01)) + 1e-9)
        return cls(max(lowest, 1e-5))

    @property
    def bottom(self) -> float:
        """The height of the bottom. The axis has a log scale, so the top is at 2."""
        return np.log10(100 * self.lowest_share)

    @property
    def decades(self) -> float:
        """How many powers of 10 there are from the bottom to the top."""
        return 2 - self.bottom

    @property
    def pixel(self) -> float:
        """How tall one pixel is. The chart is about 335 pixels tall."""
        return self.decades / 335

    @staticmethod
    def place(factor):
        """Leave more space for small mistakes, because those are the hard ones to catch."""
        size = np.log10(factor)
        return np.sign(size) * np.sqrt(np.abs(size))

    def percent(self, share):
        """Convert a share to a percentage that's on the chart."""
        return 100 * np.clip(share, self.lowest_share, 1)

    def find_height(self, share: float) -> float:
        """Find the height of a share on the log scale."""
        return np.log10(100 * max(share, self.lowest_share))


# Which side of the chart it's on (-1 or 1), where its factors go, and where it passes
type _Band = tuple[int, np.ndarray, pl.DataFrame]


def _fill_bands(fig: go.Figure, bands: list[_Band], scale: _DetectionScale) -> None:
    """Fill in the areas where the test passes."""
    for _, x, data in bands:
        for part in _find_runs(data["is_drawn"].to_list()):
            low, high = (
                scale.percent(data[name].to_numpy()[part]) for name in ("low", "high")
            )
            fig.add_scatter(
                x=np.concatenate([x[part], x[part][::-1]]),
                y=np.concatenate([high, low[::-1]]),
                mode="lines",
                line={"width": 0},
                fill="toself",
                fillcolor=fade(COLORS["allowed"], 0.45),
                hoverinfo="skip",
            )


def _add_limit_lines(
    fig: go.Figure, passing: pl.DataFrame, scale: _DetectionScale
) -> dict[int, list[tuple[float, str]]]:
    """Draw a thin line where each limit starts to fail.

    Returns:
        The height of each line at the edge of the chart and its label, for each side.
    """
    limits = passing.sort("quantile", "limit", descending=[False, True]).group_by(
        "quantile", "limit", "value", "side", maintain_order=True
    )
    ends = {-1: [], 1: []}
    for (quantile, limit, value, side), data in limits:
        data = data.filter(pl.col("pass_from") < pl.col("pass_to"))
        for column, bound in (("pass_to", "stage_to"), ("pass_from", "stage_from")):
            # There's at most one edge of each kind, in one of the stages.
            line = data.filter(pl.col(column) != pl.col(bound)).sort("factor")
            if line.is_empty():
                continue
            fig.add_scatter(
                x=scale.place(line["factor"].to_numpy()),
                y=scale.percent(line[column].to_numpy()),
                mode="lines",
                line={"color": COLORS["allowed"], "width": 1.5},
                hoverinfo="skip",
            )
            last = line.row(0 if side < 0 else -1, named=True)
            if abs(scale.place(last["factor"])) > 0.99 * scale.place(1000):
                text = describe_limit(quantile, limit, value)
                ends[side].append((scale.find_height(last[column]), text))
    return ends


def _label_limit_lines(
    fig: go.Figure,
    ends: dict[int, list[tuple[float, str]]],
    wrong: float,
    scale: _DetectionScale,
) -> None:
    """Label each of the thin lines at the edge of the chart, if there's space."""
    pixel = scale.pixel
    for side, labels in ends.items():
        lines = [end for end, _ in labels]
        if wrong:
            lines.append(scale.find_height(wrong))
        taken = []

        def is_free(middle, end, lines=lines, taken=taken):
            """Check whether a label would be on the chart, and not on top of anything."""
            return (
                scale.bottom + 8 * pixel < middle < 2 - 6 * pixel
                and all(abs(middle - other) > 15 * pixel for other in taken)
                and all(
                    abs(middle - other) > 8 * pixel for other in lines if other != end
                )
            )

        for end, text in sorted(labels, reverse=True):
            # Put each label above its line, or below it if there's something else there.
            options = [end + offset * pixel for offset in (11, -11)]
            middle = next((option for option in options if is_free(option, end)), None)
            if end <= scale.bottom or middle is None:
                continue
            taken.append(middle)
            fig.add_annotation(
                x=side * scale.place(1000),
                y=middle,
                text=text,
                showarrow=False,
                xanchor="left" if side < 0 else "right",
                xshift=-8 * side,
                font={"size": 14, "color": COLORS["text"]},
            )


def _outline_bands(
    fig: go.Figure, bands: list[_Band], units: str, scale: _DetectionScale
) -> None:
    """Draw a thick line where the whole test starts to fail."""
    for _, x, data in bands:
        low, high = data["low"].to_numpy(), data["high"].to_numpy()
        passes = low < high
        for edges, text, is_edge in (
            (high, "more", passes & (high < 1)),
            (low, "less", passes & (low > 0)),
        ):
            # Draw the parts next to an edge, or between where something passes and nothing
            # does.
            is_drawn = is_edge[1:] | is_edge[:-1] | (passes[1:] != passes[:-1])
            is_shown = np.append(is_drawn, False) | np.append(False, is_drawn)
            fig.add_scatter(
                x=x,
                y=np.where(is_shown, scale.percent(edges), None),
                mode="lines",
                line={"color": COLORS["bright"], "width": 2.5},
                hovertext=[
                    f"<b>{describe_factor(factor)}</b><br>Constraints fail if it's {text} than "
                    f"{format_share(share)} of the {units}"
                    for factor, share in zip(data["factor"], edges, strict=True)
                ],
                hoverinfo="text",
            )


def _add_wrong_share(
    fig: go.Figure, wrong: float, years: dict[str, float], scale: _DetectionScale
) -> None:
    """Draw a line at the share that's wrong, and say which years add up to that."""
    height = scale.find_height(wrong)
    line = {"color": COLORS["part"], "width": 1.5}
    fig.add_hline(y=10**height, line={**line, "dash": "dash"}, opacity=0.8)
    # There can be a lot of years, so spread them out.
    order = sorted(years.items(), key=lambda item: (-item[1], item[0]))
    texts = [f"{year}: {format_share(share)}" for year, share in order]
    if len(order) != 1:
        texts = [f"<b>Total: {format_share(wrong)}</b>", *texts]
    label_heights = _spread_out(
        [height] * len(texts),
        # In powers of 10. There are usually two of them from the bottom to the top.
        gap=min(0.045 * scale.decades, scale.decades / len(texts)),
        low=scale.bottom,
        high=2,
    )
    for text, label_height in zip(texts, label_heights, strict=True):
        fig.add_shape(  # Connect it to its label.
            type="line",
            xref="paper",  # So that it isn't cut off at the edge.
            xsizemode="pixel",
            xanchor=1,
            x0=0,
            x1=16,
            y0=10**height,
            y1=10**label_height,
            line={**line, "width": 1.5 if len(texts) < 6 else 1},
            opacity=0.8,
        )
        fig.add_annotation(
            x=scale.place(1000) * 1.02,
            y=label_height,
            text=text,
            showarrow=False,
            xanchor="left",
            xshift=18,
            font={"size": 10 if len(texts) > 22 else 13, "color": COLORS["part"]},
        )


def _add_mistakes(
    fig: go.Figure,
    sizes: dict[str, float],
    wrong: float,
    label: str,
    fails: bool,
    units: str,
    scale: _DetectionScale,
) -> None:
    """Mark the size of each mistake on the line for the share that's wrong."""
    color = COLORS["fail" if fails else "pass"]
    for name, size in sizes.items():
        # Put the label on the outer side, unless it's too close to the edge.
        is_right = size == 1 or (size > 1) == (0.02 < size < 50)
        fig.add_scatter(
            x=[scale.place(size)],
            y=[10 ** scale.find_height(wrong)],
            mode="markers+text",
            marker={
                "symbol": "x" if fails else "circle",
                "size": 14,
                "color": color,
                "line": {"color": COLORS["background"], "width": 1.5},
            },
            text=f"  {label}  ",
            textposition=f"top {'right' if is_right else 'left'}",
            textfont={"size": 14, "color": color},
            hovertext="<b>"
            + ("The wrong sign" if name == "wrong sign" else describe_factor(size))
            + f"</b><br>{format_share(wrong)} of the {units}",
            hoverinfo="text",
            cliponaxis=False,
        )


def _label_bands(
    fig: go.Figure,
    bands: list[_Band],
    passing: pl.DataFrame,
    wrong: float,
    sizes: dict[str, float],
    scale: _DetectionScale,
) -> None:
    """Say where the test passes and fails, if there's enough space for that."""

    def is_inside(x_place, label_height, should_pass):
        """Check whether a label fits inside of the area that it's about."""
        for corner in (-0.32, 0, 0.32):
            at = x_place + corner
            side = -1 if at < 0 else 1
            here = [data for band_side, _, data in bands if band_side == side]
            factors = here[0]["factor"].to_list()
            column = int(np.abs(scale.place(np.array(factors)) - at).argmin())
            for step in (-0.035, 0.035):
                share = 10 ** (label_height + step * scale.decades - 2)
                passes = any(
                    data["low"][column] <= share <= data["high"][column]
                    for data in here
                )
                if passes != should_pass:
                    return False
            # Don't put it on top of a line either.
            lines = passing.filter(side=side, factor=factors[column])
            edges = [*lines["pass_from"], *lines["pass_to"]]
            if any(
                abs(scale.find_height(edge) - label_height) < 0.045 * scale.decades
                for edge in [*(e for e in edges if e not in (0, 1)), wrong]
                if scale.lowest_share < edge <= 1
            ):
                return False
        return True

    def is_far_from_mistakes(x_place, label_height):
        """Check that a label wouldn't cover any of the mistakes."""
        height = scale.find_height(wrong)
        return all(
            abs(x_place - scale.place(size)) > 0.5
            or abs(label_height - height) > 0.07 * scale.decades
            for size in sizes.values()
        )

    # Use the first of these places where each label fits, or leave it out if there aren't
    # any.
    fail_heights = [np.log10(share) for share in (70, 28, 15, 8, 4, 2)]
    pass_heights = [
        scale.bottom + step * scale.decades for step in (0.065, 0.2, 0.4, 0.6, 0.85)
    ]
    for text, should_pass, columns, heights in (
        ("Constraints Fail", False, (-1, -1.3, -0.7), fail_heights),
        ("Constraints Fail", False, (1, 1.3, 0.7), fail_heights),
        ("Constraints Pass", True, (0, -0.6, 0.6, -1.2, 1.2), pass_heights),
    ):
        free = [
            (column, label_height)
            for column in columns
            for label_height in heights
            if is_inside(column, label_height, should_pass)
            and is_far_from_mistakes(column, label_height)
        ]
        if free:
            fig.add_annotation(
                x=free[0][0],
                y=free[0][1],
                text=f"<b>{text}</b>",
                showarrow=False,
                font={"size": 17, "color": COLORS["bright"]},
            )


def draw_detection(
    passing: pl.DataFrame,
    units: str = "weight",
    years: dict[str, float] | None = None,
    wrong: float = 0,
    sizes: dict[str, float] | None = None,
    fails: bool = False,
) -> go.Figure:
    """Show how big and how common a mistake has to be before the test fails.

    Args:
        passing: The output of
            :func:`~pudl.validate.quantile_mistakes.find_passing_shares` for sizes in both
            directions, with a ``side`` column that's -1 for values that are too small, and
            1 for ones that are too big. Both sides have to include a size of 1, which is in
            the middle.
        units: What the shares are shares of: the weight, or records if there isn't one.
        years: The years that are wrong, and how much of all of the weight is wrong in each.
        wrong: How much of all of the weight is wrong. Your mistakes are on this line.
        sizes: The sizes of your mistakes, from
            :func:`~pudl.validate.quantile_mistakes.summarize_mistakes`.
        fails: Whether the test fails with all of those mistakes.
    """
    years, sizes = years or {}, sizes or {}
    fig = go.Figure()
    scale = _DetectionScale.fit(wrong)
    # The test passes if all of the limits do.
    bands: list[_Band] = [
        (side, scale.place(data["factor"].to_numpy()), data)
        for side in (-1, 1)
        for data in _find_bands(passing.filter(side=side))
    ]
    _fill_bands(fig, bands, scale)
    ends = _add_limit_lines(fig, passing, scale)
    _label_limit_lines(fig, ends, wrong, scale)
    _outline_bands(fig, bands, units, scale)
    if wrong:
        _add_wrong_share(fig, wrong, years, scale)
    label = "Your mistake" if len(years) < 2 else "Your mistakes"
    _add_mistakes(fig, sizes, wrong, label, fails, units, scale)
    _label_bands(fig, bands, passing, wrong, sizes, scale)
    style(fig, height=440, hovermode="closest")
    fig.update_layout(margin={"t": 30, "r": 110})
    ticks = [size**sign for size in (1000, 100, 10, 2, 1.1) for sign in (1, -1)]
    edge = scale.place(1000) * 1.02
    fig.update_xaxes(
        tickvals=[0, *(scale.place(tick) for tick in ticks)],
        ticktext=["×1", *(format_factor(tick) for tick in ticks)],
        range=[-edge, edge],
        title_text="← values are too small   |   values are too big →",
        fixedrange=True,
        tickangle=0,
    )
    fig.update_yaxes(
        type="log",
        tickvals=[
            step * 10.0**power
            for power in range(round(scale.bottom), 3)
            # Leave some out if there are a lot of them.
            for step in ((1, 2, 5) if scale.decades < 3 else (1,))
            if step * 10.0**power <= 100
        ],
        ticksuffix="%",
        range=[scale.bottom, 2],
        title_text=f"How much of the {units} is wrong",
        fixedrange=True,
    )
    return fig


def describe_limit(quantile: float, limit: str, value: float) -> str:
    """Write a limit using the usual notation for a quantile function, like Q(0.05) ≥ 18."""
    sign = "≥" if limit == "min_value" else "≤"
    return f"Q({quantile:g}) {sign} {format_number(value)}"


def format_factor(factor: float) -> str:
    """Write how wrong something is in a few characters, like ×10 or ÷1k."""
    if factor == -1:
        return "×−1"
    size = factor if factor >= 1 else 1 / factor
    size = float(f"{size:.2g}")
    return f"{'×' if factor >= 1 else '÷'}{'1k' if size == 1000 else f'{size:g}'}"


def describe_factor(factor: float) -> str:
    """Describe how wrong something is."""
    if factor == -1:
        return "The wrong sign"
    size = factor if factor >= 1 else 1 / factor
    return f"{float(f'{size:.2g}'):,g} times too {'big' if factor >= 1 else 'small'}"


def draw_yearly_shares(
    years: pl.Series, shares: pl.Series, y_title: str, hover: str
) -> go.Figure:
    """Draw a bar for each year.

    Args:
        years: The names of the years.
        shares: How tall to make each bar, as a fraction from 0 to 1.
        y_title: What the shares are.
        hover: What to say about each bar after its share.
    """
    fig = go.Figure(
        go.Bar(
            x=years.cast(pl.Int64, strict=False),
            y=100 * shares,
            marker={"color": COLORS["part"], "line": {"width": 0}},
            hovertext=[
                f"<b>{year}</b><br>{format_share(share)} {hover}"
                for year, share in zip(years, shares, strict=True)
            ],
            hoverinfo="text",
        )
    )
    style(fig, height=260, bargap=0.25)
    fig.update_yaxes(title_text=y_title, ticksuffix="%", rangemode="tozero")
    fig.update_xaxes(showgrid=False)
    return fig
