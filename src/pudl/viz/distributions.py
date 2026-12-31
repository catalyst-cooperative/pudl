"""Interactive charts of one distribution and its limits, made with Plotly.

Distributions are on top, and below them is one row for each constraint, whose bar is the
range that it allows. The statistics all come from other modules in
:mod:`pudl.validate`. This only draws them.
"""

import numpy as np
import plotly.graph_objects as go
import polars as pl
from plotly.subplots import make_subplots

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


def describe_limit(quantile: float, limit: str, value: float) -> str:
    """Write a limit using the usual notation for a quantile function, like Q(0.05) ≥ 18."""
    sign = "≥" if limit == "min_value" else "≤"
    return f"Q({quantile:g}) {sign} {format_number(value)}"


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
