"""The colors and fonts that our charts and notebooks share, and how we write numbers.

The colors are the darkest version of `One Dark <https://github.com/navarasu/onedark.nvim>`__,
with lighter text. Notebooks get the same ones from ``notebook.css``, where they're called
``--viz-data``, ``--viz-pass`` and so on. A unit test checks that they match.
"""

import numpy as np
import plotly.graph_objects as go

COLORS = {
    "background": "#0e1013",
    "panel": "#181b20",
    "grid": "#23272e",
    "text": "#c5cbd6",
    "muted": "#8b929f",
    "bright": "#eceff4",
    "data": "#4fa6ed",
    "part": "#bf68d9",
    "changed": "#efbd5d",
    "allowed": "#6f7888",
    "pass": "#8ebd6b",
    "warning": "#e8762c",
    "fail": "#e55561",
}
"""What each color is for.

* ``background``, ``panel`` and ``grid`` are behind everything else.
* ``text`` is for most text, ``muted`` for what's less important, and ``bright`` for what's
  more important.
* ``data`` is all of the data, ``part`` is one part of it, like a year, and ``changed`` is
  what it would be like after a change.
* ``allowed`` is the range that a limit allows, and ``pass``, ``warning`` and ``fail`` say
  whether something is inside of it. Always use a symbol or some text with these three,
  because not everyone can tell them apart.
"""

FONT = "PT Sans, sans-serif"


def fade(color: str, opacity: float) -> str:
    """Make a color like #4fa6ed partly transparent."""
    red, green, blue = _get_channels(color)
    return f"rgba({red},{green},{blue},{opacity})"


def blend(color: str, opacity: float) -> str:
    """Get what :func:`fade` looks like on our background, but without any transparency."""
    channels = [
        round(opacity * front + (1 - opacity) * back)
        for front, back in zip(
            _get_channels(color), _get_channels(COLORS["background"]), strict=True
        )
    ]
    return f"#{bytes(channels).hex()}"


def _get_channels(color: str) -> tuple[int, int, int]:
    """Split a color like #4fa6ed into red, green and blue, from 0 to 255."""
    red, green, blue = bytes.fromhex(color.removeprefix("#"))
    return red, green, blue


def format_number(value: float | None) -> str:
    """Write a number with 4 digits, and without an exponent unless it needs one."""
    if value is None:
        return "–"
    if value != 0 and not 1e-4 <= abs(value) < 1e7:
        return f"{value:.3g}"
    digits = 3 - int(np.floor(np.log10(abs(value)))) if value else 0
    text = f"{value:,.{max(digits, 0)}f}"
    return text.rstrip("0").rstrip(".") if "." in text else text


def format_share(share: float | None) -> str:
    """Write a share as a percentage, without rounding small ones to 0."""
    if share is None:
        return "–"
    percent = 100 * share
    if percent == 0 or percent >= 10:
        return f"{percent:.0f}%"
    return f"{percent:.1f}%" if percent >= 0.1 else "<0.1%"


def style(fig: go.Figure, height: float, **layout) -> go.Figure:
    """Make a Plotly figure match ``notebook.css``.

    Args:
        fig: The figure to change.
        height: How tall to make it, in pixels.
        layout: Anything else to change in its layout.
    """
    fig.update_layout(
        height=height,
        paper_bgcolor=COLORS["background"],
        plot_bgcolor=COLORS["background"],
        font={"family": FONT, "size": 15, "color": COLORS["text"]},
        margin={"l": 76, "r": 24, "t": 12, "b": 48},
        showlegend=False,
        hoverlabel={
            "bgcolor": COLORS["panel"],
            "bordercolor": COLORS["allowed"],
            "font": {"family": FONT, "size": 14, "color": COLORS["bright"]},
            "align": "left",
        },
        legend={
            "orientation": "h",
            "x": 0,
            "y": 1,
            "yanchor": "bottom",
            "font": {"size": 15},
        },
        dragmode="zoom",
    )
    fig.update_xaxes(
        gridcolor=COLORS["grid"],
        zeroline=False,
        title_font={"size": 14, "color": COLORS["muted"]},
    )
    fig.update_yaxes(
        gridcolor=COLORS["grid"],
        zeroline=False,
        ticklabelstandoff=8,
        title_font={"size": 14, "color": COLORS["muted"]},
    )
    return fig.update_layout(**layout)
