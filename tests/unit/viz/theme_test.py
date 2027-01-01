"""Tests of our colors, and of how we write numbers."""

import re
from pathlib import Path
from typing import Any

import plotly.graph_objects as go
import pytest

import pudl.viz
from pudl.viz.theme import COLORS, blend, fade, format_number, format_share, style

STYLESHEET = Path(pudl.viz.__file__).parent / "notebook.css"


def test_stylesheet_has_the_same_colors():
    """Charts and notebooks match, and all of the stylesheet's colors can be changed."""
    css = STYLESHEET.read_text()
    variables = dict(re.findall(r"--viz-([\w-]+): (#\w+);", css))
    assert variables == COLORS
    # A light theme only has to replace the first group of rules.
    _, palette, *others = re.split(r"/\* -+ \w[\w ]* -+ \*/", css)
    assert "--viz-data" in palette
    assert not re.search(r"#[0-9a-f]{3,8}\b", "".join(others))
    used = re.findall(r"var\(--viz-([\w-]+)", css)
    assert set(used) <= set(COLORS)


def test_fade():
    """Plotly and SVG both understand this."""
    assert fade("#4fa6ed", 0.5) == "rgba(79,166,237,0.5)"


def test_blend():
    """Mix a color with the background."""
    assert blend("#4fa6ed", 1) == "#4fa6ed"
    assert blend("#4fa6ed", 0) == COLORS["background"]
    assert blend("#0e10ff", 0.5) == "#0e1089"


def test_style():
    """Settings for one chart are more important than the ones for all of them."""
    layout: Any = style(go.Figure(), 200, dragmode=False).layout
    assert layout.height == 200
    assert layout.paper_bgcolor == COLORS["background"]
    assert layout.dragmode is False


@pytest.mark.parametrize(
    "value,text",
    [
        (None, "–"),
        (0, "0"),
        (28.05, "28.05"),
        (22_931.6, "22,932"),
        (100, "100"),
        (0.0123456, "0.01235"),
        (-1.5, "-1.5"),
        (0.00001, "1e-05"),
        (123_456_789, "1.23e+08"),
    ],
)
def test_format_number(value, text):
    """Numbers have 4 digits, without any zeros that don't mean anything."""
    assert format_number(value) == text


@pytest.mark.parametrize(
    "share,text",
    [
        (None, "–"),
        (0, "0%"),
        (0.0004, "<0.1%"),
        (0.0123, "1.2%"),
        (0.5, "50%"),
        (1, "100%"),
    ],
)
def test_format_share(share, text):
    """Small shares don't look like zero."""
    assert format_share(share) == text
