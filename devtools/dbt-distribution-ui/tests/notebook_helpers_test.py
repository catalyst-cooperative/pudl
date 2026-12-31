"""Tests of what the notebooks have in common."""

import notebook_helpers as nh
import polars as pl
import pytest
from conftest import COLUMN, TABLE


def test_descriptions():
    """Our metadata is converted from reStructuredText to HTML."""
    assert "<p>Heat content" in nh.describe_column(TABLE, COLUMN).text
    assert "<p>" in nh.describe_table(TABLE).text
    assert "no description" in nh.describe_column(TABLE, "not_a_column").text


def test_links_to_our_docs():
    """Roles that only Sphinx knows about turn into plain text."""
    result = nh._to_html(
        "See :ref:`the docs <some-label>` and :mod:`pudl.helpers`."
    ).text
    assert "the docs" in result and "pudl.helpers" in result
    assert "some-label" not in result and "problematic" not in result


def test_get_axis_title():
    """Include the unit."""
    title = nh.get_axis_title(TABLE, "fuel_cost_per_mmbtu")
    assert title == "fuel_cost_per_mmbtu (USD / MMBtu)"
    assert nh.get_axis_title(TABLE, "not_a_column") == "not_a_column"


def test_show_breadcrumbs():
    """Names of columns can't change the HTML."""
    result = nh.show_breadcrumbs([("A 'table'", "<b>1</b>"), ("Column", "2")]).text
    assert result.count("data-tooltip=") == 2
    assert result.count("class='separator'") == 1
    assert "A &#x27;table&#x27;" in result and "<b>1</b>" in result


@pytest.mark.parametrize(
    "name,short",
    [
        ("a__b__c__quantiles", "c"),
        ("a__b__weight__quantiles", "weight"),
        ("a__b__quantiles", "quantiles"),
        ("New test", "New test"),
    ],
)
def test_shorten_test_name(name, short):
    """Leave out where the test is, but always leave something."""
    assert nh.shorten_test_name(name, "a", "b") == short


@pytest.mark.parametrize(
    "passes,text",
    [
        ([], "There are no constraints yet"),
        ([True], "The constraint passes"),
        ([True, True], "All 2 constraints pass"),
        ([True, False], "1 of 2 constraints fails"),
        ([False, False], "2 of 2 constraints fail"),
    ],
)
def test_describe_results(passes, text):
    """Count the constraints that fail."""
    results = pl.DataFrame({"passes": passes}, schema={"passes": pl.Boolean})
    assert nh.describe_results(results) == (all(passes), text)
