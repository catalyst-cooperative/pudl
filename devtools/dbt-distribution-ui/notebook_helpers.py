"""What the notebooks in this directory have in common.

What doesn't depend on marimo is in :mod:`pudl.viz` and :mod:`pudl.validate` instead.
"""

import html
import re
from pathlib import Path

import marimo as mo
import yaml
from docutils.core import publish_parts

from pudl import PUDL_DBT_PATH
from pudl.metadata.classes import find_resource
from pudl.metadata.fields import FIELD_METADATA, FIELD_METADATA_BY_RESOURCE
from pudl.validate import quantile_tests as qt


def hide_widgets(*widgets, stylesheet):
    """Put widgets that can't be seen on the page, with the styles that only it needs.

    Args:
        widgets: What to add to the page without taking up any space.
        stylesheet: The name of a file in this directory. Marimo only uses one stylesheet for
            its own controls, which is ``notebook.css`` in :mod:`pudl.viz`.
    """
    css = (Path(__file__).parent / stylesheet).read_text()
    contents = "".join(f"{widget}" for widget in widgets)  # str() doesn't make HTML.
    return mo.Html(
        f"<div class='invisible-widgets'><style>{css}</style>{contents}</div>"
    )


def step_heading(number, text):
    """Make a heading for one step of the work. See ``notebook.css`` for its style."""
    return mo.md(f'<h2 class="step"><span>{number}</span> {text}</h2>')


def _to_html(text):
    """Convert the reStructuredText in our metadata, whose links only work in our docs."""
    text = re.sub(r":\w+:`([^`<]+?)\s*(<[^`>]*>)?`", r"``\1``", text)
    settings = {
        "doctitle_xform": False,
        "file_insertion_enabled": False,
        "raw_enabled": False,
        "report_level": 5,
    }
    parts = publish_parts(text, writer_name="html5", settings_overrides=settings)
    return mo.Html(f"<div class='data-description'>{parts['body']}</div>")


def describe_table(table):
    try:
        text = find_resource(table).description
    except KeyError, ValueError:  # This is a dbt model, not one of our tables.
        schema = yaml.safe_load(qt.read_human_schema(table, PUDL_DBT_PATH)[1])
        models = {model["name"]: model for model in schema.get("models") or []}
        text = models.get(table, {}).get("description")
    return _to_html(text or "This table has no description.")


def describe_column(table, column):
    try:
        fields = {f.name: f for f in find_resource(table).schema.fields}
        text, unit = fields[column].description, fields[column].unit
    except KeyError, ValueError:
        field = FIELD_METADATA.get(column, {})
        text, unit = field.get("description"), field.get("unit")
    text = text or "This column has no description."
    return _to_html(f"{text}\n\nUnit: {unit}" if unit else text)


def show_descriptions(table, column, group_by=None, weight_column=None):
    """Show what our metadata says about a table and the columns that a test uses."""
    items = {f"Table: `{table}`": describe_table(table)}
    for label, name in {
        "Column": column,
        "Group by": group_by,
        "Weight by": weight_column,
    }.items():
        if name:
            items[f"{label}: `{name}`"] = describe_column(table, name)
    # Each one has its own accordion, so that they can be beside each other.
    sections = "".join(f"<div>{mo.accordion({k: v})}</div>" for k, v in items.items())
    return mo.Html(f"<div class='data-descriptions'>{sections}</div>")


def show_breadcrumbs(pickers):
    """Show some dropdowns in a row, as the title of the page.

    Args:
        pickers: What to say when the mouse is over each dropdown, and the dropdown.
    """
    separator = "<span class='separator' aria-hidden='true'>›</span>"
    crumbs = separator.join(
        f"<span data-tooltip='{html.escape(tooltip, quote=True)}'>{picker}</span>"
        for tooltip, picker in pickers
    )
    return mo.Html(f"<div class='breadcrumbs'>{crumbs}</div>")


def shorten_test_name(name, table, column, group_by=None):
    """Leave out the parts of a test's name that say where it is."""
    for part in (table, column, group_by):
        name = name.removeprefix(f"{part}__")
    return name.removesuffix("__quantiles")


def describe_results(results):
    """Say whether all of a test's constraints pass, and how many don't.

    Args:
        results: The output of :func:`pudl.validate.distributions.evaluate_quantile_constraints`.
    """
    n_failures = int((~results["passes"]).sum())
    if n_failures:
        verb = "fails" if n_failures == 1 else "fail"
        return False, f"{n_failures} of {len(results)} constraints {verb}"
    if results.is_empty():
        return True, "There are no constraints yet"
    if len(results) == 1:
        return True, "The constraint passes"
    return True, f"All {len(results)} constraints pass"


def get_axis_title(table, column):
    """Get the name of a column, and its unit if we know that."""
    field = FIELD_METADATA.get(column, {}) | FIELD_METADATA_BY_RESOURCE.get(
        table, {}
    ).get(column, {})
    unit = field.get("unit")
    return f"{column} ({unit})" if unit else column
