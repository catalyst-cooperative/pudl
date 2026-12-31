"""Run every cell of the notebook for exploring tests, without a browser."""

import numpy as np
import pytest
from conftest import (
    COLUMN,
    EXPLORER,
    TABLE,
    TABLE_WITHOUT_YEARS,
    UNGROUPED_TEST,
    run_notebook,
)


def explore(directory, log=False, **location):
    """Run the notebook as if the user had chosen something."""

    def ignore(*args):
        """Do nothing when the notebook wants to change what's shown."""

    # These have to be all of the names that the ui_memory cell defines.
    return run_notebook(
        directory / EXPLORER,
        choices={"log": log},
        get_location=lambda: location,
        get_order=lambda: ("share", True),
        get_presets=lambda: 0,
        get_seed=lambda: 0,
        get_version=lambda: 0,
        go_to=ignore,
        open_link=ignore,
        remember=lambda name: ignore,
        set_location=ignore,
        set_order=ignore,
        set_presets=ignore,
        set_seed=ignore,
        set_version=ignore,
    )


def check_range_slider(found):
    """Check that the slider matches the histogram above it, which has an even scale.

    The slider puts its steps at equal distances, no matter how far apart their values are.
    """
    places = [found["axis"].place(step) for step in found["range_slider"].steps]
    assert places == pytest.approx(np.linspace(0, 100, 101), abs=0.01)


@pytest.mark.parametrize("log", [False, True])
@pytest.mark.parametrize(
    "location,passes",
    [
        ({"table": TABLE, "column": COLUMN, "category": "BIT"}, [True] * 3),
        ({"table": TABLE, "column": COLUMN, "category": "WC"}, [False]),
        ({"table": TABLE, "column": "sulfur_content_pct"}, [True] * 2),
        ({"table": TABLE_WITHOUT_YEARS, "column": "latitude"}, [True]),
    ],
    ids=["grouped", "failing", "ungrouped", "no-years"],
)
def test_all_cells_run(project, location, passes, log):
    """Every kind of test can be shown."""
    found = explore(project.notebooks, log, **location)
    assert {name: found[name] for name in location} == location
    assert found["results"]["passes"].to_list() == passes
    assert len(found["years"]) == (0 if location["column"] == "latitude" else 10)
    check_range_slider(found)


def test_fallback_location(project):
    """If a link is out of date, show something that exists."""
    found = explore(project.notebooks, table=TABLE, column="gone", category="gone")
    assert (found["table"], found["column"]) == (TABLE, COLUMN)
    assert found["category"] == "BIT"


def test_row_condition(project):
    """Rows that the test leaves out aren't in the distribution."""
    found = explore(project.notebooks, table=TABLE, column="sulfur_content_pct")
    assert found["test_name"] == UNGROUPED_TEST
    assert found["by_year"]["value"].min() > 0
