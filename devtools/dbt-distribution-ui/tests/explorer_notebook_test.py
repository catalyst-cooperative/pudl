"""Run every cell of the notebook for exploring tests, without a browser."""

import numpy as np
import pytest
from conftest import (
    COLUMN,
    EXPLORER,
    GROUPED_TEST,
    TABLE,
    TABLE_WITHOUT_YEARS,
    UNGROUPED_TEST,
    run_notebook,
)

from pudl.validate import quantile_tests as qt
from pudl.validate import quantile_drafts as qd


def explore(directory, log=False, choices=None, **location):
    """Run the notebook as if the user had chosen something."""

    def ignore(*args):
        """Do nothing when the notebook wants to change what's shown."""

    # These have to be all of the names that the ui_memory cell defines.
    return run_notebook(
        directory / EXPLORER,
        choices={"log": log} | (choices or {}),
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


@pytest.mark.parametrize("n_listed", [5, 10, 30])
def test_split_by_plant(project, n_listed):
    """Plants that aren't listed are changed together, even if they get listed later."""
    split = "plant_id_eia"
    test_key = (TABLE, COLUMN, "energy_source_code", GROUPED_TEST)
    found = explore(
        project.notebooks,
        choices={
            ("split", TABLE): split,
            "n largest": n_listed,
            ("times", test_key, "BIT", split): {"1 (Plant 1)": 3, "Everything else": 0},
        },
        table=TABLE,
        column=COLUMN,
        category="BIT",
    )
    names = found["parts"]["part"].to_list()
    assert found["n_parts"] == 12
    assert len(names) == min(n_listed + 1, 12)
    assert (names[-1] == "Everything else") == (n_listed < 12)
    assert found["parts"]["share"].sum() == pytest.approx(1)
    assert found["listed_data"]["weight"].sum() == pytest.approx(
        found["by_year"]["weight"].sum()
    )
    times = dict(zip(names, found["times_inputs"].value, strict=True))
    assert times.pop("1 (Plant 1)", 3) == 3
    assert set(times.values()) == {0}


def test_split_by_year(project):
    """All of the years are listed in order, no matter how the other tables are sorted."""
    found = explore(project.notebooks, choices={"n largest": 5}, table=TABLE)
    assert found["parts"]["part"].to_list() == [str(y) for y in range(2016, 2026)]


def test_split_without_years(project):
    """If there aren't any years, split the data by something else."""
    found = explore(project.notebooks, table=TABLE_WITHOUT_YEARS)
    assert found["split_picker"].value == "plant_id_eia"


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


def test_unsaved_edits(project):
    """Edits that haven't been saved in the other notebook are shown too."""
    key = (TABLE, COLUMN, "energy_source_code", GROUPED_TEST)
    test = qt.QuantileTest(
        table=TABLE,
        column=COLUMN,
        name=GROUPED_TEST,
        group_by="energy_source_code",
        constraints={"NG": [qt.QuantileConstraint(quantile=0.5, min_value=7)]},
    )
    qd.store_draft(
        project.drafts, key, qd.QuantileTestDraft.from_notebook(key, {}, test)
    )
    found = explore(project.notebooks, table=TABLE, column=COLUMN)
    assert found["unsaved"] == {key}
    assert found["category"] == "NG"
    assert found["results"]["passes"].to_list() == [False]
