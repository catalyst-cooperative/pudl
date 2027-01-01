"""Run every cell of the notebook for editing tests, without a browser."""

import json

import pytest
from conftest import COLUMN, EDITOR, TABLE, run_notebook


@pytest.fixture
def notebook(project) -> dict:
    """Everything that the notebook defines."""
    return run_notebook(
        project.notebooks / EDITOR,
        # The real one starts the other notebook.
        get_explorer_link=lambda *location, mode: f"http://explorer/{location[-1]}",
    )


def test_all_cells_run(notebook):
    """It starts with a test that has a chart for each category."""
    assert (notebook["table"], notebook["column"]) == (TABLE, COLUMN)
    charts = notebook["chart_widget"].widget.chart_data["charts"]
    assert {chart["title"]: chart["explore_url"] for chart in charts} == {
        name: f"http://explorer/{name}" for name in ("BIT", "NG", "WC")
    }
    json.dumps(charts, allow_nan=False)  # JavaScript can't read NaN.
    assert len(notebook["failures"]) == 1
    assert not notebook["has_edits"]
    assert notebook["save_problems"] == []
