"""Run every cell of the notebook for editing tests, without a browser.

This also tests the functions that agents call to propose constraints.
"""

import json
from uuid import UUID

import pytest
from conftest import COLUMN, EDITOR, TABLE, run_notebook

PROPOSAL = """
request_id: {request_id}
model: {model}
description: Heat content depends on the fuel.
notes: There are only 12 plants.
constraints:
  WC:
    description: Waste coal varies a lot.
    quantiles:
      - {{quantile: 0.05, min_value: {low}}}
      - {{quantile: 0.95, max_value: 20}}
"""


@pytest.fixture
def notebook(project) -> dict:
    """Everything that the notebook defines."""
    return run_notebook(
        project.notebooks / EDITOR,
        # The real one starts the other notebook.
        get_explorer_link=lambda *location, mode: f"http://explorer/{location[-1]}",
    )


def ask_agent(notebook: dict) -> str:
    """Ask an agent to replace the constraints in every chart, and get the request's ID."""
    notebook["remember_request"]("An agent")
    ((request_id, sent),) = notebook["requests"].items()
    everything = {"replace": True, "categories": ["BIT", "NG", "WC"]}
    sent["request"] = sent["request"].model_copy(update=everything)
    return request_id


def answer(notebook, request_id, low=5, model="a-model", **options) -> str:
    """Propose constraints like an agent would."""
    contents = PROPOSAL.format(request_id=request_id, low=low, model=model)
    return notebook["submit_proposal"](contents, **options)


def get_limits(notebook: dict, category: str) -> list[tuple]:
    """Get the constraints on one category."""
    names = ("quantile", "min_value", "max_value")
    return [
        tuple(row[name] for name in names)
        for row in notebook["get_rows"]()
        if row["category"] == category
    ]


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


def test_requests_describe_what_to_do(notebook, project):
    """Agents get everything that they need to know."""
    request = notebook["request"]
    assert (request.table, request.column) == (TABLE, COLUMN)
    assert request.checkout == str(project.root)
    assert request.parquet_path == str(project.output / "parquet")
    assert request.request_id in request.to_prompt()


def test_request_id_is_never_a_number(mocker, request):
    """Agents copy the ID into YAML, where one with only digits would be a number."""
    mocker.patch("uuid.uuid4", return_value=UUID(int=int("86157356" * 4, 16)))
    notebook = request.getfixturevalue("notebook")
    reply = answer(notebook, ask_agent(notebook))
    assert reply.startswith("The user can see this now.")


def test_unknown_request(notebook):
    """Agents can't change anything unless someone asked for it."""
    with pytest.raises(ValueError, match="There's no request"):
        notebook["submit_proposal"](PROPOSAL.format(request_id="x", low=5, model="m"))


def test_proposal(notebook):
    """The user can see what an agent proposed, where it came from, and undo it."""
    before = notebook["get_rows"]()
    request_id = ask_agent(notebook)
    notebook["start_request"](request_id)
    assert notebook["requests"][request_id]["status"] == "working"
    reply = answer(notebook, request_id)
    assert reply.startswith("The user can see this now.")
    assert notebook["requests"][request_id]["status"] == "done"

    assert get_limits(notebook, "WC") == [(0.05, 5, None), (0.95, None, 20)]
    metadata = notebook["get_category_metadata"]()["WC"]
    assert metadata.description == "Waste coal varies a lot."
    assert (metadata.provenance.source, metadata.provenance.model) == ("llm", "a-model")

    notebook["undo_last"]()
    assert notebook["get_rows"]() == before
    assert "WC" not in notebook["get_category_metadata"]()


def test_proposal_that_fails(notebook):
    """Agents have to fix limits that the data is already outside of."""
    request_id = ask_agent(notebook)
    with pytest.raises(ValueError, match="already fails"):
        answer(notebook, request_id, low=12)
    assert get_limits(notebook, "WC") == [(0.5, 14, None)]


def test_proposal_without_a_model(notebook):
    """We want to know which model wrote each constraint."""
    with pytest.raises(ValueError, match="model"):
        answer(notebook, ask_agent(notebook), model="unknown")


def test_proposal_after_other_edits(notebook):
    """Agents can't replace what the user changed in the meantime, unless they ask."""
    request_id = ask_agent(notebook)
    rows = [row for row in notebook["get_rows"]() if row["category"] != "WC"]
    notebook["set_rows"](rows)
    with pytest.raises(ValueError, match="The user changed the constraints on WC"):
        answer(notebook, request_id)
    answer(notebook, request_id, overwrite=True)
    assert len(get_limits(notebook, "WC")) == 2


def test_cancelled_request(notebook):
    """Agents find out that they should stop."""
    request_id = ask_agent(notebook)
    notebook["update_request"](request_id, status="cancelled")
    with pytest.raises(ValueError, match="cancelled"):
        answer(notebook, request_id)
