"""Use the editable charts with a mouse and keyboard, in a page that only has the widget.

There's no notebook here, so these are fast. JavaScript normally talks to Python through a model
with two traits. Here, that's a plain object whose edits we can read.
"""

import json
import time

import pytest
from conftest import NOTEBOOKS

from pudl.viz.theme import COLORS

MOUNT = """
async (source, css, data) => {
  const file = new Blob([source], { type: "text/javascript" });
  const { default: widget } = await import(URL.createObjectURL(file));
  const traits = { chart_data: data, edits: [], _css: css };
  const listeners = {};
  window.model = {
    get: (name) => traits[name],
    set: (name, value) => {
      traits[name] = structuredClone(value);
      listeners[`change:${name}`]?.();
    },
    save_changes: () => {},
    on: (event, listener) => (listeners[event] = listener),
  };
  // marimo puts it in a shadow root too.
  document.body.innerHTML = "<div id='widget' style='width: 700px'></div>";
  const el = document.createElement("div");
  document.querySelector("#widget").attachShadow({ mode: "open" }).append(el);
  widget.render({ model, el });
}
"""


def make_data(**changes) -> dict:
    """Make a chart where the value of every quantile q is 100q."""
    chart = {
        "key": "a",
        "category": "A",
        "title": "A",
        "label": "apples",
        "records": 1234,
        "off_chart": 0,
        "low": 0,
        "high": 100,
        "is_zoomed": False,
        "x": list(range(0, 101, 5)),
        "y": [0.05] * 20,
        "quantile_values": [i / 10 for i in range(1, 1000)],
        "rows": [
            {"id": 0, "quantile": 0.05, "value": 5, "min": 2, "max": None},
            {"id": 1, "quantile": 0.5, "value": 50, "min": 30, "max": 70},
        ],
        "missing": [{"quantile": 0.95, "value": 95, "min": None, "max": 98}],
        "can_explain": True,
        "explanation": None,
        "provenance": "Written by hand",
        "explore_url": None,
        "can_undo": False,
    }
    settings = {
        "applied": 0,
        "version": 0,
        "view": "Histogram",
        "log": False,
        "charts_per_row": 1,
        "x_title": "weight (kg)",
        "colors": COLORS,
    }
    return settings | {"charts": [chart | changes]}


class Charts:
    """The widget, and what it has told Python."""

    def __init__(self, page):
        """Show the widget."""
        self.page = page
        page.send("Page.navigate", url="about:blank")
        page.wait("!!window.find")
        self.show(make_data())

    def show(self, data: dict) -> None:
        """Start over with other data."""
        script, css = (
            (NOTEBOOKS / f"quantile-charts.{kind}").read_text()
            for kind in ("js", "css")
        )
        arguments = ", ".join(json.dumps(value) for value in (script, css, data))
        self.page.js(f"({MOUNT})({arguments})")
        self.page.wait("!!find('.chart svg path')")

    def send(self, data: dict) -> None:
        """Send new data, like Python does after an edit."""
        self.page.js(f"model.set('chart_data', {json.dumps(data)})")

    @property
    def edits(self) -> list[dict]:
        """The edits that Python hasn't applied, without what's the same in all of them."""
        edits = self.page.js("model.get('edits')")
        assert [edit.pop("n") for edit in edits] == list(range(1, len(edits) + 1))
        assert all(edit.pop("category") == "A" for edit in edits)
        return edits

    def find(self, key: str) -> str:
        """Find part of a constraint. See getPartKey in quantile-charts.js."""
        return f"find('[data-key=\"{key}\"]')"

    def locate(self, key: str) -> tuple[float, float]:
        """Find where to grab part of a constraint, which can be bigger than that."""
        handles = {"value": [".actual"]}.get(key.split("-")[-1], [".grip", ".arrow"])
        selector = ", ".join(f'[data-key="{key}"] {handle}' for handle in handles)
        return self.page.locate(f"find({json.dumps(selector)})")

    def drag(self, key: str, dx: float) -> None:
        """Drag part of a constraint to one side."""
        x, y = self.locate(key)
        self.page.drag((x, y), (x + dx, y))

    def text(self, selector: str) -> str:
        """Read what an element says."""
        return self.page.js(f"find({json.dumps(selector)}).textContent")


@pytest.fixture
def charts(page) -> Charts:
    """One chart of made-up data."""
    return Charts(page)


def test_header(charts):
    """Say how much data there is, and whether the constraints pass."""
    assert charts.text(".title") == "A(apples)2 of 2 pass"
    assert charts.text(".note") == "1,234 records"
    assert charts.text(".source") == "Written by hand"
    failing = make_data()
    failing["charts"][0]["rows"][1]["max"] = 40
    charts.send(failing)
    assert charts.text(".status") == "1 of 2 fails"


def test_drag_limit(charts):
    """Drag one end of a bar to change that limit."""
    charts.drag("0.5-1-max", 50)
    (edit,) = charts.edits
    assert (edit["action"], edit["row"], edit["quantile"]) == ("change", 1, 0.5)
    ((name, value),) = edit["changes"].items()
    assert name == "max_value"
    # The x-axis is 554 pixels wide.
    assert value == pytest.approx(70 + 50 / 5.54, abs=1)
    assert value == round(value, 1)  # It snaps to round numbers.


def test_drag_limit_off_the_chart(charts):
    """Drag a limit past the edge to remove it, unless it's the only one."""
    charts.drag("0.5-1-max", 400)
    charts.drag("0.05-1-min", -200)
    first, *others = charts.edits
    assert first["changes"] == {"max_value": None}
    assert all(edit["changes"].get("min_value", 0) is not None for edit in others)


def test_drag_arrow(charts):
    """Drag the arrow of an open range to add a limit."""
    charts.drag("0.05-1-max", -100)
    (edit,) = charts.edits
    assert 70 < edit["changes"]["max_value"] < 95


def test_drag_value(charts):
    """Drag the actual value of a quantile to choose another quantile."""
    charts.drag("0.5-1-value", 5.54 * 25)
    (edit,) = charts.edits
    assert edit["changes"] == {"quantile": 0.75}


def test_escape_cancels_dragging(charts):
    """Nothing changes if you press Escape before letting go."""
    x, y = charts.locate("0.5-1-max")
    charts.page.mouse("Moved", x, y)
    charts.page.is_pressed = 1
    charts.page.mouse("Pressed", x, y)
    charts.page.mouse("Moved", x - 60, y)
    assert charts.text('[data-key="0.5-1-max_text"]') != "70"
    charts.page.press("Escape", 27)
    charts.page.is_pressed = 0
    charts.page.mouse("Released", x - 60, y)
    assert charts.edits == []
    assert charts.text('[data-key="0.5-1-max_text"]') == "70"


def test_type_limit(charts):
    """Click on a number to type another one."""
    charts.page.click(charts.find("0.5-1-min_text"))
    charts.page.type("32.125")  # The old number is selected, so this replaces it.
    charts.page.press("Enter", 13, "\r")
    (edit,) = charts.edits
    assert edit["changes"] == {"min_value": 32.125}


def test_type_impossible_limit(charts):
    """Explain what's wrong, and don't use it."""
    charts.page.click(charts.find("0.5-1-min_text"))
    charts.page.type("90")
    charts.page.press("Enter", 13, "\r")
    assert charts.text(".tooltip") == "This can't be more than 70"
    charts.page.press("Escape", 27)
    assert charts.edits == []


def test_arrow_keys(charts):
    """Several key presses are one edit, which is sent after a pause."""
    charts.page.js(f"{charts.find('0.5-1-min')}.focus()")
    for _ in range(3):
        charts.page.press("ArrowRight", 39)
    assert charts.edits == []
    charts.page.wait("model.get('edits').length > 0")
    (edit,) = charts.edits
    assert 30 < edit["changes"]["min_value"] < 40


def test_remove(charts):
    """Use the trash can."""
    charts.page.mouse("Moved", *charts.locate("0.5-1-min"))
    charts.page.click(charts.find("0.5-1-remove"))
    assert charts.edits == [{"action": "remove", "row": 1, "quantile": 0.5}]
    assert not charts.page.js(f"!!{charts.find('0.5-1-min')}")


def test_add_suggestion(charts):
    """Click on a "+" to add what it suggests."""
    charts.page.click(charts.find("0.95-1-add"))
    (edit,) = charts.edits
    assert edit == {
        "action": "add",
        "row": None,
        "quantile": 0.95,
        "changes": {"quantile": 0.95, "max_value": 98},
    }


def test_add_any_quantile(charts):
    """Type a quantile, and let Python suggest its limits."""
    charts.page.click("find('.add-another')")
    charts.page.type("20%")
    charts.page.press("Enter", 13, "\r")
    (edit,) = charts.edits
    assert edit == {"action": "add", "row": None, "quantile": 0.2, "changes": {}}


def test_zoom(charts):
    """Drag across the histogram to zoom in, and use a button to zoom out."""
    left, top = charts.page.js(
        "(() => { const box = find('.chart svg').getBoundingClientRect();"
        " return [box.x + 98, box.y + 60]; })()"
    )
    charts.page.drag((left + 100, top), (left + 200, top))
    (edit,) = charts.edits
    assert edit["action"] == "zoom"
    assert edit["range"] == pytest.approx([100 / 5.54, 200 / 5.54], abs=1.5)
    charts.show(make_data(is_zoomed=True, low=20, high=40))
    charts.page.click("find('button', 'Reset zoom')")
    assert charts.edits == [{"action": "zoom", "range": None}]


def test_describe(charts):
    """Write a description, and undo buttons only appear when there's something to undo."""
    assert charts.page.js("find('button', 'Undo').hidden")
    charts.page.click("find('button', 'Add a description')")
    charts.page.type("  These are apples.")
    charts.page.press("Enter", 13, "\r")
    assert charts.edits == [{"action": "describe", "description": "These are apples."}]
    charts.show(make_data(can_undo=True, explanation="These are apples."))
    assert charts.page.js("find('.explanation textarea').value") == "These are apples."
    charts.page.click("find('button', 'Undo')")
    assert charts.edits == [{"action": "undo"}]


def test_descriptions_are_text(charts):
    """Names and descriptions can't add anything to the page."""
    trick = "<img src=x onerror='window.tricked = true'>"
    charts.show(
        make_data(title=trick, label=trick, explanation=trick, provenance=trick)
    )
    time.sleep(0.2)
    assert charts.page.js("[findAll('img').length, !!window.tricked]") == [0, False]


def test_new_data_waits_for_the_user(charts):
    """Data that arrives while something is being dragged is shown after that."""
    x, y = charts.locate("0.5-1-max")
    charts.page.mouse("Moved", x, y)
    charts.page.is_pressed = 1
    charts.page.mouse("Pressed", x, y)
    charts.send(make_data(title="New"))
    assert charts.text(".name") == "A"
    charts.page.is_pressed = 0
    charts.page.mouse("Released", x, y)
    assert charts.text(".name") == "New"


def test_ignore_data_from_before_an_edit(charts):
    """Python may still be sending what it had before the latest edit."""
    charts.drag("0.5-1-max", 50)
    charts.send(make_data(title="Old"))
    assert charts.text(".name") == "A"
    charts.send(make_data(title="New") | {"applied": 1})
    assert charts.text(".name") == "New"
    charts.drag("0.5-1-max", 50)
    assert [edit["n"] for edit in charts.page.js("model.get('edits')")] == [2]


@pytest.mark.parametrize("log", [False, True])
@pytest.mark.parametrize("view", ["Histogram", "Cumulative"])
def test_views(charts, view, log):
    """Every kind of chart can be drawn, and its limits can be dragged."""
    data = make_data(low=1) | {"view": view, "log": log}
    if view == "Cumulative":
        data["charts"][0] |= {"x": [1, 50, 99], "y": [0.01, 0.5, 1]}
    charts.show(data)
    paths = charts.page.js("findAll('.chart path').map((e) => e.getAttribute('d'))")
    assert paths and not any("NaN" in path for path in paths)
    charts.drag("0.5-1-max", 20)
    assert charts.edits[0]["changes"]["max_value"] > 70


def test_no_data(charts):
    """Categories without any data still have a chart."""
    empty = {"x": [], "y": [], "records": 0, "missing": [], "quantile_values": []}
    data = make_data(**empty)
    for row in data["charts"][0]["rows"]:
        row["value"] = None
    charts.show(data)
    assert charts.text(".no-data") == "No data"
    assert charts.text(".status") == "2 of 2 fail"
