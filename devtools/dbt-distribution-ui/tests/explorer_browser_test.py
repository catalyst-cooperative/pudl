"""Use the notebook for exploring tests in a browser."""

import json
import urllib.parse

import pytest
from conftest import (
    COLUMN,
    GROUPED_TEST,
    TABLE,
    TABLE_WITHOUT_YEARS,
    is_up,
    use_modules_from,
    wait_for,
)

# The tables of ridgelines, from top to bottom
PARTS, MISTAKES = range(2)
YEAR_NAMES = [str(year) for year in range(2016, 2026)]


def in_row(table: int, name: str, selector: str) -> str:
    """Find something in one row of a table."""
    row = (
        f"[...document.querySelectorAll('.ridge-table')[{table}].querySelectorAll('tbody tr')]"
        f".find((row) => row.querySelector('th').textContent.trim() === {json.dumps(name)})"
    )
    return f"find({json.dumps(selector)}, '', {row})"


def button(text: str) -> str:
    """Find a button by what it says."""
    return f"find('button', {json.dumps(text)})"


def get_times(page) -> dict[str, str]:
    """Read how many times each part of the data is included."""
    return dict(
        page.js(f"""
            [...document.querySelectorAll('.ridge-table')[{PARTS}].querySelectorAll('tbody tr')]
              .map((row) => [row.querySelector('th').textContent.trim(), find('input', '', row).value])
        """)
    )


def choose_split(page, name: str) -> None:
    """Choose how to split the data."""
    page.click("find('button', '', document.querySelector('.group-data'))")
    page.click(
        f"findAll('[role=option]').find((e) => e.textContent.trim() === {json.dumps(name)})"
    )
    page.settle()


def test_change_years(explorer):
    """Leave years out, or repeat them, and see what the test would do."""
    normal = dict.fromkeys(YEAR_NAMES, "1")
    assert get_times(explorer) == normal
    assert list(get_times(explorer)) == YEAR_NAMES, "They should be in order."
    explorer.click(in_row(PARTS, "2016", "button[slot=decrement]"))
    explorer.settle()
    explorer.click(in_row(PARTS, "2025", "button[slot=increment]"))
    explorer.settle()
    assert get_times(explorer) == normal | {"2016": "0", "2025": "2"}
    explorer.click(button("Start over"))
    explorer.settle()
    assert get_times(explorer) == normal
    explorer.click(button("Repeat the last"))
    explorer.settle()
    assert get_times(explorer) == normal | dict.fromkeys(YEAR_NAMES[-3:], "2")


def test_change_plants(explorer):
    """Plants can be isolated, left out or repeated too, and each box only changes its own row.

    marimo can reuse a box for another row, and then changing one of them changed both.
    """
    choose_split(explorer, "plant_id_eia")
    names = list(get_times(explorer))
    assert len(names) == 11
    assert names[-1] == "2 others"
    first, second, *_ = names
    explorer.click(in_row(PARTS, first, "button:not([slot])"))
    explorer.settle()
    only_first = dict.fromkeys(names, "0") | {first: "1"}
    assert get_times(explorer) == only_first
    assert explorer.js(f"!!find('.legendtext', {json.dumps('Only ' + first)})")

    table = "document.querySelector('.ridge-table.parts')"
    explorer.click(f"find('button', 'Median', {table})")
    explorer.settle()
    assert list(get_times(explorer)) != names
    assert list(get_times(explorer))[-1] == names[-1], "The rest stays at the end."
    assert get_times(explorer) == only_first, "It should move with its row."
    explorer.click(in_row(PARTS, second, "button[slot=increment]"))
    explorer.settle()
    assert get_times(explorer) == only_first | {second: "1"}

    # Each way to split the data remembers its own changes.
    choose_split(explorer, "Year")
    assert set(get_times(explorer).values()) == {"1"}
    choose_split(explorer, "plant_id_eia")
    assert get_times(explorer) == only_first | {second: "1"}


@pytest.mark.parametrize("width", [1680, 1100])
def test_chart_does_not_cover_table(explorer, width):
    """The chart is beside the table if there's space, or below it if there isn't."""
    explorer.resize(width, 1000)
    choose_split(explorer, "plant_id_eia")
    table, chart = explorer.js("""(() => {
        const both = document.querySelector('.table-and-chart');
        return [...both.children].map((e) => {
            const { left, right, top, bottom } = e.getBoundingClientRect();
            return { left, right, top, bottom };
        });
    })()""")
    assert table["right"] <= chart["left"] or table["bottom"] <= chart["top"]


# What the last chart says about the mistakes that were chosen
GET_CHART = """
(() => {
  const chart = findAll('.js-plotly-plot').find((e) =>
    e.layout.xaxis.title?.text?.includes('too small'));
  return {
    markers: chart.data.filter((t) => t.mode === 'markers+text')
      .map((t) => [t.marker.symbol, t.y[0]]),
    lines: (chart.layout.shapes ?? []).filter((s) => s.line.dash === 'dash').map((s) => s.y0),
    labels: chart.layout.annotations.map((a) => a.text),
  };
})()
"""


def test_mistakes(explorer):
    """Every combination has markers that are on one line, and agree with the result above."""
    for changes, n_markers in (
        ({"2025": "×1k"}, 1),
        ({"2024": "×10", "2023": "×1.1"}, 1),
        ({"2016": "÷100"}, 2),
        ({"2023": "×1", "2024": "×1", "2025": "×1.1", "2016": "×−1"}, 1),
        ({"2025": "×1"}, 1),
        ({"2016": "×1"}, 0),
    ):
        for year, factor in changes.items():
            explorer.choose(in_row(MISTAKES, year, "select"), factor)
        chart = explorer.js(GET_CHART)
        assert len(chart["markers"]) == n_markers
        assert len(chart["lines"]) == bool(n_markers)
        if not n_markers:
            continue
        would_fail = explorer.js("!!find('*', 'The test would fail')")
        for symbol, height in chart["markers"]:
            assert symbol == ("x" if would_fail else "circle")
            assert height == pytest.approx(chart["lines"][0])


def test_change_all_years(explorer):
    """One dropdown changes the mistakes in every year."""
    explorer.choose(in_row(MISTAKES, "All", "select"), "÷10")
    selected = ".selectedOptions[0].textContent"
    for year in YEAR_NAMES:
        assert explorer.js(in_row(MISTAKES, year, "select") + selected) == "÷10"
    assert "<b>Total: 100%</b>" in explorer.js(GET_CHART)["labels"]


def test_chart_stays_in_place(explorer):
    """The chart beside the table doesn't move or change its size when its text changes."""
    get_place = """(() => {
        const row = document.querySelectorAll('.table-and-chart')[1];
        const plot = find('rect.nsewdrag[data-subplot=xy]', '', row).getBoundingClientRect();
        const around = row.getBoundingClientRect();
        return [plot.x - around.x, plot.width, plot.height].map(Math.round);
    })()"""
    before = explorer.js(get_place)
    for factor in ("×1.1", "÷1k", "×1"):
        explorer.choose(in_row(MISTAKES, "All", "select"), factor)
        assert explorer.js(get_place) == before


BREADCRUMBS = """
[...document.querySelectorAll('.breadcrumbs:not(.group-data) marimo-dropdown')]
  .map((e) => e.shadowRoot.textContent.trim()).join(' > ')
"""


def test_links(explorer):
    """A link shows a certain distribution, and one that's out of date still works."""
    url = explorer.js("location.origin + '/'")
    explorer.open(url, table=TABLE, column=COLUMN, category="NG")
    explorer.wait("!!document.querySelector('#filter')")
    assert " > NG" in explorer.js(BREADCRUMBS)
    explorer.open(url, table=TABLE_WITHOUT_YEARS)
    explorer.wait("!!document.querySelector('#filter')")
    assert "latitude" in explorer.js(BREADCRUMBS)
    explorer.open(url, table="gone")
    explorer.wait("!!document.querySelector('#filter')")
    assert explorer.js(BREADCRUMBS)


def test_links_when_editing(project, page, mocker):
    """All links open the same session, which has to notice that the address is different."""
    with use_modules_from(project.notebooks):
        import explorer_server  # noqa: PLC0415

        start = mocker.spy(explorer_server.subprocess, "Popen")
        links = [
            explorer_server.get_explorer_link(
                TABLE, COLUMN, "energy_source_code", GROUPED_TEST, category, mode="edit"
            )
            for category in ("NG", "BIT", "WC")
        ]
    try:
        wait_for(lambda: is_up(links[0].split("?")[0]), "the explorer", 60)
        for link, category in zip(links, ("NG", "BIT", "WC"), strict=True):
            page.open(link)
            page.wait(f"({BREADCRUMBS}).includes(' > {category}')", 60)
        # It looks like an app at first.
        assert page.js("document.querySelectorAll('.cm-editor').length") == 0
        # The password doesn't stay in the address.
        address = urllib.parse.urlsplit(page.js("location.href"))
        assert "access_token" not in urllib.parse.parse_qs(address.query)
    finally:
        start.spy_return.kill()


GET_RANGE = """
(() => {
  const picker = document.querySelector(".range-picker");
  const { left, width } = picker.querySelector("svg").getBoundingClientRect();
  const place = (element, side) => {
    const box = element.getBoundingClientRect();
    return (100 * (side === "middle" ? box.x + box.width / 2 - left : box[side] - left)) / width;
  };
  const selected = picker.querySelector("#selected-range rect");
  const start = selected.x.baseVal.value;
  return {
    handles: findAll("[role=slider]", "", picker).map((handle) => place(handle, "middle")),
    highlight: [start, start + selected.width.baseVal.value],
    labels: [...picker.querySelectorAll(".range-labels b")].map((b) => place(b, "middle")),
  };
})()
"""


@pytest.mark.parametrize("ends", [(20, 80), (45, 60), (62, 97)])
def test_range_slider(explorer, ends):
    """The highlighted part and the numbers follow both handles of the slider."""
    # Its values are just below and above 1. Rounding them once made the slider's steps uneven.
    explorer.open(explorer.js("location.origin"), table=TABLE, category="NG")
    handles = "findAll('[role=slider]', '', document.querySelector('.range-picker'))"
    box = "document.querySelector('.range-picker > svg').getBoundingClientRect()"
    # Move the right one first, so that they don't run into each other.
    for i in (1, 0):
        x, y = explorer.locate(f"{handles}[{i}]")
        left, width = explorer.js(f"[{box}.x, {box}.width]")
        explorer.drag((x, y), (left + width * ends[i] / 100, y))
        explorer.settle()
    found = explorer.js(GET_RANGE)
    # The handles stay inside the slider, so they're up to half their width from the exact place.
    assert found["handles"] == pytest.approx(ends, abs=1.5)
    assert found["highlight"] == pytest.approx(found["handles"], abs=1.2)
    assert found["labels"] == pytest.approx(found["handles"], abs=1.2)


def test_divider(explorer):
    """Drag the line between the columns to resize them. The page remembers that."""
    get_left = "parseFloat(document.querySelector('.column-divider').style.left)"
    before = explorer.wait(get_left)
    explorer.drag((before, 500), (before + 150, 500))
    after = explorer.js(get_left)
    assert after == pytest.approx(before + 150, abs=3)
    explorer.open(explorer.js("location.href"))
    explorer.wait(f"Math.abs({get_left} - {after}) < 3")
