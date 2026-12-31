"""Use the notebook for editing tests in a browser, and check what it saves."""

import json
from urllib.parse import parse_qs, urlsplit

import yaml
from conftest import TABLE

NAMES = "findAll('.chart .name').map((e) => e.textContent)"
STATUS = "document.querySelector('.test-status').textContent"


def in_chart(category: str, selector: str) -> str:
    """Find something in one category's chart."""
    chart = f"findAll('.chart').find((e) => find('.name', '', e).textContent === '{category}')"
    return f"find({json.dumps(selector)}, '', {chart})"


def button(text: str) -> str:
    """Find a button by what it says."""
    return f"find('button', {json.dumps(text)})"


def type_limit(page, category: str, key: str, value: str) -> None:
    """Click on a limit in a chart, and type another number."""
    label = in_chart(category, f'[data-key="{key}"]')
    page.click(label)
    page.wait(f"!{in_chart(category, 'input.number')}.hidden")
    page.type(value)
    page.press("Enter", 13, "\r")
    page.wait(f"{label}.textContent === '{value}'")
    page.wait(f"!{button('Save edits')}.disabled")
    page.settle()


def is_enabled(page, text: str) -> bool:
    """Check whether a button can be used."""
    return not page.js(f"{button(text)}.disabled")


def test_charts(editor):
    """There's a chart for each fuel, and one of them fails."""
    assert sorted(editor.js(NAMES)) == ["BIT", "NG", "WC"]
    assert "3 of 3 pass" in editor.js(f"{in_chart('BIT', '.status')}.textContent")
    assert "1 of 1 fails" in editor.js(f"{in_chart('WC', '.status')}.textContent")
    assert not is_enabled(editor, "Save edits")
    assert not is_enabled(editor, "Discard edits")


def test_edit_and_save(editor, project):
    """Fix the constraint that fails, and save it."""
    before = project.read_test()
    type_limit(editor, "WC", "0.5-1-min_text", "12")
    editor.wait(f"{in_chart('WC', '.status')}.textContent === '1 of 1 pass'")
    assert editor.js("!!find('.edited-tests.unsaved')")
    assert project.git("status", "--short") == "", "It isn't saved yet."

    editor.click(button("Save edits"))
    editor.wait("!!find('.edited-tests.uncommitted')", 60)
    after = project.read_test()
    assert after["arguments"]["constraints"].pop("WC") == [
        {"quantile": 0.5, "min_value": 12}
    ]
    del before["arguments"]["constraints"]["WC"]
    assert after == before, "Nothing else changed."
    # This also updates the file that's generated from the one we edit.
    generated = project.dbt / f"models/pudl/eia923/{TABLE}/schema.yml"
    assert "expect_quantile_constraints" in generated.read_text()
    assert yaml.safe_load(generated.read_text())["sources"]
    assert not project.drafts.exists() or json.loads(project.drafts.read_text()) == []


def test_warn_before_saving_failures(editor, project):
    """Saving a test that fails takes another click."""
    type_limit(editor, "BIT", "0.05-1-min_text", "19")
    editor.click(button("Save edits"))
    editor.wait("!!find('.dialog', 'This test would fail')")
    assert "WC" in editor.js("find('.dialog .failures').textContent")
    editor.click(button("Go back"))
    editor.wait("!find('.dialog')")
    assert project.git("status", "--short") == ""
    editor.click(button("Save edits"))
    editor.click(button("Save anyway"))
    editor.wait("!!find('.edited-tests.broken')", 60)
    (first, *_) = project.read_test()["arguments"]["constraints"]["BIT"]
    assert first == {"quantile": 0.05, "min_value": 19}


def test_undo_and_discard(editor):
    """There are two ways to change your mind."""
    label = f"{in_chart('BIT', '[data-key="0.05-1-min_text"]')}.textContent"
    type_limit(editor, "BIT", "0.05-1-min_text", "19")
    type_limit(editor, "BIT", "0.05-1-min_text", "18")
    assert editor.js(label) == "18"
    editor.click(in_chart("BIT", ".subtitle button:not([hidden])"))
    editor.wait(f"{label} === '19'")
    editor.settle()
    editor.click(button("Discard edits"))
    editor.wait(f"{label} === '20'")
    editor.settle()
    assert not is_enabled(editor, "Save edits")


def test_unsaved_edits_survive(editor, project):
    """Opening the notebook again brings back edits that weren't saved."""
    type_limit(editor, "BIT", "0.05-1-min_text", "19")
    (draft,) = json.loads(project.drafts.read_text())
    assert draft["key"][0] == TABLE
    editor.open(editor.js("location.href"))
    label = in_chart("BIT", '[data-key="0.05-1-min_text"]')
    editor.wait(f"{label}?.textContent === '19'", 60)
    editor.settle()
    assert is_enabled(editor, "Save edits")


def test_describe_category(editor, project):
    """The description of a category is saved with the test."""
    editor.click(in_chart("NG", ".explanation button"))
    editor.wait(f"!!{in_chart('NG', '.explanation textarea')}")
    editor.type("Natural gas is mostly methane.")
    editor.press("Enter", 13, "\r")
    editor.wait(f"!{button('Save edits')}.disabled")
    editor.click(button("Save edits"))
    editor.click(button("Save anyway"))
    editor.wait("!!find('.edited-tests.broken')", 60)
    assert "Natural gas is mostly methane." in json.dumps(project.read_test())


def test_explore_link(editor):
    """Each chart links to the other notebook, which shows the same distribution."""
    link = editor.js(f"{in_chart('NG', 'a.link')}.href")
    query = parse_qs(urlsplit(link).query)
    assert (query["table"], query["category"]) == ([TABLE], ["NG"])
    assert "access_token" not in query, "Apps don't have a password."
    editor.open(link)
    editor.wait("!!document.querySelector('#filter')", 60)
    assert "NG" in editor.js("document.querySelector('.breadcrumbs').innerText") or (
        editor.js("location.search").endswith("category=NG")
    )
