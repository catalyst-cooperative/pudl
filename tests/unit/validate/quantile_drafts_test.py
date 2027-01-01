"""Unit tests for pudl.validate.quantile_drafts."""

import pytest

from pudl.validate import quantile_drafts as qd
from pudl.validate import quantile_tests as qt

KEY = ("plants", "capacity_mw", None, "plants__capacity_mw__quantiles")
GROUPED_KEY = ("plants", "capacity_mw", "state", qd.NEW_TEST)


def make_test(key: qd.Key, category: str | None = None) -> qt.QuantileTest:
    """Make a test with one constraint."""
    metadata = {category: {"description": "Why"}} if category else {}
    return qt.QuantileTest.model_validate(
        {
            "table": key[0],
            "column": key[1],
            "group_by": key[2],
            "name": key[3],
            "row_condition": "capacity_mw <> 0",
            "constraints": {category: [{"quantile": 0.5, "min_value": 1}]},
            "category_metadata": metadata,
        }
    )


def make_draft(key: qd.Key, category: str | None = None) -> qd.QuantileTestDraft:
    """Make an unsaved change to the constraints of a test."""
    provenance = qt.Provenance(source="manual")
    contents = {
        "rows": [
            {"category": category, "quantile": 0.5, "min_value": 1, "max_value": None}
        ],
        "category_metadata": {category: qt.CategoryMetadata(provenance=provenance)},
        "undo": [{"rows": []}],
        "unsaved": {"name": key[3], "passes": True, "outcome": "It passes."},
    }
    return qd.QuantileTestDraft.from_notebook(key, contents, make_test(key, category))


@pytest.fixture
def path(tmp_path):
    """The file with drafts, which doesn't exist yet."""
    return tmp_path / "drafts.json"


@pytest.mark.parametrize(("key", "category"), [(KEY, None), (GROUPED_KEY, "CO")])
def test_round_trip(path, key, category):
    """Everything comes back the same, even if there's no category."""
    draft = make_draft(key, category)
    qd.store_draft(path, key, draft)
    assert qd.load_drafts(path) == {key: draft}
    assert qd.load_drafts(path)[key].to_test() == make_test(key, category)
    restored = qd.restore_drafts(path, saved=[KEY])[key]
    assert restored == draft.to_notebook()
    assert restored["category_metadata"][category].provenance.source == "manual"
    assert "undo" not in restored


def test_store_draft(path):
    """Changing one draft leaves the others alone."""
    assert qd.load_drafts(path) == {}
    qd.store_draft(path, KEY, None)
    assert not path.exists()  # There was nothing to change.
    first, second = make_draft(KEY), make_draft(GROUPED_KEY, "CO")
    qd.store_draft(path, KEY, first)
    qd.store_draft(path, GROUPED_KEY, second)
    modified = path.stat().st_mtime_ns
    qd.store_draft(path, KEY, first)
    assert path.stat().st_mtime_ns == modified
    qd.store_draft(path, KEY, None)
    assert qd.load_drafts(path) == {GROUPED_KEY: second}
    assert [p.name for p in path.parent.iterdir()] == ["drafts.json"]


def test_invalid_test(path):
    """Changes that can't be saved in the schema file yet are still kept."""
    draft = qd.QuantileTestDraft.from_notebook(KEY, {"row_condition": "oops("}, None)
    qd.store_draft(path, KEY, draft)
    assert qd.load_drafts(path)[KEY].to_test() is None
    assert qd.restore_drafts(path, [KEY]) == {KEY: {"row_condition": "oops("}}


@pytest.mark.parametrize(
    "contents",
    ["[{", "{}x", '[{"key": 1}]', '[{"key": ["a", "b", null, "c"], "x": 1}]'],
)
def test_broken_file(path, contents):
    """A file that can't be read is set aside, so that nothing is lost."""
    path.write_text(contents)
    assert qd.load_drafts(path) == {}
    assert not path.exists()
    assert path.with_suffix(".broken.json").read_text() == contents


def test_test_is_gone(path):
    """If the original test isn't there anymore, the changes become a new test."""
    qd.store_draft(path, KEY, make_draft(KEY))
    new_key = (*KEY[:-1], qd.NEW_TEST)
    restored = qd.restore_drafts(path, saved=[])
    assert list(restored) == [new_key]
    assert restored[new_key]["name"] == KEY[-1]
    assert restored[new_key]["row_condition"] == "capacity_mw <> 0"
    assert restored[new_key]["rows"][0]["min_value"] == 1
    assert list(qd.load_drafts(path)) == [new_key]


def test_no_room_for_a_new_test(path):
    """Changes stay in the file if there's nowhere to put them in the notebook."""
    new_key = (*KEY[:-1], qd.NEW_TEST)
    qd.store_draft(path, KEY, make_draft(KEY))
    qd.store_draft(path, new_key, make_draft(new_key))
    assert list(qd.restore_drafts(path, saved=[])) == [new_key]
    assert set(qd.load_drafts(path)) == {KEY, new_key}
