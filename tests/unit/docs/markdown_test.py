"""Unit tests for [`pudl.docs.markdown`][]."""

import pytest

from pudl.docs import markdown
from pudl.metadata.classes import all_resources

TABLES = {"core_a__b", "_core_a__b"}
DICTIONARY = "data_dictionaries/pudl_db.md"


def test_table_anchors():
    """Anchors match the addresses that tables have always had, and are unique."""
    assert markdown.table_anchor("core_eia860__scd_plants") == "core-eia860-scd-plants"
    assert markdown.table_anchor("_core_eia860__x") == "i-core-eia860-x"
    names = {res.name for res in all_resources()}
    assert len({markdown.table_anchor(name) for name in names}) == len(names)


@pytest.mark.parametrize(
    ("text", "page", "expected"),
    [
        ("`core_a__b`", DICTIONARY, "[`core_a__b`](#core-a-b)"),
        ("`_core_a__b`", "index.md", f"[`_core_a__b`]({DICTIONARY}#i-core-a-b)"),
        ("`core_a__b`", "dev/x.md", f"[`core_a__b`](../{DICTIONARY}#core-a-b)"),
        # Python objects are looked up by Zensical.
        ("`pudl.helpers.f`", "index.md", "[`pudl.helpers.f`][]"),
        # Other code, and names that are already links, don't change.
        ("`plant_id`", "index.md", "`plant_id`"),
        ("`SELECT core_a__b`", "index.md", "`SELECT core_a__b`"),
        ("core_a__b", "index.md", "core_a__b"),
        ("[`core_a__b`](url)", "index.md", "[`core_a__b`](url)"),
        ("[`pudl.x`][]", "index.md", "[`pudl.x`][]"),
    ],
)
def test_link_names(text, page, expected):
    """Exact names of tables and PUDL objects become links relative to the page."""
    assert markdown.link_names(text, tables=TABLES, page=page) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (None, ""),
        ("a *b*  `c`\n| <d>", r"a \*b\* \`c\` \| &lt;d>"),
        ("plant_id_eia", "plant_id_eia"),
        ("_a b_", r"\_a b_"),
    ],
)
def test_escape(text, expected):
    """Markup is escaped, whitespace is collapsed, and column names stay readable."""
    assert markdown.escape(text) == expected


def test_table_cell():
    """Cells are a single line, and only pipes outside of code are escaped."""
    assert markdown.table_cell("a | b\n`c|d` *e*") == r"a \| b `c|d` *e*"
    assert markdown.table_cell(None) == ""
