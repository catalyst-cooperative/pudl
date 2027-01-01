"""Unit tests for [`pudl.docs.data_dictionary`][]."""

import shutil

import pytest

from pudl import PUDL_DOCS_PATH
from pudl.docs import data_dictionary
from pudl.docs.markdown import DATA_DICTIONARY_PAGE, table_anchor
from pudl.metadata.classes import Encoder, Package
from pudl.metadata.codes import CODE_METADATA
from pudl.metadata.warnings import USAGE_WARNINGS, UsageWarning

# Real code tables to render: one with no code fixes, and one with.
PLAIN_CODES = "core_eia__codes_averaging_periods"
FIXED_CODES = "core_eia__codes_boiler_status"


@pytest.fixture
def docs_dir(tmp_path):
    """A docs directory with all the real templates and the output directory."""
    shutil.copytree(PUDL_DOCS_PATH / "templates", tmp_path / "templates")
    (tmp_path / "data_dictionaries").mkdir()
    return tmp_path


def test_usage_warnings_to_md(docs_dir, mocker):
    """Titled warnings are listed alphabetically with anchors, details and no escaping."""
    mocker.patch.object(
        data_dictionary,
        "USAGE_WARNINGS",
        {
            "zebra": UsageWarning(title="Zebra", description="Stripes & [links](u)."),
            "red_apple": UsageWarning(
                title="apple", description="Short.", details="Line one.\n\nLine two."
            ),
            "untitled": UsageWarning(description="Not on the page."),
        },
    )

    data_dictionary.usage_warnings_to_md(docs_dir)

    text = (docs_dir / data_dictionary.USAGE_WARNINGS_PAGE).read_text()
    # Sorted case-insensitively by title, and untitled warnings are omitted.
    assert text.index("## apple { #red-apple }") < text.index("## Zebra { #zebra }")
    assert "Not on the page." not in text
    assert "Short.\n\nLine one.\n\nLine two.\n" in text
    # Markup is passed through unescaped.
    assert "Stripes & [links](u)." in text


def test_usage_warnings_page_covers_real_warnings(docs_dir):
    """Every titled warning appears on the generated page."""
    data_dictionary.usage_warnings_to_md(docs_dir)

    text = (docs_dir / data_dictionary.USAGE_WARNINGS_PAGE).read_text()
    titled = {k: w for k, w in USAGE_WARNINGS.items() if w.title}
    assert titled
    for warning in titled.values():
        assert f"## {warning.title} {{ #" in text
        assert warning.description in text
    # Other documentation links to this anchor, so it must not change.
    assert "{ #harvested }" in text


def test_usage_warnings_have_descriptions():
    """Every warning has the description embedded in table descriptions."""
    assert all(w.description.strip() for w in USAGE_WARNINGS.values())


def test_codes_to_md_covers_every_code_table(docs_dir):
    """Each code table gets a section with its codes and any codes we replace."""
    data_dictionary.codes_to_md(docs_dir)

    text = (docs_dir / data_dictionary.CODES_PAGE).read_text()
    assert text.count("# PUDL Code Metadata") == 1
    sections = {
        section.split(" ", 1)[0]: section for section in text.split("\n## ")[1:]
    }
    assert set(sections) == set(CODE_METADATA)
    assert "Fixed Codes" not in sections[PLAIN_CODES]
    assert "| OH | one_hr | One hour. |" in sections[PLAIN_CODES]
    code_fixes = Encoder.from_code_id(FIXED_CODES).code_fixes
    assert code_fixes
    for bad_code, good_code in code_fixes.items():
        assert f"| {bad_code} | {good_code} |" in sections[FIXED_CODES]


def test_package_to_md(docs_dir):
    """Every table gets a section that can be linked to by name or by old address."""
    package = Package.from_resource_ids(resource_ids=(PLAIN_CODES, FIXED_CODES))
    path = docs_dir / DATA_DICTIONARY_PAGE

    data_dictionary.package_to_md(package, docs_dir=docs_dir, path=path)

    text = path.read_text()
    assert text.startswith("# PUDL Data Dictionary\n")
    for resource in package.get_sorted_resources():
        name = resource.name
        assert f'<a id="{name}"></a>\n\n## {name} {{ #{table_anchor(name)} }}' in text
        for field in resource.schema.fields:
            assert f"\n| {field.name} | {field.type} |" in text
