"""Check the compiled FERC schedule indexes against a live ``$PUDL_OUTPUT``.

The table names in ``package_data/fercN/schedules.json`` come from the raw FERC XBRL
and DBF datapackages and the PUDL Parquet descriptor.
These checks need a complete build, so they run only with ``--live-pudl-output``.
"""

import json
from pathlib import Path

import pytest

import pudl

FORMS = ["1", "2", "6", "60", "714"]


@pytest.fixture(scope="module")
def live_output(request, pudl_test_paths) -> Path:
    """The live ``$PUDL_OUTPUT`` directory, or skip when it is not in use."""
    if not request.config.getoption("--live-pudl-output"):
        pytest.skip("requires --live-pudl-output")
    return pudl_test_paths.pudl_output


def schedules(form: str) -> list[dict]:
    """Load a form's compiled schedules."""
    path = pudl.PUDL_PACKAGE_DATA_PATH / f"ferc{form}" / "schedules.json"
    return json.loads(path.read_text(encoding="utf-8"))


def resource_names(path: Path) -> set[str]:
    """Return the resource names in a datapackage descriptor."""
    return {
        r["name"] for r in json.loads(path.read_text(encoding="utf-8"))["resources"]
    }


@pytest.mark.parametrize("form", FORMS)
def test_xbrl_tables_exist_in_datapackage(live_output: Path, form: str) -> None:
    """XBRL table names come from the XBRL datapackage."""
    names = resource_names(live_output / f"ferc{form}_xbrl_datapackage.json")
    for e in schedules(form):
        for t in e["xbrl_tables"]:
            assert t in names, f"ferc{form} {e['schedule']}: unknown XBRL table {t}"


@pytest.mark.parametrize("form", ["1", "2", "6", "60"])
def test_dbf_tables_exist_in_datapackage(live_output: Path, form: str) -> None:
    """DBF table names come from the DBF datapackage."""
    names = resource_names(live_output / f"ferc{form}_dbf_datapackage.json")
    for e in schedules(form):
        for t in e["dbf_tables"]:
            assert t in names, f"ferc{form} {e['schedule']}: unknown DBF table {t}"


@pytest.mark.parametrize("form", FORMS)
def test_pudl_tables_exist_in_descriptor(live_output: Path, form: str) -> None:
    """PUDL table names come from the PUDL Parquet descriptor."""
    names = resource_names(live_output / "parquet" / "datapackage.json")
    for e in schedules(form):
        for t in e["pudl_tables"]:
            assert t in names, f"ferc{form} {e['schedule']}: unknown PUDL table {t}"
