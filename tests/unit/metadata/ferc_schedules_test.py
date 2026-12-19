"""Tests for the compiled FERC schedule indexes (``package_data/fercN/schedules.json``).

These check the structure every file promises, that each schedule carries a real
description, and that the compiler's account and table-name parsing behave as
documented.
The table names are checked against built outputs in
``tests/integration/metadata/ferc_schedules_live_output_test.py``.
"""

import json
import re
from typing import Any

import pytest

import pudl
from pudl.metadata.ferc.schedules import (
    dbf_schedule_keys,
    extract_accounts,
    extract_cell_accounts,
    xbrl_schedule_key,
)

FORMS = ["1", "2", "6", "60", "714"]
KEYS = {
    "title",
    "description",
    "pudl_tables",
    "xbrl_tables",
    "dbf_tables",
    "schedule",
    "ferc_accounts",
    "other_form_accounts",
}
ACCOUNT_RE = re.compile(r"^\d{2,3}(\.\d+)?$")


def load(form: str) -> list[dict[str, Any]]:
    """Load a form's compiled schedules."""
    path = pudl.PUDL_PACKAGE_DATA_PATH / f"ferc{form}" / "schedules.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize("form", FORMS)
def test_schedule_entries_have_expected_structure(form: str) -> None:
    """Every entry has exactly the documented keys and typed values."""
    entries = load(form)
    assert entries
    for e in entries:
        assert set(e) == KEYS, e.get("schedule")
        assert isinstance(e["schedule"], str)
        assert e["schedule"]
        assert e["title"].strip(), f"ferc{form} {e['schedule']}: empty title"
        for field in ("pudl_tables", "xbrl_tables", "dbf_tables", "ferc_accounts"):
            assert isinstance(e[field], list)
            assert e[field] == sorted(set(e[field])) or field == "ferc_accounts"
        for a in e["ferc_accounts"]:
            assert ACCOUNT_RE.match(a), f"ferc{form} {e['schedule']}: bad account {a!r}"


@pytest.mark.parametrize("form", FORMS)
def test_schedule_keys_are_unique(form: str) -> None:
    """Schedule keys identify entries, so they cannot repeat."""
    keys = [e["schedule"] for e in load(form)]
    assert len(keys) == len(set(keys))


@pytest.mark.parametrize("form", FORMS)
def test_descriptions_are_informative(form: str) -> None:
    """A description must say more than the title does."""
    for e in load(form):
        desc = e["description"].strip()
        assert desc, f"ferc{form} {e['schedule']}: empty description"
        assert desc.lower() != e["title"].lower()
        assert len(desc) >= 40, f"ferc{form} {e['schedule']}: description too short"


def test_form714_has_no_dbf_tables_and_links_pudl_tables() -> None:
    """Form 714 is XBRL-only in this index; PUDL tables derive from its schedules."""
    entries = {e["schedule"]: e for e in load("714")}
    assert all(not e["dbf_tables"] for e in entries.values())
    assert "core_ferc714__respondent_id" in entries["01_1"]["pudl_tables"]
    assert "core_ferc714__hourly_planning_area_demand" in entries["03_2"]["pudl_tables"]


def test_form60_schedules_map_to_pages() -> None:
    """Form 60 keys are page numbers; the comparative balance sheet is page 101."""
    entries = {e["schedule"]: e for e in load("60")}
    assert {"1", "2", "101", "301", "303", "307", "308"} <= set(entries)
    assert entries["101"]["xbrl_tables"] == ["comparative_balance_sheet_001_instant"]
    assert entries["101"]["dbf_tables"] == ["f60_i_comp_bal"]
    assert {"457", "457.1"} <= set(entries["307"]["ferc_accounts"])


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Report in Accounts 101-103 and 106", {"101-103", "106"}),
        ("Account 182.3, Other Regulatory Assets", {"182.3"}),
        ("accounts 500, 510, and 520", {"500", "510", "520"}),
        ("Utility Plant (101-106, 114)", {"101-106", "114"}),
        ("Accounts 480-495", {"480-495"}),
        ("Accounts 700-798", {"700-798"}),
        ("Rents (801.5)", {"801.5"}),
        ("Account | 10 | 11 | Line No. 12", set()),
        ("See page 204 for details", set()),
    ],
)
def test_extract_accounts(text: str, expected: set[str]) -> None:
    """Account extraction keeps ranges as tokens and ignores column and page numbers."""
    assert extract_accounts(text) == expected


def test_extract_accounts_two_digit_mode() -> None:
    """Form 6 uses two-digit accounts such as Account No. 30."""
    got = extract_accounts("Account Nos. 30 and 540, Carrier Property", 2)
    assert got == {"30", "540"}


def test_extract_cell_accounts_skips_page_references() -> None:
    """Cells that follow a 'Page' label are cross-references, not accounts."""
    text = "Line | 2 | Account | 101 | Plant | Page | 103 | 404-405 | 107"
    assert extract_cell_accounts(text, "101") == {"101", "404-405", "107"}


@pytest.mark.parametrize(
    ("table", "expected"),
    [
        ("control_over_respondent_102_duration", "102"),
        ("identification_001_duration", "1"),
        ("extraordinary_property_losses_account_182_1_230b_instant", "230b"),
        ("notes_to_financial_statements_122_1_duration", "122.1"),
        ("important_changes_during_the_quarter_year_108_1_duration", "108"),
        (
            "securities_issued_or_assumed_and_securities_refunded_or_retired_during_the_year_255_1_duration",
            "255.1",
        ),
        ("shipper_supplied_gas_for_the_current_quarter_521_m2_duration", "521"),
        ("system_map_522_duration", "522.1"),
        ("investments_in_subsidiary_companies_account_123_1_224_instant", "224"),
    ],
)
def test_xbrl_schedule_key(table: str, expected: str) -> None:
    """XBRL table names map to schedule keys, including Form 2's irregular names."""
    assert xbrl_schedule_key(table, set()) == expected


def test_dbf_schedule_keys() -> None:
    """Form 6 DBF tables use the ported mapping; Form 2 tables use the embedded page."""
    assert dbf_schedule_keys("f6_invest_affil", set()) == ["202", "204"]
    assert dbf_schedule_keys("f2_204_gas_plant", {"204"}) == ["204"]
    assert dbf_schedule_keys("f2_204_gas_plant", set()) == []
    assert dbf_schedule_keys("f2_s0_sched_info", {"204"}) == []
