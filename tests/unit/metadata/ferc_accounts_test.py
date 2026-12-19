"""Tests for the compiled FERC charts of accounts and their cross-references.

The charts (``package_data/fercN/accounts.json``) and schedule indexes
(``package_data/fercN/schedules.json``) are compiled from 18 C.F.R. and the blank
forms by ``compile_ferc_accounts`` and ``compile_ferc_schedules``.
These tests check the committed files offline.
"""

import json
from pathlib import Path
from typing import Any

import pytest

import pudl
from pudl.metadata.ferc.accounts import (
    account_sort_key,
    expand_reserved_range,
    parse_account_line,
    smart_title,
)

PACKAGE_DATA = pudl.PUDL_PACKAGE_DATA_PATH
ACCOUNT_FORMS = ["1", "2", "6", "60"]
SCHEDULE_FORMS = [*ACCOUNT_FORMS, "714"]

COMMON_FIELDS = {
    "account",
    "description",
    "chart",
    "section",
    "group",
    "operation_type",
    "reserved",
    "parent",
    "implied",
    "cfr_cite",
}
# Forms 1 and 2 flag accounts that only Major or only Nonmajor utilities use; Form 60
# records say which form's chart an account range uses.
EXTRA_FIELDS = {
    "1": {"major_only", "nonmajor_only"},
    "2": {"major_only", "nonmajor_only"},
    "6": set(),
    "60": {"uses_form"},
}
CHARTS = {
    "1": {
        "balance_sheet",
        "electric_plant",
        "income",
        "retained_earnings",
        "operating_revenue",
        "om_expenses",
    },
    "2": {
        "balance_sheet",
        "gas_plant",
        "income",
        "retained_earnings",
        "operating_revenue",
        "om_expenses",
    },
    "6": {
        "balance_sheet",
        "carrier_property",
        "operating_revenue",
        "operating_expenses",
        "income",
        "retained_income",
    },
}
# Charts a form may cite besides its own.
CITES = {"1": {"2"}, "2": {"1"}, "6": set(), "60": {"1", "2"}, "714": set()}

# References no chart confirms, by form, with the schedules that cite them.
# Each needs a person to decide whether the form's text or the CFR is the odd one out,
# so they are not fixed automatically.
# The test fails if a new one appears or a listed one disappears.
PENDING: dict[str, dict[str, list[str]]] = {
    # Page 336 labels amortization of underground storage land "Account 402.2";
    # the CFR number for that account is 404.2.
    "2": {"402.2": ["336"]},
    # Form 60's income statement line is numbered 409.4; the CFR numbers income taxes
    # on extraordinary items 409.3.
    "60": {"409.4": ["301"]},
}


def load(form: str, name: str) -> Any:
    """Load one of a form's compiled JSON files."""
    path: Path = PACKAGE_DATA / f"ferc{form}" / f"{name}.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize("form", ACCOUNT_FORMS)
def test_account_records_have_expected_fields(form: str) -> None:
    """Every record has exactly the documented fields with the documented types."""
    records = load(form, "accounts")
    assert records
    for r in records:
        assert set(r) == COMMON_FIELDS | EXTRA_FIELDS[form], r["account"]
        assert isinstance(r["reserved"], bool)
        assert isinstance(r["implied"], bool)
        for flag in ("major_only", "nonmajor_only"):
            if flag in r:
                assert isinstance(r[flag], bool)


@pytest.mark.parametrize("form", ACCOUNT_FORMS)
def test_accounts_are_unique_and_cited(form: str) -> None:
    """One record per account, each with an eCFR citation for 18 CFR."""
    records = load(form, "accounts")
    numbers = [r["account"] for r in records]
    assert len(numbers) == len(set(numbers))
    assert all(r["cfr_cite"].startswith("18 CFR ") for r in records)
    assert all(r["description"] or r["implied"] for r in records)


@pytest.mark.parametrize("form", ["1", "2", "6"])
def test_chart_values(form: str) -> None:
    """The charts in each form's file are the documented ones."""
    assert {r["chart"] for r in load(form, "accounts")} == CHARTS[form]


@pytest.mark.parametrize("form", ACCOUNT_FORMS)
def test_sub_accounts_have_parents_in_the_file(form: str) -> None:
    """Every sub-account names a parent record, listed or implied.

    Sub-accounts use a dot (``117.1``), or a hyphen in Form 6 (``19-5``).
    Some dotted accounts (Form 6's ``186.1``) are accounts in their own right.
    """
    records = load(form, "accounts")
    numbers = {r["account"] for r in records}
    for rec in records:
        if rec["parent"] is not None:
            assert rec["parent"] in numbers
            assert rec["account"].startswith(rec["parent"])


@pytest.mark.parametrize("form", ACCOUNT_FORMS)
def test_implied_parents_have_no_description(form: str) -> None:
    """An implied parent has a null description and at least one sub-account."""
    records = load(form, "accounts")
    for rec in (r for r in records if r["implied"]):
        assert rec["description"] is None
        assert any(r["parent"] == rec["account"] for r in records)


@pytest.mark.parametrize("form", SCHEDULE_FORMS)
def test_own_accounts_resolve_in_own_chart(form: str) -> None:
    """Every ``ferc_accounts`` entry is in the form's own chart (listed or implied)."""
    if form == "714":
        pytest.skip("Form 714 has no chart of accounts")
    chart = {r["account"] for r in load(form, "accounts")}
    missing = {
        (s["schedule"], a)
        for s in load(form, "schedules")
        for a in s["ferc_accounts"]
        if a not in chart
    }
    assert not missing, f"Form {form} schedule accounts not in its chart: {missing}"


@pytest.mark.parametrize("form", SCHEDULE_FORMS)
def test_other_form_accounts_resolve_in_the_named_chart(form: str) -> None:
    """Every ``other_form_accounts`` entry is in a chart the form can cite."""
    charts = {g: {r["account"] for r in load(g, "accounts")} for g in ACCOUNT_FORMS}
    missing = []
    for sched in load(form, "schedules"):
        for other, accounts in sched["other_form_accounts"].items():
            assert other in CITES[form], (
                f"Form {form} schedule {sched['schedule']} cites Form {other}"
            )
            missing += [
                (sched["schedule"], other, a)
                for a in accounts
                if a not in charts[other]
            ]
    assert not missing, f"Form {form} cross-form accounts not in that chart: {missing}"


@pytest.mark.parametrize("form", SCHEDULE_FORMS)
def test_account_lists_are_unique(form: str) -> None:
    """No schedule lists the same account twice."""
    for sched in load(form, "schedules"):
        lists = [sched["ferc_accounts"], *sched["other_form_accounts"].values()]
        for accounts in lists:
            assert len(accounts) == len(set(accounts)), sched["schedule"]


def test_unconfirmed_references_match_the_reviewed_list() -> None:
    """The compiler's unconfirmed references are exactly the reviewed-pending ones."""
    actual = {
        form: refs
        for form in SCHEDULE_FORMS
        if (refs := load(form, "unconfirmed_accounts"))
    }
    assert actual == PENDING


def test_ranges_are_not_enumerated() -> None:
    """A range cites the accounts its chart has, not every number in between.

    Form 2 schedules 299 and 300 cite ``Accounts 480-495``; the chart has no 486.
    """
    for sched in load("2", "schedules"):
        assert "486" not in sched["ferc_accounts"], sched["schedule"]


def test_form60_ranges_resolve_to_the_chart_they_use() -> None:
    """Schedule 303's 500-598 and 800-894 members are filed under Forms 1 and 2."""
    sched = next(s for s in load("60", "schedules") if s["schedule"] == "303")
    other = sched["other_form_accounts"]
    assert "560" in other["1"] or "500" in other["1"]
    assert any(a.startswith("85") for a in other["2"])


@pytest.mark.parametrize("form", SCHEDULE_FORMS)
def test_excluded_accounts_have_reasons_and_stay_out(form: str) -> None:
    """``exclude_accounts`` in the schedule text files carry a reason and are honored."""
    text = load(form, "schedule_text")
    schedules = {s["schedule"]: s for s in load(form, "schedules")}
    for schedule, entry in text.items():
        for account, reason in entry.get("exclude_accounts", {}).items():
            assert isinstance(reason, str)
            assert reason.strip(), (
                f"Form {form} schedule {schedule} excludes {account} without a reason"
            )
            assert account not in schedules[schedule]["ferc_accounts"]
            for accounts in schedules[schedule]["other_form_accounts"].values():
                assert account not in accounts


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("101 Electric plant in service (Major only).", ("101", True, False)),
        ("114 Electric plant acquisition adjustments.", ("114", False, False)),
        ("19-5 Special deposits.", ("19-5", False, False)),
        ("112-113 [Reserved]", None),
    ],
)
def test_parse_account_line(text: str, expected: tuple | None) -> None:
    """Account lines split into number and flags; ranges are not single accounts."""
    parsed = parse_account_line(text, allow_flags=True)
    if expected is None:
        assert parsed is None or parsed[0] != "112-113" or parsed[4]
    else:
        assert parsed is not None
        assert (parsed[0], parsed[2], parsed[3]) == expected


def test_expand_reserved_range() -> None:
    """Reserved ranges expand to each account, including dotted sub-accounts."""
    assert expand_reserved_range("112-113 [Reserved]") == ["112", "113"]
    assert expand_reserved_range("111.1-111.2 [Reserved]") == ["111.1", "111.2"]
    assert expand_reserved_range("101 Electric plant") == []


def test_account_sort_key_orders_numerically() -> None:
    """Accounts sort by number, not text."""
    accounts = ["930.2", "93", "182.3", "19-5", "1"]
    assert sorted(accounts, key=account_sort_key) == [
        "1",
        "19-5",
        "93",
        "182.3",
        "930.2",
    ]


def test_smart_title_only_changes_all_lower_or_upper_case() -> None:
    """Mixed-case titles are left alone; others are title-cased."""
    assert smart_title("OPERATING REVENUES.") == "Operating Revenues"
    assert smart_title("cost of the plant") == "Cost of the Plant"
    assert smart_title("Gas Plant in Service") == "Gas Plant in Service"
