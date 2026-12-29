"""Tests for the compiled FERC charts of accounts and their cross-references.

The charts (``package_data/fercN/accounts.json``) and schedule indexes
(``package_data/fercN/schedules.json``) are compiled from 18 C.F.R. and the blank
forms by ``compile_ferc_accounts`` and ``compile_ferc_schedules``.
These tests check the committed files offline, and run the parsers on the short excerpts
of each part in ``tests/data/ferc_ecfr``.
"""

import json
from pathlib import Path
from typing import Any

import pytest

import pudl
from pudl.metadata.ferc import FORMAT_VERSION
from pudl.metadata.ferc.accounts import (
    account_sort_key,
    add_hierarchy,
    compile_accounts,
    expand_reserved_range,
    parse_account_line,
    parse_extract_form,
    parse_form6,
    parse_form60,
    smart_title,
)

PACKAGE_DATA = pudl.PUDL_PACKAGE_DATA_PATH
ECFR_EXCERPTS = Path(__file__).parents[2] / "data" / "ferc_ecfr"
ACCOUNT_FORMS = ["1", "2", "6", "60"]
SCHEDULE_FORMS = [*ACCOUNT_FORMS, "714"]

COMMON_FIELDS = {
    "account",
    "description",
    "chart",
    "section",
    "group",
    "operation_type",
    "placement_inferred",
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
    """Load one of a form's JSON files, without the metadata of the compiled ones."""
    path: Path = PACKAGE_DATA / f"ferc{form}" / f"{name}.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    return data[name] if name in ("accounts", "schedules") else data


@pytest.mark.parametrize("form", ACCOUNT_FORMS)
def test_account_records_have_expected_fields(form: str) -> None:
    """Every record has exactly the documented fields with the documented types."""
    records = load(form, "accounts")
    assert records
    for r in records:
        assert set(r) == COMMON_FIELDS | EXTRA_FIELDS[form], r["account"]
        assert isinstance(r["reserved"], bool)
        assert isinstance(r["implied"], bool)
        assert isinstance(r["placement_inferred"], bool)
        for flag in ("major_only", "nonmajor_only"):
            if flag in r:
                assert isinstance(r[flag], bool)


@pytest.mark.parametrize("form", ACCOUNT_FORMS)
def test_accounts_metadata(form: str) -> None:
    """The file says which edition of which CFR part it was compiled from."""
    path = PACKAGE_DATA / f"ferc{form}" / "accounts.json"
    metadata = json.loads(path.read_text(encoding="utf-8"))["metadata"]
    part = {"1": "101", "2": "201", "6": "352", "60": "367"}[form]
    date = metadata["ecfr_date"]
    assert metadata == {
        "form": form,
        "format_version": FORMAT_VERSION,
        "source": f"18 CFR Part {part}",
        "ecfr_date": date,
        "ecfr_url": f"https://www.ecfr.gov/on/{date}/title-18/part-{part}",
    }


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
        assert rec["placement_inferred"]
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
    sched = next(s for s in load("60", "schedules") if s["page"] == "303")
    other = sched["other_form_accounts"]
    assert "560" in other["1"] or "500" in other["1"]
    assert any(a.startswith("85") for a in other["2"])


@pytest.mark.parametrize("form", SCHEDULE_FORMS)
def test_excluded_accounts_have_reasons_and_stay_out(form: str) -> None:
    """``exclude_accounts`` in the schedule text files carry a reason and are honored."""
    text = load(form, "schedule_text")
    schedules = {
        s["page"]: s for s in load(form, "schedules") if s["final_report_year"] is None
    }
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
    with pytest.raises(ValueError, match="between a whole account and a sub-account"):
        expand_reserved_range("111-111.2 [Reserved]")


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
    assert sorted(["338.27", "338.6", "338"], key=account_sort_key) == [
        "338",
        "338.6",
        "338.27",
    ]


def test_account_sort_key_parses_every_reference_style() -> None:
    """Sub-accounts match however they are written, and ranges sort after their start."""
    assert account_sort_key("19-5") == account_sort_key("19.5")
    assert sorted(["403.1", "403-403.1", "403"], key=account_sort_key) == [
        "403",
        "403-403.1",
        "403.1",
    ]
    with pytest.raises(ValueError, match="Unrecognised"):
        account_sort_key("Schedule 204")


def excerpt(part: str) -> str:
    """Load the excerpt of one CFR part."""
    return (ECFR_EXCERPTS / f"part{part}.xml").read_text(encoding="utf-8")


def placements(records: list[dict]) -> dict[str, tuple]:
    """Map each account to where the parser put it."""
    fields = ("chart", "section", "group", "operation_type")
    return {r["account"]: tuple(r[f] for f in fields) for r in records}


def test_parse_part_101() -> None:
    """Part 101: headings, flags, a reserved range, and an account in no chart list."""
    records = parse_extract_form(excerpt("101"), "101", with_major=True)
    by_account = {r["account"]: r for r in records}
    placed = placements(records)
    assets = ("balance_sheet", "Assets and Other Debits", "Utility Plant", None)
    power = ("om_expenses", "1. Power Production Expenses", "Steam Power Generation")
    assert placed["101"] == assets
    assert placed["500"] == (*power, "Operation")
    assert placed["510"] == (*power, "Maintenance")
    # This chart's title is in a malformed <P>.
    assert placed["433"] == ("retained_earnings", None, None, None)
    # Defined by a heading only, so placed beside 403.
    assert placed["403.1"] == placed["403"]
    assert [a for a, r in by_account.items() if r["placement_inferred"]] == ["403.1"]
    assert by_account["101"]["description"] == "Electric plant in service"
    assert by_account["101"]["major_only"]
    assert by_account["103.1"]["nonmajor_only"]
    assert {a for a, r in by_account.items() if r["reserved"]} == {"112", "113"}


def test_parse_part_201() -> None:
    """Part 201: lettered and numbered groups nest, and 321 is placed beside 320."""
    placed = placements(parse_extract_form(excerpt("201"), "201", with_major=True))
    production = ("gas_plant", "2. Production Plant")
    assert placed["301"] == ("gas_plant", "1. Intangible Plant", None, None)
    assert placed["320"] == (*production, "Manufactured Gas Production Plant", None)
    assert placed["321"] == placed["320"]
    assert placed["325.1"] == (
        *production,
        "Natural Gas Production Plant / Natural Gas Production and Gathering Plant",
        None,
    )


def test_parse_part_352() -> None:
    """Part 352: the property table, shared headings, and hyphenated sub-accounts."""
    records = parse_form6(excerpt("352"))
    descriptions = {r["account"]: r["description"] for r in records}
    placed = placements(records)
    assert {descriptions[a] for a in ("101", "151", "171")} == {"Land"}
    assert {descriptions[a] for a in ("102", "152")} == {"Right of Way"}
    assert placed["101"][0] == "carrier_property"
    assert "10-5" in placed  # written 10.5 in the balance sheet form
    assert placed["19-5"] == ("balance_sheet", "Assets", "Current Assets", None)
    assert placed["20"][2] == "Investments and Special Funds"
    # Defined by a heading only, so placed beside 14.
    assert placed["14-5"] == placed["14"]
    assert [r["account"] for r in records if r["placement_inferred"]] == ["14-5"]


def test_parse_part_367() -> None:
    """Part 367: one section per account, and a range that uses another form's chart."""
    records = {r["account"]: r for r in parse_form60(excerpt("367"))}
    assert records["123"]["chart"] == "balance_sheet"
    assert records["123"]["group"] == "Other Property and Investments"
    assert records["457.1"]["chart"] == "operating_revenue"
    assert records["457.1"]["cfr_cite"] == "18 CFR 367.4571"
    assert records["500-598"]["uses_form"] == "1"


def test_add_hierarchy_implies_a_missing_parent() -> None:
    """The CFR lists 120.1 and 120.2 but no 120, so a stub is added before them."""
    records = parse_extract_form(excerpt("101"), "101", with_major=True)
    records = add_hierarchy(records, "1")
    accounts = [r["account"] for r in records]
    assert accounts.index("120") == accounts.index("120.1") - 1
    assert [r["account"] for r in records if r["implied"]] == ["120"]
    assert next(r for r in records if r["account"] == "101.1")["parent"] == "101"


def test_compile_accounts_rewrites_only_changed_accounts(tmp_path: Path) -> None:
    """A later eCFR date with the same accounts leaves the file alone."""
    (tmp_path / "ferc6").mkdir()
    path = tmp_path / "ferc6" / "accounts.json"

    def compile_text(date: str, xml: str) -> dict:
        """Compile Form 6 from ``xml`` as if it were the eCFR text on ``date``."""
        (tmp_path / f"title18_part352_{date}.xml").write_text(xml, encoding="utf-8")
        compile_accounts(["6"], date=date, out_dir=tmp_path, cache_dir=tmp_path)
        return json.loads(path.read_text(encoding="utf-8"))

    first = compile_text("2026-01-01", excerpt("352"))
    assert first["metadata"]["ecfr_date"] == "2026-01-01"
    assert compile_text("2027-01-01", excerpt("352")) == first
    changed = excerpt("352").replace("Special deposits", "Restricted deposits")
    assert changed != excerpt("352")
    updated = compile_text("2028-01-01", changed)
    assert updated["metadata"]["ecfr_date"] == "2028-01-01"
    assert updated["accounts"] != first["accounts"]


def test_smart_title_only_changes_all_lower_or_upper_case() -> None:
    """Mixed-case titles are left alone; others are title-cased."""
    assert smart_title("OPERATING REVENUES.") == "Operating Revenues"
    assert smart_title("cost of the plant") == "Cost of the Plant"
    assert smart_title("Gas Plant in Service") == "Gas Plant in Service"
