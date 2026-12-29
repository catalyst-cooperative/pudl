"""Tests for the compiled FERC schedule indexes (``package_data/fercN/schedules.json``).

These check the structure every file promises, that each schedule carries a real
description, and that the compiler's account and table-name parsing behave as
documented.
The PUDL tables are checked against PUDL's own metadata and asset graph, so adding,
renaming or rewiring a table fails here until the index is updated. The raw table names
are checked in ``tests/pipeline/metadata/ferc_schedules_test.py``, which needs built
outputs.
"""

import json
import re
from pathlib import Path
from typing import Any

import pytest
from dagster import AssetKey

import pudl
from pudl.definitions import defs
from pudl.metadata.classes import PUDL_PACKAGE
from pudl.metadata.ferc import FORMAT_VERSION
from pudl.metadata.ferc.schedules import (
    blank_forms,
    dbf_schedule_key,
    dbf_tables_by_schedule,
    extract_accounts,
    extract_cell_accounts,
    hand_placed,
    older_blank_forms,
    older_texts,
    parse_ferc714_form,
    parse_toc_form,
    pudl_tables_by_schedule,
    raw_tables,
    read_pages,
    unplaced_tables,
    warn_missing_text,
    xbrl_schedule_key,
)

FORMS = ["1", "2", "6", "60", "714"]
TABLE_FIELDS = ("pudl_tables", "derived_pudl_tables", "xbrl_tables", "dbf_tables")
KEYS = {
    "schedule",
    "page",
    "title",
    "description",
    "final_report_year",
    *TABLE_FIELDS,
    "ferc_accounts",
    "other_form_accounts",
}
ACCOUNT_RE = re.compile(r"^\d{2,3}(\.\d+)?$")


def load(form: str) -> list[dict[str, Any]]:
    """Load a form's compiled schedules."""
    return load_file(form)["schedules"]


def load_file(form: str) -> dict[str, Any]:
    """Load a form's compiled file, including its metadata."""
    path = pudl.PUDL_PACKAGE_DATA_PATH / f"ferc{form}" / "schedules.json"
    return json.loads(path.read_text(encoding="utf-8"))


def by_page(form: str) -> dict[str, dict[str, Any]]:
    """Map page to schedule for the schedules on the current form."""
    return {e["page"]: e for e in load(form) if e["final_report_year"] is None}


@pytest.mark.parametrize("form", FORMS)
def test_schedule_entries_have_expected_structure(form: str) -> None:
    """Every entry has exactly the documented keys and typed values."""
    entries = load(form)
    assert entries
    for e in entries:
        assert set(e) == KEYS, e.get("schedule")
        assert e["schedule"] is None or e["schedule"].strip()
        assert e["title"].strip(), f"ferc{form} {e['schedule']}: empty title"
        assert e["final_report_year"] is None or isinstance(e["final_report_year"], int)
        for field in TABLE_FIELDS:
            assert e[field] == sorted(set(e[field]))
        for a in e["ferc_accounts"]:
            assert ACCOUNT_RE.match(a), f"ferc{form} {e['schedule']}: bad account {a!r}"


@pytest.mark.parametrize("form", FORMS)
def test_schedules_are_unique(form: str) -> None:
    """A page has one current schedule, and may also have had one FERC dropped."""
    keys = [(e["page"], e["final_report_year"]) for e in load(form)]
    assert len(keys) == len(set(keys))
    names = [e["schedule"] for e in load(form) if e["final_report_year"] is None]
    names = [name for name in names if name is not None]
    assert len(names) == len(set(names))


@pytest.mark.parametrize("form", FORMS)
def test_schedules_metadata(form: str) -> None:
    """The file names the blank forms and raw data it was compiled from."""
    metadata = load_file(form)["metadata"]
    assert metadata["form"] == form
    assert metadata["format_version"] == FORMAT_VERSION
    # Fails if a new edition is added and the schedules aren't recompiled.
    paths = blank_forms(pudl.PUDL_ROOT_PATH, form)
    if form != "714":  # It cites no accounts, so its older editions aren't read.
        paths += older_blank_forms(pudl.PUDL_ROOT_PATH, form)
    assert metadata["blank_forms"] == [path.name for path in paths]
    formats = {"xbrl"} if form == "714" else {"dbf", "xbrl"}
    assert set(metadata["raw_data_dois"]) == formats
    for doi in metadata["raw_data_dois"].values():
        assert re.fullmatch(r"10\.5281/zenodo\.\d+", doi)


@pytest.mark.parametrize("form", ["1", "2", "6"])
def test_schedule_is_the_page_where_the_form_has_no_other_name(form: str) -> None:
    """Forms 1, 2 and 6 identify their schedules only by page."""
    assert all(e["schedule"] == e["page"] for e in load(form))


def test_retired_schedules_can_share_a_page_with_current_ones() -> None:
    """FERC dropped Form 1 schedules after 2001 and later reused pages 106 and 429."""
    retired = {e["page"]: e for e in load("1") if e["final_report_year"]}
    assert {e["final_report_year"] for e in retired.values()} == {2001}
    assert set(retired) & set(by_page("1")) == {"106", "429"}
    assert retired["429"]["dbf_tables"] == ["f1_electric"]
    assert by_page("1")["429"]["title"].startswith("Transactions with Associated")


@pytest.mark.parametrize("form", FORMS)
def test_descriptions_are_informative(form: str) -> None:
    """A description must say more than the title does."""
    for e in load(form):
        desc = e["description"].strip()
        assert desc, f"ferc{form} {e['schedule']}: empty description"
        assert desc.lower() != e["title"].lower()
        assert len(desc) >= 40, f"ferc{form} {e['schedule']}: description too short"


@pytest.mark.parametrize("form", FORMS)
def test_pudl_tables_are_defined(form: str) -> None:
    """Every PUDL table the index names is one PUDL publishes."""
    listed = {t for e in load(form) for t in e["pudl_tables"]}
    listed |= {t for e in load(form) for t in e["derived_pudl_tables"]}
    assert listed <= {resource.name for resource in PUDL_PACKAGE.resources}


# Assets that every detailed Form 1 table reads, whatever schedules its data is from:
# descriptions of the accounts and of how they add up.
SHARED_FERC1_ASSETS = re.compile(
    r"_core_ferc1_xbrl__(metadata|calculation_components)"
    r"|_out_ferc1__detailed_tags"
    r"|_core_ferc1__table_dimensions"
)


def schedules_upstream(table: str, direct: dict[str, set[str]]) -> set[str]:
    """Return the pages whose tables ``table`` is built from.

    Follows the asset graph up from ``table``, stopping at each table in ``direct``,
    which maps the tables that hold one schedule's data to its page.
    """
    graph = defs.resolve_asset_graph()
    pages: set[str] = set()
    seen: set[AssetKey] = set()
    todo = [AssetKey(table)]
    while todo:
        for key in graph.get(todo.pop()).parent_keys - seen:
            seen.add(key)
            name = key.path[-1]
            if name in direct:
                pages |= direct[name]
            elif not SHARED_FERC1_ASSETS.match(name):
                todo.append(key)
    return pages


@pytest.mark.parametrize("form", ["1", "714"])
def test_every_pudl_table_is_on_its_schedules(form: str) -> None:
    """Every PUDL table from the form is on the schedules its data comes from.

    ``derived_pudl_tables`` is written by hand in ``schedule_text.json``. If this fails,
    a table was added, removed, or is now built from other schedules: correct the lists
    there (or ``extra_pudl_tables``, for a table that holds one schedule's data) and
    recompile. ID mapping tables (``core_pudl__assn_*``) belong to no schedule.
    """
    direct: dict[str, set[str]] = {}
    derived: dict[str, set[str]] = {}
    for page, entry in by_page(form).items():
        for table in entry["pudl_tables"]:
            direct.setdefault(table, set()).add(page)
        for table in entry["derived_pudl_tables"]:
            derived.setdefault(table, set()).add(page)
    names = {
        resource.name
        for resource in PUDL_PACKAGE.resources
        if re.search(rf"ferc{form}(_|$)", resource.name)
        and not resource.name.startswith("core_pudl__assn_")
    }
    expected = {name: schedules_upstream(name, direct) for name in names - set(direct)}
    assert derived == expected


def test_form714_has_no_dbf_tables_and_links_pudl_tables() -> None:
    """Form 714 is XBRL-only in this index; PUDL tables derive from its schedules."""
    entries = {e["schedule"]: e for e in load("714")}
    assert all(not e["dbf_tables"] for e in entries.values())
    identification = entries["Part I - Schedule 1"]
    demand = entries["Part III - Schedule 2"]
    assert (identification["page"], demand["page"]) == ("1", "9a")
    assert "core_ferc714__respondent_id" in identification["pudl_tables"]
    assert "core_ferc714__hourly_planning_area_demand" in demand["pudl_tables"]


def test_form60_schedules_map_to_pages() -> None:
    """Form 60 has numerals and pages; Schedule I, the balance sheet, is page 101."""
    entries = by_page("60")
    assert {"1", "2", "101", "301", "303", "307", "308"} <= set(entries)
    assert entries["101"]["schedule"] == "I"
    assert entries["1"]["schedule"] is None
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
        (
            "Allowances (158.1, 158.2, 158.3, and 158.4)",
            {"158.1", "158.2", "158.3", "158.4"},
        ),
        ("(403,403.1,404,and 405)", {"403", "403.1", "404", "405"}),
        ("Fuel (120.1 thru 120.4, and 120.6)", {"120.1-120.4", "120.6"}),
        ("Accounts 101 Through 106 & 114", {"101-106", "114"}),
        ("Balance at end of year (1999)", set()),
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
        ("important_changes_during_the_quarter_year_108_1_duration", "108"),
        ("shipper_supplied_gas_for_the_current_quarter_521_m2_duration", "521"),
        ("investments_in_subsidiary_companies_account_123_1_224_instant", "224"),
    ],
)
def test_xbrl_schedule_key(table: str, expected: str) -> None:
    """XBRL table names map to schedule keys, including Form 2's irregular names."""
    assert xbrl_schedule_key(table, set()) == expected


def test_dbf_schedule_key() -> None:
    """A Form 1 or 2 table belongs to the page in its name, if there is such a page."""
    assert dbf_schedule_key("f2_204_gas_plant", {"204"}) == "204"
    assert dbf_schedule_key("f2_204_gas_plant", set()) is None
    assert dbf_schedule_key("f2_s0_sched_info", {"204"}) is None


def test_dbf_tables_by_schedule() -> None:
    """Tables are placed by name or by hand, and one table can be on two schedules."""
    text = {
        "202": {"extra_dbf_tables": ["f6_invest_affil"]},
        "204": {"extra_dbf_tables": ["f6_invest_affil"]},
    }
    dbf = {"f6_invest_affil", "f1_208_elc_dep", "f6_email"}
    assert dbf_tables_by_schedule(dbf, text, {"202", "204", "208"}) == {
        "202": {"f6_invest_affil"},
        "204": {"f6_invest_affil"},
        "208": {"f1_208_elc_dep"},
    }


def test_unplaced_tables() -> None:
    """Tables on no schedule are found, except those known to belong to none."""
    schedules = [{"xbrl_tables": ["plant_204_instant"], "dbf_tables": ["f1_plant"]}]
    names = {"plant_204_instant", "f1_plant", "f1_email", "f1_s0_checks"}
    assert unplaced_tables(names, schedules) == []
    names |= {"new_205_instant", "f1_new_table"}
    assert unplaced_tables(names, schedules) == ["f1_new_table", "new_205_instant"]


def test_pudl_tables_by_schedule() -> None:
    """Tables are placed by the number in their names, or by hand."""
    text = {"326": {"extra_pudl_tables": ["core_ferc1__codes_power_purchase_types"]}}
    tables = pudl_tables_by_schedule("ferc1", text, {"204", "326", "401a"})
    assert {
        "core_ferc1__yearly_plant_in_service_sched204",
        "out_ferc1__yearly_plant_in_service_sched204",
    } == tables["204"]
    assert "core_ferc1__codes_power_purchase_types" in tables["326"]
    # Page 401 is divided into 401a and 401b, and the tables are from 401a.
    assert "core_ferc1__yearly_energy_sources_sched401" in tables["401a"]


def toc_form(path: Path, pages: dict[str, str]) -> Path:
    """Write a minimal blank form with a List of Schedules."""
    rows = "".join(
        f'<tr class="schedule-row"><td class="description_items">'
        f'<div class="sub-value">Title {page}</div></td>'
        f'<td><a href="#p{page}">{page}</a></td></tr>'
        for page in pages
    )
    body = "".join(f'<div id="p{page}">{text}</div>' for page, text in pages.items())
    path.write_text(f"<html><body><table>{rows}</table>{body}</body></html>")
    return path


def test_read_pages_combines_annual_and_quarterly_forms(tmp_path: Path) -> None:
    """Quarterly pages are added, and shared pages keep the text of both forms."""
    annual = toc_form(tmp_path / "a.html", {"110": "Account 101", "204": "Account 106"})
    quarterly = toc_form(
        tmp_path / "q.html",
        {"110": "Account 114", "204": "Account 106", "208": "Account 108"},
    )
    pages = read_pages([annual, quarterly])
    assert extract_accounts(pages["110"]["text"]) == {"101", "114"}
    assert pages["204"]["text"] == "Account 106"
    assert pages["208"]["title"] == "Title 208"


def test_older_editions_only_add_accounts(tmp_path: Path) -> None:
    """Accounts are cumulative, but a page that only an older edition has is dropped."""
    forms = tmp_path / "docs/data_sources/ferc6"
    forms.mkdir(parents=True)
    toc_form(forms / "ferc6_blank_2025-07-31.html", {"110": "(348)", "215": "(351)"})
    toc_form(forms / "ferc6_blank_2026-04-01.html", {"110": "(387.1)"})
    toc_form(forms / "ferc6q_blank_2026-04-01.html", {"110": "(387.1)"})
    latest, older = blank_forms(tmp_path, "6"), older_blank_forms(tmp_path, "6")
    assert [path.name for path in latest] == [
        "ferc6_blank_2026-04-01.html",
        "ferc6q_blank_2026-04-01.html",
    ]
    assert [path.name for path in older] == ["ferc6_blank_2025-07-31.html"]
    pages, old_pages = read_pages(latest), [read_pages(older)]
    assert older_texts(old_pages, "110", pages) == ["(348)"]
    assert older_texts(old_pages, "215", pages) == []


def test_warn_missing_text(mocker) -> None:
    """A listed schedule with no page is reported, but the footnotes page is not."""
    warning = mocker.patch("pudl.metadata.ferc.schedules.logger.warning")
    pages = {
        "2": {"title": "List of Schedules", "text": ""},
        "204": {"title": "Plant", "text": "Report plant."},
        "404": {"title": "Renewable Plants", "text": ""},
        "450": {"title": "Footnote Data", "text": ""},
    }
    warn_missing_text("1", pages)
    warning.assert_called_once()
    assert "404 (Renewable Plants)" in warning.call_args.args[0]


def test_parse_toc_form_ignores_html_comments(tmp_path: Path) -> None:
    """Form 2 page 336 cites Account 404.2, and 402.2 only in a leftover comment."""
    body = "<!-- (Account 402.2) --><p>(Account 404.2)</p>"
    form = toc_form(tmp_path / "ferc2.html", {"336": body})
    assert parse_toc_form(form)[0]["text"] == "(Account 404.2)"


def test_parse_toc_form_labels_page_references(tmp_path: Path) -> None:
    """Form 60's balance sheet refers to page 103, which is not Account 103."""
    body = '<table><tr><td>101</td><td class="page-number">103</td></tr></table>'
    text = parse_toc_form(toc_form(tmp_path / "ferc60.html", {"101": body}))[0]["text"]
    assert text == "101 | Page 103"
    assert extract_cell_accounts(text, "101") == {"101"}


def test_parse_ferc714_form_reads_names_and_pages(tmp_path: Path) -> None:
    """A schedule split over pages 7a and 7b starts on 7a."""
    path = tmp_path / "ferc714.html"
    path.write_text(
        "<p>Part II - Schedule 6. System Lambda</p><p>Page</p><p>7a</p>"
        "<p>Part II - Schedule 6. Economic Dispatch</p><p>Page</p><p>7b</p>"
    )
    parsed = parse_ferc714_form(path)["02_6"]
    assert parsed["schedule"] == "Part II - Schedule 6"
    assert (parsed["page"], parsed["title"]) == ("7a", "System Lambda")


def test_raw_tables_come_from_the_parquet_descriptor(tmp_path: Path) -> None:
    """Empty tables have no Parquet file, but are still in the descriptor."""
    with pytest.raises(FileNotFoundError, match="ferc6_dbf.zip"):
        raw_tables(tmp_path, "ferc6", "dbf")
    (tmp_path / "ferc6_dbf").mkdir()
    descriptor = {"resources": [{"name": "f6_email"}, {"name": "f6_empty"}]}
    (tmp_path / "ferc6_dbf" / "datapackage.json").write_text(json.dumps(descriptor))
    assert raw_tables(tmp_path, "ferc6", "dbf") == {"f6_email", "f6_empty"}


def test_hand_placed_rejects_unknown_tables() -> None:
    """A table placed by hand must exist, so typos and renames are caught."""
    text = {"204": {"extra_dbf_tables": ["f1_plant_in_srvce"]}}
    with pytest.raises(ValueError, match="f1_plant_in_srvce"):
        hand_placed(text, "extra_dbf_tables", {"f1_plant"})


@pytest.mark.parametrize(
    ("form", "schedule", "table"),
    [
        ("1", "227", "f1_mtrl_spply"),
        ("1", "214", "f1_plant"),
        ("1", "324", "f1_324_elc_expns"),
        ("2", "309", "f2_309_gas_rev_and_deks"),
        ("2", "122.1", "notes_to_financial_statements_122_1_duration"),
        ("2", "522.1", "system_map_522_duration"),
    ],
)
def test_table_is_only_on_its_schedule(form: str, schedule: str, table: str) -> None:
    """Tables that were misplaced, are quarterly, or are misleadingly named."""
    found = [
        e["page"] for e in load(form) if table in e["dbf_tables"] + e["xbrl_tables"]
    ]
    assert found == [schedule]
