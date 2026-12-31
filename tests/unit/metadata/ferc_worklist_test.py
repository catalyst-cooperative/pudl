"""Tests for the list of FERC schedules whose hand-written text needs review.

Each test makes a small git repository with one FERC form in it, changes something in
the working tree, and checks which schedules are listed.
"""

import json
from pathlib import Path

import pytest
from click.testing import CliRunner

import pudl
from pudl.helpers import run_git
from pudl.metadata.ferc.worklist import (
    account_changes,
    build_worklist,
    checkout_base,
    describe_wording,
    edited_schedules,
    form_lines,
    text_key,
)
from pudl.scripts.ferc_schedule_worklist import main

PAGES = {"110": "Balance sheet", "204": "Plant in service", "232": "Other assets"}


def write_form(repo: Path, pages: dict[str, str], date: str, revision: str) -> None:
    """Write a minimal annual and quarterly blank Form 1."""
    rows = "".join(
        f'<tr class="schedule-row"><td class="description_items">'
        f'<div class="sub-value">Title {page}</div></td>'
        f'<td><a href="#p{page}">{page}</a></td></tr>'
        for page in pages
    )
    body = "".join(
        f'<div id="p{page}"><p>{text}</p><p>FERC FORM No. 1</p><p>({revision})</p>'
        f"<p>Page</p><p>{page}</p></div>"
        for page, text in pages.items()
    )
    form = f"<html><body><table>{rows}</table>{body}</body></html>"
    directory = repo / "docs/data_sources/ferc1"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"ferc1_blank_{date}.html").write_text(form)
    (directory / f"ferc3q_electric_blank_{date}.html").write_text("<html></html>")


def edit(repo: Path, kind: str, change) -> None:
    """Apply ``change`` to one of Form 1's JSON files."""
    path = repo / "src/pudl/package_data/ferc1" / f"{kind}.json"
    data = json.loads(path.read_text())
    change(data)
    path.write_text(json.dumps(data))


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """Make a repository whose ``main`` branch has a compiled Form 1."""
    data = tmp_path / "src/pudl/package_data/ferc1"
    data.mkdir(parents=True)
    schedules = [
        {
            "schedule": page,
            "page": page,
            "final_report_year": None,
            "xbrl_tables": [f"table_{page}_instant"],
            "dbf_tables": [],
            "ferc_accounts": ["182.3"] if page == "232" else [],
            "other_form_accounts": {},
        }
        for page in PAGES
    ]
    accounts = [{"account": "182.3", "description": "Other regulatory assets"}]
    text = {page: {"description": f"About {name}."} for page, name in PAGES.items()}
    (data / "schedules.json").write_text(json.dumps({"schedules": schedules}))
    (data / "accounts.json").write_text(json.dumps({"accounts": accounts}))
    (data / "schedule_text.json").write_text(json.dumps(text))
    write_form(tmp_path, PAGES, "2025-07-31", "REV. 12-05")
    identity = ["-c", "user.name=test", "-c", "user.email=test@example.com"]
    run_git(["init", "-q", "-b", "main"], cwd=tmp_path)
    run_git(["add", "."], cwd=tmp_path)
    run_git([*identity, "commit", "-q", "--no-gpg-sign", "-m", "base"], cwd=tmp_path)
    return tmp_path


def worklist(repo: Path) -> dict[str, list[str]]:
    """Return the reasons to review each Form 1 schedule."""
    with checkout_base("main", repo) as old:
        return {key: why for (_, key), why in build_worklist(old, repo, ("1",)).items()}


def test_nothing_to_review_when_only_the_edition_changes(repo: Path) -> None:
    """A new edition with the same text needs no edits."""
    assert worklist(repo) == {}
    write_form(repo, PAGES, "2028-07-31", "REV. 12-27")
    assert worklist(repo) == {}


def test_changes_to_the_blank_form(repo: Path) -> None:
    """Pages that are new, reworded or gone are listed, and no others."""
    pages = {"110": "Balance sheet", "204": "Plant and storage", "240": "New page"}
    write_form(repo, pages, "2028-07-31", "REV. 12-27")
    assert worklist(repo) == {
        "204": ["blank form text changed: 'in service' to 'and storage'"],
        "232": ["no longer in the blank form"],
        "240": ["had no description"],
    }


def test_changes_to_tables_and_accounts(repo: Path) -> None:
    """A schedule is listed if its raw tables or the accounts it cites have changed."""

    def add_table(data: dict) -> None:
        data["schedules"][0]["xbrl_tables"].append("new_110_instant")

    def rename_account(data: dict) -> None:
        data["accounts"][0]["description"] = "Regulatory assets"

    edit(repo, "schedules", add_table)
    edit(repo, "accounts", rename_account)
    assert worklist(repo) == {
        "110": ["xbrl_tables added: new_110_instant"],
        "232": [
            "account 182.3 (Form 1) renamed: 'Other regulatory assets' to "
            "'Regulatory assets'"
        ],
    }


def test_editing_text_does_not_put_it_on_the_worklist(repo: Path) -> None:
    """The list comes from the sources, so an edit cannot justify itself."""
    edit(repo, "schedule_text", lambda d: d["204"].update(description="Reworded."))
    assert worklist(repo) == {}
    with checkout_base("main", repo) as old:
        assert edited_schedules(old, repo, ("1",)) == {("1", "204")}


def test_check_command(repo: Path, mocker) -> None:
    """--check fails on a stray edit, unless it is allowed or its source changed."""
    mocker.patch.object(pudl, "PUDL_ROOT_PATH", repo)
    runner = CliRunner()
    assert runner.invoke(main, ["--check"]).exit_code == 0
    edit(repo, "schedule_text", lambda d: d["204"].update(description="Reworded."))
    result = runner.invoke(main, ["--check"])
    assert result.exit_code == 1
    assert "1:204" in result.output
    assert runner.invoke(main, ["--check", "--allow", "1:204"]).exit_code == 0
    write_form(repo, {**PAGES, "204": "Changed"}, "2028-07-31", "REV. 12-27")
    assert runner.invoke(main, ["--check"]).exit_code == 0
    assert "1:204 [edited] blank form text changed" in runner.invoke(main, []).output
    for which in ("1:204", "1", "all"):
        output = runner.invoke(main, ["--diff", which]).output
        assert "=== 1:204" in output
        assert "+changed" in output
    assert "1:110" not in output


def test_form_lines_ignores_what_changes_in_every_edition() -> None:
    """Headers, footers, bare numbers, element names and case are not compared."""
    old = "Cost of Plant | PlantInServiceAbstract | FERC FORM No. | (ED. 12-96) | Page | 204"
    new = (
        "Name of Respondent: | Date of Report: | 12.1 | Cost of plant. | 2020-01-01 | "
        "FERC FORM No. | (REV. 12-27) | Page | 205"
    )
    assert form_lines(old) == form_lines(new) == ["cost of plant"]


def test_describe_wording() -> None:
    """A few changed words are quoted, and longer changes are counted."""
    assert describe_wording(["regulatroy costs"] * 2, ["regulatory costs"] * 2) == (
        "blank form text changed: 'regulatroy' to 'regulatory'"
    )
    solar = [f"solar account number {n}" for n in "abcde"]
    assert describe_wording(["total"], ["total", *solar]) == (
        "blank form text changed: 5 lines added, 0 removed"
    )


def test_account_changes_shortens_long_lists() -> None:
    """Accounts are grouped by form and in order, and a long list is cut."""
    after = {("1", f"338.{n}") for n in range(1, 12)} | {("2", "870")}
    assert account_changes(set(), after) == [
        "Form 1 accounts added: 11, from 338.1 to 338.11",
        "Form 2 accounts added: 870",
    ]
    assert "338.9, 338.10" in account_changes(set(), after, in_full=True)[0]


@pytest.mark.parametrize(
    ("form", "schedule", "page", "final_report_year", "key"),
    [
        ("1", "204", "204", None, "204"),
        ("1", "429", "429", 2001, "429_retired"),
        ("60", "II", "103", None, "103"),
        ("714", "Part II - Schedule 1", "2", None, "02_1"),
        ("714", None, None, None, "01_0"),
    ],
)
def test_text_key(form, schedule, page, final_report_year, key) -> None:
    """Compiled records map back to their keys in ``schedule_text.json``."""
    record = {
        "schedule": schedule,
        "page": page,
        "final_report_year": final_report_year,
    }
    assert text_key(form, record) == key
