"""List the FERC schedules whose hand-written text needs review, and check the edits.

The titles and descriptions in ``package_data/fercN/schedule_text.json`` are written by a
person or an LLM, so rewriting them without a reason buries the real changes in noise.
A schedule is on the worklist only if something its text describes has changed since a
base commit:

* it had no description;
* the text of its page in the blank form is different, or the page has gone;
* it gained or lost raw tables or accounts, or an account it cites has a new title.

The list depends only on the base commit and the sources, not on the edits made to the
text. So the same list says what to edit beforehand and what may have been edited
afterwards.
"""

import difflib
import json
import re
import tarfile
import tempfile
from collections import defaultdict
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

from pudl.helpers import run_git
from pudl.metadata.ferc import ACCOUNT_FORMS, FERC_FORMS
from pudl.metadata.ferc.models import RETIRED
from pudl.metadata.ferc.schedules import (
    FOLDED_PAGES,
    blank_forms,
    parse_ferc714_form,
    parse_toc_form,
    roman_to_int,
)

PACKAGE_DATA = Path("src/pudl/package_data")
BLANK_FORMS = Path("docs/data_sources")
WRITTEN_FIELDS = ("title", "description")
"""Fields of ``schedule_text.json`` that are prose, and so must not change at random."""

Worklist = dict[tuple[str, str], list[str]]
"""Map of (form, key in ``schedule_text.json``) to the reasons to review its text."""


@contextmanager
def checkout_base(base: str, repo: Path) -> Generator[Path]:
    """Extract the FERC metadata and blank forms as of the commit ``base`` branched from.

    Yields a temporary directory laid out like the repository.
    """
    commit = run_git(["merge-base", base, "HEAD"], cwd=repo).strip()
    listed = run_git(
        ["ls-tree", "-r", "--name-only", commit, str(PACKAGE_DATA), str(BLANK_FORMS)],
        cwd=repo,
    ).splitlines()
    wanted = re.compile(
        rf"({PACKAGE_DATA}/ferc\d+/(accounts|schedules|schedule_text)\.json"
        rf"|{BLANK_FORMS}/ferc\d+/[^/]+\.html)"
    )
    paths = [path for path in listed if wanted.fullmatch(path)]
    with tempfile.TemporaryDirectory() as tmp:
        if paths:
            archive = Path(tmp) / "base.tar"
            run_git(["archive", "-o", str(archive), commit, "--", *paths], cwd=repo)
            with tarfile.open(archive) as tar:
                tar.extractall(tmp, filter="data")
        yield Path(tmp)


def load(repo: Path, form: str, kind: str) -> dict:
    """Load one of a form's JSON files, or an empty dict if there isn't one."""
    path = repo / PACKAGE_DATA / f"ferc{form}" / f"{kind}.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def form_text(repo: Path, form: str) -> dict[str, str]:
    """Map each key of ``schedule_text.json`` to its text in the current blank forms."""
    try:
        paths = blank_forms(repo, form)
    except FileNotFoundError:
        return {}
    text: dict[str, str] = defaultdict(str)
    for path in paths:
        if form == "714":
            for key, entry in parse_ferc714_form(path).items():
                text[key] += f" | {entry['title']} | {entry['text']}"
        else:
            for entry in parse_toc_form(path):
                page = FOLDED_PAGES.get(form, {}).get(entry["page"], entry["page"])
                text[page] += f" | {entry['title']} | {entry['text']}"
    text.pop("", None)
    return dict(text)


def form_lines(text: str) -> list[str]:
    """Split a page's text into lines to compare, without what changes in every edition.

    Drops page footers (``FERC FORM No. | (REV. 12-05) | Page | 204``), cells that hold
    only a date or an XBRL element name, punctuation and case.
    """
    footer = r"FERC FORM[^|]*\|\s*\([^|)]*\)(?:\s*\|\s*Page\s*\|\s*[\w.]+)?"
    text = re.sub(footer, " ", text, flags=re.IGNORECASE)
    lines = []
    for cell in text.split("|"):
        element = r"[A-Z][a-z]+(?:[A-Z][a-z0-9]*){2,}"
        if re.fullmatch(rf"\s*(?:{element}|\d{{4}}-\d\d-\d\d)\s*", cell):
            continue
        if line := " ".join(re.findall(r"[a-z0-9.]+", cell.lower())).strip(" ."):
            lines.append(line)
    return lines


def text_key(form: str, record: dict) -> str:
    """Return the ``schedule_text.json`` key of a record in ``schedules.json``."""
    if form == "714":
        match = re.match(r"Part (\w+) - Schedule (\d+)", record["schedule"] or "")
        return f"{roman_to_int(match[1]):02d}_{match[2]}" if match else "01_0"
    return record["page"] + (RETIRED if record["final_report_year"] else "")


def compiled(repo: Path, form: str) -> dict[str, dict]:
    """Return a form's compiled schedules by ``schedule_text.json`` key."""
    records = load(repo, form, "schedules").get("schedules", [])
    return {text_key(form, record): record for record in records}


def cited_accounts(form: str, record: dict) -> set[tuple[str, str]]:
    """Return the (form, account) pairs a schedule cites."""
    own = {(form, account) for account in record["ferc_accounts"]}
    return own | {
        (other, account)
        for other, accounts in record["other_form_accounts"].items()
        for account in accounts
    }


def account_titles(repo: Path) -> dict[tuple[str, str], str | None]:
    """Return the title of every (form, account) pair."""
    return {
        (form, record["account"]): record["description"]
        for form in ACCOUNT_FORMS
        for record in load(repo, form, "accounts").get("accounts", [])
    }


def _changes(label: str, old: set[str], new: set[str]) -> list[str]:
    """Describe what was added to and removed from a set."""
    return [
        f"{label} {verb}: {', '.join(sorted(items))}"
        for verb, items in (("added", new - old), ("removed", old - new))
        if items
    ]


def source_changes(
    form: str,
    old: dict,
    new: dict,
    old_titles: dict[tuple[str, str], str | None],
    new_titles: dict[tuple[str, str], str | None],
) -> list[str]:
    """Describe how a compiled schedule's raw tables and accounts have changed."""
    reasons = []
    for field in ("xbrl_tables", "dbf_tables"):
        reasons += _changes(field, set(old[field]), set(new[field]))
    before, after = cited_accounts(form, old), cited_accounts(form, new)
    reasons += _changes(
        "accounts",
        {f"{account} (Form {other})" for other, account in before},
        {f"{account} (Form {other})" for other, account in after},
    )
    reasons += [
        f"account {account} (Form {other}) renamed: {old_titles.get((other, account))!r}"
        f" to {new_titles.get((other, account))!r}"
        for other, account in sorted(before & after)
        if old_titles.get((other, account)) != new_titles.get((other, account))
    ]
    return reasons


def build_worklist(
    old: Path, new: Path, forms: tuple[str, ...] = FERC_FORMS
) -> Worklist:
    """List the schedules whose text needs review, comparing two repository trees."""
    worklist: Worklist = {}
    old_titles, new_titles = account_titles(old), account_titles(new)
    for form in forms:
        old_text, new_text = (
            load(old, form, "schedule_text"),
            load(new, form, "schedule_text"),
        )
        old_schedules, new_schedules = compiled(old, form), compiled(new, form)
        old_form, new_form = form_text(old, form), form_text(new, form)
        keys = set(old_text) | set(new_text) | set(new_schedules) | set(new_form)
        for key in sorted(keys):
            if not old_text.get(key, {}).get("description"):
                worklist[form, key] = ["had no description"]
                continue
            reasons = []
            if key in old_form and key not in new_form:
                reasons.append("no longer in the blank form")
            elif form_lines(old_form.get(key, "")) != form_lines(new_form.get(key, "")):
                reasons.append("blank form text changed")
            if key in old_schedules and key in new_schedules:
                reasons += source_changes(
                    form,
                    old_schedules[key],
                    new_schedules[key],
                    old_titles,
                    new_titles,
                )
            if reasons:
                worklist[form, key] = reasons
    return worklist


def form_diff(old: Path, new: Path, form: str, key: str) -> str:
    """Return a unified diff of a schedule's text in the two trees' blank forms."""
    before, after = (
        form_lines(form_text(tree, form).get(key, "")) for tree in (old, new)
    )
    return "\n".join(
        difflib.unified_diff(before, after, "old form", "new form", lineterm="", n=1)
    )


def edited_schedules(
    old: Path, new: Path, forms: tuple[str, ...] = FERC_FORMS
) -> set[tuple[str, str]]:
    """Return the schedules whose title or description differs between two trees."""
    edited = set()
    for form in forms:
        before, after = (load(tree, form, "schedule_text") for tree in (old, new))
        for key in set(before) | set(after):
            if any(
                before.get(key, {}).get(field) != after.get(key, {}).get(field)
                for field in WRITTEN_FIELDS
            ):
                edited.add((form, key))
    return edited
