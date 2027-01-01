"""List the FERC schedules whose hand-written text needs review, and check the edits.

The titles and descriptions in `package_data/fercN/schedule_text.json` are written by a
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
from pudl.metadata.ferc.accounts import account_sort_key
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
"""Fields of `schedule_text.json` that are prose, and so must not change at random."""
HEADER_CELLS = {
    "name of respondent",
    "this report is",
    "an original",
    "a resubmission",
    "date of report",
    "year period of report",
    "end of",
    "resubmission date mo da yr",
}
"""Cells of the header on every page, as [`form_lines`][pudl.metadata.ferc.worklist.form_lines] returns them."""
MAX_LISTED = 8
"""The longest list of accounts, or change of wording in words, to print in full."""

Worklist = dict[tuple[str, str], list[str]]
"""Map of (form, key in `schedule_text.json`) to the reasons to review its text."""


@contextmanager
def checkout_base(base: str, repo: Path) -> Generator[Path]:
    """Extract the FERC metadata and blank forms as of the commit `base` branched from.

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
    """Map each key of `schedule_text.json` to its text in the current blank forms."""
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

    Drops the page header and footer (`FERC FORM No. | (REV. 12-05) | Page | 204`),
    cells that hold only a number, a date or an XBRL element name, punctuation and case.
    Accounts in cells of their own are compared separately, after they are compiled.
    """
    footer = r"FERC FORM[^|]*\|\s*\([^|)]*\)(?:\s*\|\s*Page\s*\|\s*[\w.]+)?"
    text = re.sub(footer, " ", text, flags=re.IGNORECASE)
    lines = []
    for cell in text.split("|"):
        element = r"[A-Z][a-z]+(?:[A-Z][a-z0-9]*){2,}"
        if re.fullmatch(rf"\s*(?:{element}|\d{{4}}-\d\d-\d\d)\s*", cell):
            continue
        line = " ".join(re.findall(r"[a-z0-9.]+", cell.lower())).strip(" .")
        if line and line not in HEADER_CELLS and not re.fullmatch(r"[\d. ]+", line):
            lines.append(line)
    return lines


def text_key(form: str, record: dict) -> str:
    """Return the `schedule_text.json` key of a record in `schedules.json`."""
    if form == "714":
        match = re.match(r"Part (\w+) - Schedule (\d+)", record["schedule"] or "")
        return f"{roman_to_int(match[1]):02d}_{match[2]}" if match else "01_0"
    return record["page"] + (RETIRED if record["final_report_year"] else "")


def compiled(repo: Path, form: str) -> dict[str, dict]:
    """Return a form's compiled schedules by `schedule_text.json` key."""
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


def describe_wording(before: list[str], after: list[str]) -> str:
    """Say how a page's text has changed, quoting the words if there are only a few.

    Most changes to a form are spelling corrections. Quoting them lets a reviewer
    dismiss them from the worklist, and leaves the decision to the reviewer: a program
    can't tell a typo from a change of "interstate" to "intrastate".
    """
    old, new = " ".join(before).split(), " ".join(after).split()
    quoted: dict[str, None] = {}  # in order, without repeats
    count = 0
    matcher = difflib.SequenceMatcher(None, old, new, autojunk=False)
    for tag, i, j, k, m in matcher.get_opcodes():
        if tag == "equal":
            continue
        count += max(j - i, m - k)
        if count > MAX_LISTED:
            break
        was, now = " ".join(old[i:j]), " ".join(new[k:m])
        if was and now:
            quoted[f"'{was}' to '{now}'"] = None
        else:
            quoted[f"added '{now}'" if now else f"removed '{was}'"] = None
    else:
        return f"blank form text changed: {', '.join(quoted) or 'only line breaks'}"
    diff = [line[0] for line in difflib.ndiff(before, after)]
    return (
        f"blank form text changed: {diff.count('+')} lines added, "
        f"{diff.count('-')} removed"
    )


def _changes(label: str, old: set[str], new: set[str]) -> list[str]:
    """Describe what was added to and removed from a set."""
    return [
        f"{label} {verb}: {', '.join(sorted(items))}"
        for verb, items in (("added", new - old), ("removed", old - new))
        if items
    ]


def account_changes(
    before: set[tuple[str, str]], after: set[tuple[str, str]], in_full: bool = False
) -> list[str]:
    """Describe the accounts a schedule gained and lost, by the form that defines them.

    A long list is cut to its first and last accounts, unless `in_full` is set.
    """
    changes = []
    for verb, pairs in (("added", after - before), ("removed", before - after)):
        for form in sorted({form for form, _ in pairs}, key=int):
            accounts = sorted(
                (account for other, account in pairs if other == form),
                key=account_sort_key,
            )
            names = ", ".join(accounts)
            if len(accounts) > MAX_LISTED and not in_full:
                names = f"{len(accounts)}, from {accounts[0]} to {accounts[-1]}"
            changes.append(f"Form {form} accounts {verb}: {names}")
    return changes


def source_changes(
    form: str,
    old: dict,
    new: dict,
    old_titles: dict[tuple[str, str], str | None],
    new_titles: dict[tuple[str, str], str | None],
    in_full: bool = False,
) -> list[str]:
    """Describe how a compiled schedule's raw tables and accounts have changed."""
    reasons = []
    for field in ("xbrl_tables", "dbf_tables"):
        reasons += _changes(field, set(old[field]), set(new[field]))
    before, after = cited_accounts(form, old), cited_accounts(form, new)
    reasons += account_changes(before, after, in_full)
    reasons += [
        f"account {account} (Form {other}) renamed: {old_titles.get((other, account))!r}"
        f" to {new_titles.get((other, account))!r}"
        for other, account in sorted(before & after)
        if old_titles.get((other, account)) != new_titles.get((other, account))
    ]
    return reasons


def build_worklist(
    old: Path,
    new: Path,
    forms: tuple[str, ...] = FERC_FORMS,
    in_full: bool = False,
) -> Worklist:
    """List the schedules whose text needs review, comparing two repository trees.

    `in_full` gives every account a schedule gained or lost, however many there are.
    """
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
            before, after = (
                form_lines(text.get(key, "")) for text in (old_form, new_form)
            )
            if key in old_form and key not in new_form:
                reasons.append("no longer in the blank form")
            elif key in new_form and key not in old_form:
                reasons.append("new in the blank form's list of schedules")
            elif before != after:
                reasons.append(describe_wording(before, after))
            if key in old_schedules and key in new_schedules:
                reasons += source_changes(
                    form,
                    old_schedules[key],
                    new_schedules[key],
                    old_titles,
                    new_titles,
                    in_full,
                )
            if reasons:
                worklist[form, key] = reasons
    return worklist


def form_diffs(old: Path, new: Path, form: str, keys: list[str]) -> dict[str, str]:
    """Return a unified diff of each schedule's text in the two trees' blank forms."""
    before, after = form_text(old, form), form_text(new, form)
    return {
        key: "\n".join(
            difflib.unified_diff(
                form_lines(before.get(key, "")),
                form_lines(after.get(key, "")),
                "old form",
                "new form",
                lineterm="",
                n=1,
            )
        )
        for key in keys
    }


def describe_diffs(old: Path, new: Path, which: str, worklist: Worklist) -> str:
    """Give the reasons and the diff for each schedule that `which` selects.

    `which` is a schedule (`1:204`), a form (`1`) or `all`. The last two select
    only schedules on the worklist.
    """
    form, _, key = which.partition(":")
    selected = [(form, key)]
    if not key:
        selected = [name for name in worklist if form in ("all", name[0])]
    lines = []
    for form in dict.fromkeys(form for form, _ in selected):
        keys = [key for other, key in selected if other == form]
        for key, diff in form_diffs(old, new, form, keys).items():
            lines.append(f"=== {form}:{key}")
            reasons = worklist.get((form, key), ["not on the worklist"])
            lines += [f"* {reason}" for reason in reasons]
            lines.append(diff)
    return "\n".join(lines)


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
