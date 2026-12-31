"""Compile ``schedules.json`` for FERC Forms 1, 2, 6, 60, and 714.

For each schedule of a FERC form, relate the schedule to the XBRL-derived tables,
DBF-derived tables, PUDL tables, and FERC accounts that can be traced to a source (the
blank form, the datapackage descriptors, or a table name).
Tables and accounts that cannot be traced to a source are omitted.

FERC's regulations prescribe the forms but don't define their schedules, so the blank
forms are the authority on what each one is called.
``schedule`` is the form's own name for it and ``page`` is the page it starts on.
Forms 1, 2 and 6 have no names other than page numbers, so there the two are the same.
A schedule FERC has dropped has a ``final_report_year``; its page number may since have
been reused.

Inputs:

* Blank form HTML: ``docs/data_sources/fercN/fercN_blank_<date>.html``, and the
  quarterly forms: 3-Q for Forms 1 and 2, and 6-Q for Form 6. The latest edition of each
  says what schedules there are. Older editions only add the accounts they cite, so
  that a schedule's list covers every year of data and not just the current form.
* Descriptors of the raw Parquet tables, for their names:
  ``$PUDL_OUTPUT/fercN_{xbrl,dbf}/datapackage.json``.
* ``$PUDL_OUTPUT/fercN_{xbrl,dbf}_datapackage.json``, for the DOI of the raw data, which
  PUDL records nowhere else.
* PUDL's own table metadata, for the names of the PUDL tables.
* Hand-written titles and descriptions: ``package_data/fercN/schedule_text.json``.
* ``package_data/fercN/accounts.json`` for Forms 1, 2, 6, and 60, the charts of
  accounts (compile them first with ``compile_ferc_accounts``).
  Every account reference found in a schedule is classified against them: it goes in
  ``ferc_accounts`` if it is in the form's own chart and in ``other_form_accounts``
  (keyed by form) if it is in another form's chart.
  Ranges are resolved to the chart accounts they contain, and a sub-account (117.1)
  belongs to its parent (117).
  References no chart confirms are left out and listed in
  ``package_data/fercN/unconfirmed_accounts.json``.

The previously compiled files are never an input: the output depends only on the sources
above, so stale content cannot survive a recompile.
In ``schedule_text.json``, ``extra_dbf_tables`` and ``extra_xbrl_tables`` place tables
whose names do not say which schedule they belong to, ``extra_accounts`` adds references
the form text does not cite, ``extra_pudl_tables`` adds PUDL tables whose names have no
schedule number, ``derived_pudl_tables`` lists PUDL tables that combine the schedule with
others, ``exclude_accounts`` (account -> reason) removes one, and
``other_form_accounts`` (form -> accounts) assigns references to another form's chart.
"""

import json
import re
from collections import defaultdict
from pathlib import Path

from bs4 import BeautifulSoup, Comment, NavigableString, Tag

import pudl
from pudl.metadata.classes import PUDL_PACKAGE
from pudl.metadata.ferc import FORMAT_VERSION
from pudl.metadata.ferc.accounts import account_sort_key
from pudl.metadata.ferc.models import (
    RETIRED,
    SchedulesFile,
    ScheduleTextFile,
    write_compiled,
)
from pudl.workspace.setup import PudlPaths

logger = pudl.logging_helpers.get_logger(__name__)

ROMAN = {"i": 1, "v": 5, "x": 10, "l": 50, "c": 100}

# Identification and List of Schedules pages: their text lists every other schedule, so
# account references there do not belong to the page itself.
FRONT_PAGES = {"1", "2"}

# Form 60 schedule pages that precede the numbered schedules.
FERC60_FRONT = {
    "1": "Identification and Corporate Officer Certification",
    "2": "List of Schedules and Accounts",
}


def clean(s: str) -> str:
    """Collapse whitespace."""
    return re.sub(r"\s+", " ", s).strip()


def roman_to_int(s: str) -> int:
    """Convert a roman numeral (I..XXXIX) to an int."""
    total = 0
    vals = [ROMAN[c] for c in s.lower()]
    for i, v in enumerate(vals):
        total += -v if i + 1 < len(vals) and v < vals[i + 1] else v
    return total


# --- Blank form parsing ------------------------------------------------------


def latest_blank_form(pudl_repo: Path, form: str, stem: str | None = None) -> Path:
    """Return the most recent HTML blank form for ``form`` (e.g. "ferc1").

    ``stem`` is the start of the file name, if it is not ``<form>_blank``.
    """
    return blank_form_editions(pudl_repo, form, stem)[0]


def blank_form_editions(
    pudl_repo: Path, form: str, stem: str | None = None
) -> list[Path]:
    """Return every HTML edition of a blank form, latest first.

    Takes the same arguments as :func:`latest_blank_form`.
    """
    stem = stem or f"{form}_blank"
    files = sorted((pudl_repo / "docs/data_sources" / form).glob(f"{stem}_*.html"))
    if not files:
        raise FileNotFoundError(f"No HTML blank form for {stem}")
    return files[::-1]


def normalize_page(page: str) -> str:
    """Strip leading zeros from a page reference: ``001`` -> ``1``, ``230a`` unchanged."""
    m = re.match(r"^(\d+)(\.\d+)?([a-z])?$", page)
    return str(int(m.group(1))) + (m.group(2) or "") + (m.group(3) or "") if m else page


def parse_toc_form(path: Path) -> list[dict]:  # noqa: C901
    """Slice a blank form into per-schedule text using its List of Schedules links.

    Returns a list of dicts with keys line, page, title, anchor, text.
    """
    soup = BeautifulSoup(
        path.read_text(encoding="utf-8", errors="replace"), "html.parser"
    )
    toc = []
    for tr in soup.find_all("tr", class_="schedule-row"):
        a = tr.find("a", href=re.compile("^#"))
        if not a:
            continue
        dd = tr.find("div", class_="sch-title") or tr.find(
            "td", class_="description_items"
        )
        ln = tr.find("td", class_="line-number")
        divs = dd.find_all("div", class_="sub-value") if dd else []
        toc.append(
            {
                "anchor": str(a["href"])[1:],
                "page": normalize_page(clean(a.get_text())),
                "line": clean(ln.get_text()) if ln else "",
                "title": clean(divs[-1].get_text(" ")) if divs else "",
            }
        )
    marks = {}
    for t in toc:
        el = soup.find(id=t["anchor"]) or soup.select_one(f'[name="{t["anchor"]}"]')
        if el is not None:
            marks[id(el)] = t["anchor"]
    buf: dict[str, list[str]] = defaultdict(list)
    cur = None
    for node in soup.body.descendants if soup.body else soup.descendants:
        if isinstance(node, Tag) and id(node) in marks:
            cur = marks[id(node)]
        elif isinstance(node, NavigableString) and cur is not None:
            # The forms have old wording and unused template code in HTML comments.
            if isinstance(node, Comment):
                continue
            if node.parent is not None and node.parent.name in ("script", "style"):
                continue
            txt = clean(str(node))
            # Label references to other pages, so they are not read as accounts.
            if txt[:1].isdigit() and node.find_parent("td", class_="page-number"):
                txt = f"Page {txt}"
            if txt:
                buf[cur].append(txt)
    for t in toc:
        t["text"] = " | ".join(buf.get(t["anchor"], []))
    return toc


def parse_ferc714_form(path: Path) -> dict[str, dict]:
    """Slice the Form 714 blank form by its "Part N - Schedule M." headings.

    Returns {"02_1": {"schedule": "Part II - Schedule 1", "page": "2", "title": ...,
    "text": ...}, ...} keyed like the XBRL table suffix.
    """
    soup = BeautifulSoup(
        path.read_text(encoding="utf-8", errors="replace"), "html.parser"
    )
    text = re.sub(r"[ \t]*\n[ \t]*", "\n", soup.get_text("\n"))
    heads = list(
        re.finditer(r"^Part (I{1,3}) - Schedule (\d+)\.\s*(.+)$", text, re.MULTILINE)
    )
    out: dict[str, dict] = {}
    for i, m in enumerate(heads):
        end = heads[i + 1].start() if i + 1 < len(heads) else len(text)
        key = f"{roman_to_int(m.group(1)):02d}_{m.group(2)}"
        body = clean(text[m.end() : end].replace("\n", " | "))
        if key in out:  # e.g. the second "Schedule 6" heading
            out[key]["text"] += " | " + m.group(3) + " | " + body
        else:
            page = re.search(r"\bPage[ |]+(\d+[a-z]?)\b", body)
            out[key] = {
                "schedule": f"Part {m.group(1)} - Schedule {m.group(2)}",
                "page": page.group(1) if page else None,
                "title": m.group(3).strip(),
                "text": body,
            }
    return out


# --- Account extraction ------------------------------------------------------


def range_token(lo: str, hi: str) -> str:
    """Return ``"lo-hi"`` for an ascending range, else the two endpoints' ``lo``.

    Ranges are kept as written; ``resolve_refs`` expands them against a chart so that
    numbers the chart does not have (a gap in 480-495) are never invented.
    """
    return f"{lo}-{hi}" if account_sort_key(lo) < account_sort_key(hi) else lo


def read_account_list(text: str, number: str) -> set[str]:
    """Read the accounts and ranges in a list such as ``"101 thru 106, and 114"``.

    Args:
        text: A list of account numbers.
        number: Regular expression for one account number.
    """
    toks = re.findall(rf"(?i){number}|through|thru|to|-", text)
    out: set[str] = set()
    i = 0
    while i < len(toks):
        if toks[i][0].isdigit():
            if (
                i + 2 < len(toks)
                and not toks[i + 1][0].isdigit()
                and toks[i + 2][0].isdigit()
            ):
                out.add(range_token(toks[i], toks[i + 2]))
                i += 3
                continue
            out.add(toks[i])
        i += 1
    return out


def extract_accounts(text: str, min_digits: int = 3) -> set[str]:
    """Extract FERC account references from schedule text.

    Ranges (``Accounts 101-106``) come back as ``"101-106"`` tokens, not as every number
    in between.

    Handles "Account 182.3", "Accounts 101-106", "Account Nos. 540 and 541",
    "accounts 500, 510, and 520", and parenthetical line labels such as "(801.5)" and
    "(120.1 thru 120.4, and 120.6)".
    """
    out: set[str] = set()
    t = text.replace("–", "-").replace("—", "-")
    separators = r"(?:[\s,&-]|\band\b|\bor\b|\bthrough\b|\bthru\b|\bto\b)+"
    num = rf"\d{{{min_digits},3}}(?:\.\d+)?"
    pat = (
        r"(?i)\b(?:accounts?|accts?\.?|acc\.)(?:\s+nos?\.?)?\s*"
        rf"((?:\(?{num}\)?(?:{separators})?)+)"
    )
    for m in re.finditer(pat, t):
        out |= read_account_list(m.group(1), num)
    # Parenthetical line labels: "(801.5)", "(101-106, 114)", "(120.1-120.6)".
    item = r"\d{3}(?:\.\d+)?"
    for m in re.finditer(rf"(?i)\(({item}(?:{separators}{item})*)\)", t):
        out |= read_account_list(m.group(1), item)
    return out


CELL_RE = re.compile(r"^\(?(\d{3}(?:\.\d+)?)(?:\s*-\s*(\d{3}(?:\.\d+)?))?\)?$")

# Form 60 lists account numbers in standalone table cells ("Account Number" columns).
# Three-digit cells are accepted as accounts; the few collisions with page and line
# numbers (reviewed by hand) are excluded here.
FERC60_CELL_EXCLUDE = {"105": {"105"}}
FERC60_CELL_MIN = {"303": 400}  # line numbers 101-136 collide with account numbers


def extract_cell_accounts(text: str, page: str) -> set[str]:
    """Return accounts that appear as standalone cells (e.g. ``403-403.1``)."""
    text = re.sub(r"\|\s*Page\s*\|\s*\d+[a-z]?\s*$", "", text)
    out: set[str] = set()
    prev = ""
    for cell in text.split(" | "):
        after_page_label, prev = prev == "Page", cell.strip()
        m = CELL_RE.match(prev.replace("–", "-"))
        if not m or after_page_label:  # skip "Page | 103" style cross-references
            continue
        a, b = m.group(1), m.group(2)
        out.add(range_token(a, b) if b else a)
    floor = FERC60_CELL_MIN.get(page, 0)
    return {
        a
        for a in out
        if account_sort_key(a)[0] >= floor
        and a not in FERC60_CELL_EXCLUDE.get(page, set())
    }


# --- Resolving references against the charts of accounts ---------------------

FORM_ORDER = ["1", "2", "6", "60"]
# Charts a form can cite besides its own: Forms 1 and 2 carry lines for the other
# service, and Form 60 (18 CFR 367.5000 and 367.8000) uses Part 101 and Part 201
# accounts.  Form 6 cites only its own chart.
CITES = {"1": ["2"], "2": ["1"], "6": [], "60": ["1", "2"]}
RANGE_RE = re.compile(r"\d+(?:\.\d+)?-\d+(?:\.\d+)?")


class Chart:
    """One form's chart of accounts, read from ``fercN/accounts.json``."""

    def __init__(self, records: list[dict]) -> None:
        """Index the accounts, ranges, and parents in ``records``."""
        self.accounts = {r["account"] for r in records}
        # Form 60 records such as "500-598" mean "use another form's accounts".
        self.uses = {
            r["account"]: r["uses_form"] for r in records if r.get("uses_form")
        }
        self.concrete = [
            r["account"] for r in records if not r["implied"] and not r.get("uses_form")
        ]

    def members(self, token: str) -> list[str]:
        """Return the chart's accounts inside range ``token`` (sub-accounts included)."""
        lo, hi = token.split("-")
        lo_key = account_sort_key(lo)
        # An end with no sub-account includes all of its sub-accounts.
        hi_key = account_sort_key(hi) if "." in hi else (int(hi) + 1,)
        return [a for a in self.concrete if lo_key <= account_sort_key(a) <= hi_key]


def schedule_accounts(
    form: str, schedule: str, tokens: set[str], new_text: dict, charts: dict[str, Chart]
) -> tuple[list[str], dict[str, list[str]], list[str]]:
    """Combine the references found in a schedule with its hand-written overrides.

    ``extra_accounts`` adds references the form text does not cite, ``exclude_accounts``
    (account -> reason) removes them, and ``other_form_accounts`` (form -> accounts)
    assigns references to another form's chart when the text alone cannot tell.
    Returns ``(own, other_form, unconfirmed)``, where ``unconfirmed`` holds the
    references that resolve in no chart.
    """
    excluded = set(new_text.get("exclude_accounts", {}))
    forced = {g: set(v) for g, v in new_text.get("other_form_accounts", {}).items()}
    tokens = (tokens | set(new_text.get("extra_accounts", []))) - excluded
    for accounts in forced.values():
        tokens -= accounts
    own, other, unconfirmed = resolve_refs(tokens, form, charts)
    merged = {g: set(v) for g, v in other.items()}
    for g, accounts in forced.items():
        missing = accounts - charts[g].accounts
        if missing:
            raise ValueError(
                f"Form {form} schedule {schedule}: {sorted(missing)} not in Form {g}"
            )
        merged.setdefault(g, set()).update(accounts)
    return (
        [a for a in own if a not in excluded],
        {
            g: sorted(v - excluded, key=account_sort_key)
            for g, v in sorted(merged.items())
            if v - excluded
        },
        unconfirmed,
    )


def load_charts(accounts_dir: Path) -> dict[str, Chart]:
    """Load the four account files; they must be compiled before the schedules."""
    charts = {}
    for form in FORM_ORDER:
        path = accounts_dir / f"ferc{form}" / "accounts.json"
        if not path.exists():
            raise FileNotFoundError(
                f"{path} is missing; run compile_ferc_accounts 1 2 6 60 first"
            )
        charts[form] = Chart(json.loads(path.read_text(encoding="utf-8"))["accounts"])
    return charts


def resolve_refs(
    tokens: set[str], form: str, charts: dict[str, Chart]
) -> tuple[list[str], dict[str, list[str]], list[str]]:
    """Classify account references as this form's, another form's, or unconfirmed.

    A single account resolves in the form's own chart first, otherwise in every chart the
    form can cite (``CITES``) that has it.
    A range resolves to the chart accounts inside it (``489`` covers ``489.1``-``489.4``;
    numbers the chart lacks are not invented), in the form's own chart or, if that has
    none, in the first other chart that does.
    A Form 60 range record (``500-598``) is kept as written and its members in the form
    it points to are added to that form's list.
    Returns ``(own, other_form, unconfirmed)``.
    """
    own: set[str] = set()
    other: dict[str, set[str]] = defaultdict(set)
    unconfirmed: set[str] = set()
    chart = charts[form]
    others = CITES[form]
    for tok in tokens:
        if tok in chart.accounts:
            own.add(tok)
            if tok in chart.uses:
                other[chart.uses[tok]].update(charts[chart.uses[tok]].members(tok))
        elif RANGE_RE.fullmatch(tok):
            if members := chart.members(tok):
                own.update(members)
            else:
                for g in others:
                    if members := charts[g].members(tok):
                        other[g].update(members)
                        break
                else:
                    unconfirmed.add(tok)
        else:
            found = [g for g in others if tok in charts[g].accounts]
            for g in found:
                other[g].add(tok)
            if not found:
                unconfirmed.add(tok)
    return (
        sorted(own, key=account_sort_key),
        {g: sorted(v, key=account_sort_key) for g, v in sorted(other.items())},
        sorted(unconfirmed, key=account_sort_key),
    )


# --- Tables ------------------------------------------------------------------


def raw_tables(output: Path, form: str, data_format: str) -> set[str]:
    """Return the names of a form's raw tables from their Parquet datapackage.

    The descriptor also lists tables that are empty, which have no Parquet file.
    """
    path = output / f"{form}_{data_format}" / "datapackage.json"
    if not path.exists():
        raise FileNotFoundError(
            f"{path} does not exist. PUDL writes it when it extracts the raw FERC data, "
            "but not when it reuses a nightly build. It is also in "
            f"{form}_{data_format}.zip in the published nightly outputs."
        )
    descriptor = json.loads(path.read_text(encoding="utf-8"))
    return {resource["name"] for resource in descriptor["resources"]}


def xbrl_schedule_key(name: str, known: set[str]) -> str | None:
    """Return the schedule key for an XBRL table name (Forms 1, 2, 6).

    The schedule number is the trailing number before ``_duration``/``_instant``
    (ignoring Form 2's monthly ``_m1``..``_m3`` suffixes), optionally followed by a
    letter (``401a``, ``600a``, ``230b``).
    Keys with a letter suffix are used only if the schedule already exists as such,
    or no plain-number schedule exists.
    Tables whose names mislead are placed by ``extra_xbrl_tables`` in the text file.
    """
    base = re.sub(r"_(?:duration|instant)$", "", name)
    base = re.sub(r"_m[123]$", "", base)
    m = re.search(r"_(\d+)([a-z]?)$", base)
    if not m:
        return None
    if m.group(1) == "1" and re.search(r"_\d+_1$", base):  # compound ``_N_1``
        m = re.search(r"_(\d+)_1$", base)
        assert m is not None
        return str(int(m.group(1)))
    num, letter = str(int(m.group(1))), m.group(2)
    if letter and num + letter in known:
        return num + letter
    if num in known:
        return num
    return num + letter


def pudl_tables_by_schedule(
    form: str, text: dict[str, dict], known: set[str]
) -> dict[str, set[str]]:
    """Map schedule -> PUDL tables that hold its data, by ``_schedNNN`` name or by hand."""
    names = {r.name for r in PUDL_PACKAGE.resources}
    by_schedule: dict[str, set[str]] = defaultdict(set)
    for name in names:
        if m := re.match(rf"(?:core|out)_{form}__.*_sched(\d+[a-z]?)$", name):
            # ``..._sched401`` tables belong to page 401a when 401 itself is not a page.
            num = m.group(1)
            key = num if num in known or num + "a" not in known else num + "a"
            by_schedule[key].add(name)
    for key, tables in hand_placed(text, "extra_pudl_tables", names).items():
        by_schedule[key] |= tables
    return by_schedule


def sort_schedules(keys: list[str]) -> list[str]:
    """Sort schedule keys numerically then alphabetically (``122`` < ``122a``)."""

    def k(s: str) -> tuple[int, str]:
        m = re.match(r"(\d+)(.*)", s)
        return (int(m.group(1)), m.group(2)) if m else (10**6, s)

    return sorted(keys, key=k)


def dbf_schedule_key(table: str, known: set[str]) -> str | None:
    """Return the page a Form 1 or 2 DBF table name embeds, if it is a known schedule.

    ``f2_204_gas_plant`` belongs to page 204. Most DBF names carry no page number, so
    those tables are placed by ``extra_dbf_tables`` in the text file.
    """
    m = re.match(r"^f[12]a?_(\d+[a-z]?)_", table)
    return m.group(1) if m and m.group(1) in known else None


def hand_placed(text: dict[str, dict], field: str, available: set[str]) -> dict:
    """Return schedule -> tables placed by hand in ``field`` of the text file.

    Raises:
        ValueError: if a placed table is not in the raw database, so a misspelled or
            renamed table cannot be published.
    """
    placed = {key: set(entry[field]) for key, entry in text.items() if field in entry}
    if missing := set().union(*placed.values()) - available:
        raise ValueError(f"{field} names tables that do not exist: {sorted(missing)}")
    return placed


# DBF tables that hold no schedule's data: the filing software's own structure, and
# footnotes, which can be on any schedule. ``_s0_`` tables are also its own structure.
UNSCHEDULED_DBF_TABLES = {
    "ferc1": {
        "f1_audit_log", "f1_codes_val", "f1_col_lit_tbl", "f1_email", "f1_footnote_tbl",
        "f1_load_file_names", "f1_privilege", "f1_respondent_id", "f1_row_lit_tbl",
        "f1_sched_lit_tbl", "f1_security", "f1_sys_error_log", "f1_unique_num_val",
    },
    "ferc2": {"f2_admin", "f2_email", "f2_footnote_xref", "f2_footnotes"},
    "ferc6": {"f6_email", "f6_footnote_xref", "f6_footnotes"},
    "ferc60": {"f60_admin", "f60_footnotes"},
}  # fmt: skip


def dbf_tables_by_schedule(
    dbf: set[str], text: dict[str, dict], known: set[str]
) -> dict[str, set[str]]:
    """Map schedule -> DBF tables, by the page in their names or by hand."""
    by_schedule: dict[str, set[str]] = defaultdict(set)
    for table in dbf:
        if key := dbf_schedule_key(table, known):
            by_schedule[key].add(table)
    for key, tables in hand_placed(text, "extra_dbf_tables", dbf).items():
        by_schedule[key] |= tables
    return by_schedule


def unplaced_tables(names: set[str], schedules: list[dict]) -> list[str]:
    """Return the raw tables in ``names`` that are on none of ``schedules``.

    DBF tables that are known to hold no schedule's data are left out.
    """
    placed = {t for s in schedules for t in s["xbrl_tables"] + s["dbf_tables"]}
    placed = placed.union(*UNSCHEDULED_DBF_TABLES.values())
    return sorted(t for t in names - placed if "_s0_" not in t)


# --- Per-form builders -------------------------------------------------------


def load_text(form_num: str) -> dict[str, dict]:
    """Load hand-written titles/descriptions, keyed by schedule."""
    p = pudl.PUDL_PACKAGE_DATA_PATH / f"ferc{form_num}" / "schedule_text.json"
    if not p.exists():
        return {}
    text = p.read_text(encoding="utf-8")
    return ScheduleTextFile.model_validate_json(text).model_dump(exclude_unset=True)


# Pages reported as part of another schedule in the compiled index (Form 6 page 600a
# continues schedule 600).
FOLDED_PAGES = {"6": {"600a": "600"}}

# Quarterly forms: annual form -> start of the file name, in the annual form's
# directory. Their schedules that the annual form lacks are added to its index.
QUARTERLY_FORMS = {
    "1": "ferc3q_electric_blank",
    "2": "ferc3q_gas_blank",
    "6": "ferc6q_blank",
}

# Account references no chart confirms: account -> schedules that cite it.
Unconfirmed = dict[str, list[str]]


def blank_forms(pudl_repo: Path, form_num: str) -> list[Path]:
    """Return the current annual blank form and, if there is one, the quarterly form."""
    form = f"ferc{form_num}"
    paths = [latest_blank_form(pudl_repo, form)]
    if form_num in QUARTERLY_FORMS:
        paths.append(latest_blank_form(pudl_repo, form, QUARTERLY_FORMS[form_num]))
    return paths


def older_blank_forms(pudl_repo: Path, form_num: str) -> list[Path]:
    """Return the HTML editions that the ones in :func:`blank_forms` replaced."""
    form = f"ferc{form_num}"
    paths = blank_form_editions(pudl_repo, form)[1:]
    if form_num in QUARTERLY_FORMS:
        paths += blank_form_editions(pudl_repo, form, QUARTERLY_FORMS[form_num])[1:]
    return paths


# Pages with nothing to read in any edition: Form 1's footnotes.
PAGES_WITHOUT_TEXT = {"1": {"450"}}


def warn_missing_text(form_num: str, pages: dict[str, dict]) -> None:
    """Warn of each page in the List of Schedules that has no text in the blank form.

    FERC sometimes lists a schedule and leaves out its page. Then nothing in the form
    says what the schedule collects, or which accounts it uses.
    """
    known = FRONT_PAGES | PAGES_WITHOUT_TEXT.get(form_num, set())
    for page, info in pages.items():
        if not info["text"] and page not in known:
            logger.warning(
                f"ferc{form_num}: schedule {page} ({info['title']}) is in the List of "
                "Schedules, but the blank form has no text for it."
            )


def read_pages(forms: list[Path]) -> dict[str, dict]:
    """Return page -> title and text from the annual form, then the quarterly one.

    Pages can repeat within a form (e.g. two schedules on page 254), and the one with
    text is kept. A page in both forms keeps the annual title and has the text of both
    if they differ, so that accounts only the quarterly form cites are found.
    """
    pages: dict[str, dict] = {}
    for path in forms:
        found: dict[str, dict] = {}
        for t in parse_toc_form(path):
            if t["page"] and len(t["text"]) >= len(
                found.get(t["page"], {}).get("text", "")
            ):
                found[t["page"]] = t
        for page, t in found.items():
            if page not in pages:
                pages[page] = t
            elif t["text"] not in pages[page]["text"]:
                pages[page]["text"] += " | " + t["text"]
    return pages


def older_texts(
    older: list[dict[str, dict]], page: str, current: dict[str, dict]
) -> list[str]:
    """Return a schedule's text in each older edition, if it is still on the form."""
    if page not in current:
        return []
    return [pages[page]["text"] for pages in older if page in pages]


def schedule_record(
    entry: dict,
    schedule: str | None,
    page: str | None,
    title: str,
    tables: dict[str, list[str]],
    accounts: tuple[list[str], dict[str, list[str]]] = ([], {}),
) -> dict:
    """Assemble one output record. ``entry`` is the schedule's hand-written text."""
    return {
        "schedule": entry.get("roman_numeral", schedule),
        "page": page,
        "title": entry.get("title") or title,
        "description": entry.get("description", ""),
        "final_report_year": entry.get("final_report_year"),
        "pudl_tables": tables["pudl"],
        "derived_pudl_tables": sorted(entry.get("derived_pudl_tables", [])),
        "xbrl_tables": tables["xbrl"],
        "dbf_tables": tables["dbf"],
        "ferc_accounts": accounts[0],
        "other_form_accounts": accounts[1],
    }


def build_ferc1_2_6(
    form_num: str, pudl_repo: Path, output: Path, charts: dict[str, Chart]
) -> tuple[list[dict], Unconfirmed]:
    """Build Form 1, 2, or 6, whose raw table names mostly carry the schedule number."""
    form = f"ferc{form_num}"
    text = load_text(form_num)
    pages = read_pages(blank_forms(pudl_repo, form_num))
    warn_missing_text(form_num, pages)
    older = [read_pages([path]) for path in older_blank_forms(pudl_repo, form_num)]
    folded = FOLDED_PAGES.get(form_num, {})
    known = (set(text) | set(pages)) - set(folded)
    xbrl = raw_tables(output, form, "xbrl")
    xbrl_by: dict[str, list[str]] = defaultdict(list)
    by_hand = hand_placed(text, "extra_xbrl_tables", xbrl)
    for key, tables in by_hand.items():
        xbrl_by[key].extend(tables)
    for name in xbrl - set().union(*by_hand.values()):
        if key := xbrl_schedule_key(name, known):
            xbrl_by[folded.get(key, key)].append(name)
    dbf_by = dbf_tables_by_schedule(raw_tables(output, form, "dbf"), text, known)
    pudl_by = pudl_tables_by_schedule(form, text, known)
    min_digits = 2 if form_num == "6" else 3
    out = []
    unconfirmed: Unconfirmed = defaultdict(list)
    for key in sort_schedules(list(known | set(xbrl_by))):
        entry = text.get(key, {})
        info = pages.get(key, {"title": "", "text": ""})
        tokens = set()
        if key not in FRONT_PAGES:
            for page_text in [info["text"], *older_texts(older, key, pages)]:
                tokens |= extract_accounts(page_text, min_digits)
        own, other, missing = schedule_accounts(form_num, key, tokens, entry, charts)
        for account in missing:
            unconfirmed[account].append(key)
        page = key.removesuffix(RETIRED)
        tables = {
            "pudl": sorted(pudl_by[key]),
            "xbrl": sorted(xbrl_by[key]),
            "dbf": sorted(dbf_by[key]),
        }
        out.append(
            schedule_record(entry, page, page, info["title"], tables, (own, other))
        )
    return out, unconfirmed


def read_ferc60_pages(path: Path) -> tuple[dict[str, dict], dict[str, str]]:
    """Return a Form 60 edition's schedules by page, and its pages by number (II = 2)."""
    pages: dict[str, dict] = {}
    number_to_page: dict[str, str] = {}
    for t in parse_toc_form(path):
        m = re.match(r"Schedule ([IVXL]+) - ", t["title"])
        if m and "." in t["line"]:  # sub-schedule: text belongs to the parent page
            pages[t["page"]]["text"] += " | " + t["text"]
            continue
        if not m:
            continue
        number_to_page[str(roman_to_int(m.group(1)))] = t["page"]
        pages[t["page"]] = {
            "schedule": m.group(1),
            "title": t["title"].split(" - ", 1)[1],
            "text": t["text"],
        }
    return pages, number_to_page


def build_ferc60(
    pudl_repo: Path, output: Path, charts: dict[str, Chart]
) -> tuple[list[dict], Unconfirmed]:
    """Build Form 60, whose schedules have roman numerals as well as page numbers."""
    text = load_text("60")
    sched_text, number_to_page = read_ferc60_pages(
        latest_blank_form(pudl_repo, "ferc60")
    )
    warn_missing_text("60", sched_text)
    older = [read_ferc60_pages(path)[0] for path in older_blank_forms(pudl_repo, "60")]
    xbrl_by: dict[str, list[str]] = defaultdict(list)
    for name in raw_tables(output, "ferc60", "xbrl"):
        m = re.search(r"_(\d{3})_(?:duration|instant)$", name)
        if not m:
            continue
        n = str(int(m.group(1)))
        if n == "0":
            key = "2" if name.startswith("list_of_schedules") else "1"
        else:
            key = number_to_page[n]
        xbrl_by[key].append(name)
    dbf = raw_tables(output, "ferc60", "dbf")
    dbf_by = dbf_tables_by_schedule(dbf, text, set(text))
    out = []
    unconfirmed: Unconfirmed = defaultdict(list)
    for key in sort_schedules(list(set(sched_text) | set(FERC60_FRONT) | set(text))):
        info = sched_text.get(
            key, {"schedule": None, "title": FERC60_FRONT.get(key, ""), "text": ""}
        )
        entry = text.get(key, {})
        tokens: set[str] = set()
        if key not in FRONT_PAGES:
            for page_text in [info["text"], *older_texts(older, key, sched_text)]:
                tokens |= extract_accounts(page_text) | extract_cell_accounts(
                    page_text, key
                )
        own, other, missing = schedule_accounts("60", key, tokens, entry, charts)
        for account in missing:
            unconfirmed[account].append(key)
        tables = {
            "pudl": [],
            "xbrl": sorted(xbrl_by[key]),
            "dbf": sorted(dbf_by[key]),
        }
        out.append(
            schedule_record(
                entry,
                info["schedule"],
                key.removesuffix(RETIRED),
                info["title"],
                tables,
                (own, other),
            )
        )
    return out, unconfirmed


def build_ferc714(pudl_repo: Path, output: Path) -> list[dict]:
    """Build Form 714 (XBRL only), keyed by ``<part>_<schedule>`` like its tables."""
    text = load_text("714")
    form_text = parse_ferc714_form(latest_blank_form(pudl_repo, "ferc714"))
    xbrl_by: dict[str, list[str]] = defaultdict(list)
    for name in raw_tables(output, "ferc714", "xbrl"):
        m = re.search(r"_(\d{2}_\d+)_(?:duration|instant)$", name)
        if m:
            xbrl_by[m.group(1)].append(name)
    pudl_by = pudl_tables_by_schedule("ferc714", text, set(text))
    # The XBRL list of schedules (01_0) is not in the blank form.
    absent = {"schedule": None, "page": None, "title": ""}
    out = []
    for key in sorted(set(xbrl_by) | set(form_text)):
        info = form_text.get(key, absent)
        tables = {
            "pudl": sorted(pudl_by[key]),
            "xbrl": sorted(xbrl_by[key]),
            "dbf": [],
        }
        out.append(
            schedule_record(
                text.get(key, {}), info["schedule"], info["page"], info["title"], tables
            )
        )
    return out


def raw_data_dois(output: Path, form: str) -> dict[str, str]:
    """Return the Zenodo DOI each raw database in ``output`` was extracted from."""
    dois = {}
    for data_format in ("dbf", "xbrl"):
        if form == "ferc714" and data_format == "dbf":
            continue  # Form 714 has no DBF data
        path = output / f"{form}_{data_format}_datapackage.json"
        descriptor = json.loads(path.read_text(encoding="utf-8"))
        dois[data_format] = descriptor["provenance_metadata"]["zenodo_doi"]
    return dois


def write_json(path: Path, data: dict) -> None:
    """Write JSON with ``indent=2`` and ASCII escapes."""
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def compile_schedules(
    forms: list[str],
    out_dir: Path | None = None,
    accounts_dir: Path | None = None,
) -> None:
    """Compile ``schedules.json`` and ``unconfirmed_accounts.json`` for each form.

    Args:
        forms: FERC form numbers to compile (``"1"``, ``"2"``, ``"6"``, ``"60"``,
            ``"714"``).
        out_dir: Directory containing the ``fercN`` subdirectories to write.
            Defaults to ``package_data``.
        accounts_dir: Directory containing the compiled ``fercN/accounts.json`` files.
            Defaults to ``package_data``.

    Raises:
        ValueError: if a raw table is on no schedule, so that a new or renamed table
            cannot be missed.
    """
    out_dir = out_dir or pudl.PUDL_PACKAGE_DATA_PATH
    accounts_dir = accounts_dir or pudl.PUDL_PACKAGE_DATA_PATH
    pudl_repo, output = pudl.PUDL_ROOT_PATH, PudlPaths().pudl_output
    charts = load_charts(accounts_dir)
    for f in forms:
        if f in ("1", "2", "6"):
            data, unconfirmed = build_ferc1_2_6(f, pudl_repo, output, charts)
        elif f == "60":
            data, unconfirmed = build_ferc60(pudl_repo, output, charts)
        else:  # Form 714 has no chart of accounts, so it cites none.
            data, unconfirmed = build_ferc714(pudl_repo, output), {}
        names = raw_tables(output, f"ferc{f}", "xbrl")
        if f != "714":
            names |= raw_tables(output, f"ferc{f}", "dbf")
        if unplaced := unplaced_tables(names, data):
            raise ValueError(
                f"Form {f} tables on no schedule: {', '.join(unplaced)}. Add each to a "
                "schedule's extra_xbrl_tables or extra_dbf_tables, or a DBF table that "
                "holds no schedule's data to UNSCHEDULED_DBF_TABLES."
            )
        metadata = {
            "form": f,
            "format_version": FORMAT_VERSION,
            "blank_forms": [
                path.name
                for path in blank_forms(pudl_repo, f)
                + (older_blank_forms(pudl_repo, f) if f != "714" else [])
            ],
            "raw_data_dois": raw_data_dois(output, f"ferc{f}"),
        }
        compiled = SchedulesFile.model_validate(
            {"metadata": metadata, "schedules": data}
        )
        write_compiled(out_dir / f"ferc{f}" / "schedules.json", compiled)
        empty = sum(not d["description"] for d in data)
        logger.info(f"ferc{f}: {len(data)} schedules, {empty} without description")
        unconfirmed = {a: sorted(v) for a, v in sorted(unconfirmed.items())}
        for account, schedules in unconfirmed.items():
            logger.warning(
                f"ferc{f}: unconfirmed account {account} (schedules "
                f"{', '.join(schedules)})"
            )
        write_json(out_dir / f"ferc{f}" / "unconfirmed_accounts.json", unconfirmed)
