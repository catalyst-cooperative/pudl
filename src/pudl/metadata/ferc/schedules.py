"""Compile ``schedules.json`` for FERC Forms 1, 2, 6, 60, and 714.

For each schedule ("page") of a FERC form, relate the schedule to the XBRL-derived
tables, DBF-derived tables, PUDL tables, and FERC accounts that can be traced to a
source (the blank form, the datapackage descriptors, or a table name).
Tables and accounts that cannot be traced to a source are omitted.

Inputs:

* Blank form HTML: ``docs/data_sources/fercN/fercN_blank_<date>.html`` (latest date).
* XBRL datapackage: ``$PUDL_OUTPUT/fercN_xbrl_datapackage.json``.
* DBF SQLite: ``$PUDL_OUTPUT/fercN_dbf.sqlite`` (Forms 1, 2, 6, 60).
* PUDL parquet outputs: ``$PUDL_OUTPUT/parquet/*.parquet`` (file names only).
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
  Accounts are never carried over from a previous compiled file.
* The previously compiled ``package_data/fercN/schedules.json``, which is the base for
  Forms 1, 2 and 6.
  Existing content is preserved unless a source-confirmed replacement exists:
  table lists are re-derived and unioned with existing DBF/PUDL entries, and a
  description is replaced only if the text file provides one.
  In the text file, ``extra_accounts`` adds references the form text does not cite,
  ``exclude_accounts`` (account -> reason) removes one, and ``other_form_accounts``
  (form -> accounts) assigns references to another form's chart.
"""

import json
import re
import sqlite3
from collections import defaultdict
from pathlib import Path

from bs4 import BeautifulSoup, NavigableString, Tag

import pudl
from pudl.workspace.setup import PudlPaths

logger = pudl.logging_helpers.get_logger(__name__)

ROMAN = {"i": 1, "v": 5, "x": 10, "l": 50, "c": 100}

# Form 60 DBF tables whose schedule is confirmed by a roman numeral in the table name
# matching the "Schedule <roman>" title in the form's List of Schedules.
# Tables without confirmable placement (f60_920_dept_salary, f60_xvii_expns_dept_srv,
# f60_stmt_comp_cap_billed) are intentionally omitted.
FERC60_DBF = {
    "f60_001_ident_attsttn": "1",
    "f60_002_list_of_sched": "2",
    "f60_i_comp_bal": "101",
    "f60_ii_compprop": "103",
    "f60_iii_accum_prv_prop": "104",
    "f60_iv_investments": "105",
    "f60_v_acct_rev_assoc": "106",
    "f60_vi_undist_fuelexp": "107",
    "f60_vii_undist_store_exp": "108",
    "f60_viii_misc_assets": "109",
    "f60_ix_misc_dffrd_debit": "110",
    "f60_x_dev_demo_exp": "111",
    "f60_xi_prop_cap": "201",
    "f60_xii_longterm_debt": "202",
    "f60_xiii_curr_acc_liab": "203",
    "f60_xiv_note_fin_stmnt": "204",
    "f60_xv_comp_inc_stmnt": "301",
    "f60_xvi_chrg_serv": "303",
    "f60_457_bill_assoc_comp": "307",
    "f60_458_bill_nonassoc": "308",
    "f60_930_2_misc_gen_expns": "309",
    "f60_org_chart": "401",
    "f60_methods_alloc": "402",
}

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


def latest_blank_form(pudl_repo: Path, form: str) -> Path:
    """Return the most recent HTML blank form for ``form`` (e.g. "ferc1")."""
    files = sorted(
        (pudl_repo / "docs/data_sources" / form).glob(f"{form}_blank_*.html")
    )
    if not files:
        raise FileNotFoundError(f"No HTML blank form for {form}")
    return files[-1]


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
            if node.parent is not None and node.parent.name in ("script", "style"):
                continue
            txt = clean(str(node))
            if txt:
                buf[cur].append(txt)
    for t in toc:
        t["text"] = " | ".join(buf.get(t["anchor"], []))
    return toc


def parse_ferc714_form(path: Path) -> dict[str, dict]:
    """Slice the Form 714 blank form by its "Part N - Schedule M." headings.

    Returns {"02_1": {"title": ..., "text": ...}, ...} keyed like the XBRL table suffix.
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
            out[key] = {"title": m.group(3).strip(), "text": body}
    return out


# --- Account extraction ------------------------------------------------------


def acct_key(account: str) -> tuple[int, int]:
    """Order key for an account: ``(integer part, sub-account number or -1)``."""
    whole, _, sub = account.partition(".")
    return (int(whole), int(sub) if sub else -1)


def acct_pos(account: str) -> tuple[int, int]:
    """Position of a chart account: ``19-5`` and ``19.5`` both sit inside ``19``."""
    m = re.fullmatch(r"(\d+)(?:[.-](\d+))?", account)
    if not m:
        raise ValueError(f"Not a single account number: {account!r}")
    return (int(m.group(1)), int(m.group(2)) if m.group(2) else -1)


def range_token(lo: str, hi: str) -> str:
    """Return ``"lo-hi"`` for an ascending range, else the two endpoints' ``lo``.

    Ranges are kept as written; ``resolve_refs`` expands them against a chart so that
    numbers the chart does not have (a gap in 480-495) are never invented.
    """
    return f"{lo}-{hi}" if acct_key(lo) < acct_key(hi) else lo


def extract_accounts(text: str, min_digits: int = 3) -> set[str]:
    """Extract FERC account references from schedule text.

    Ranges (``Accounts 101-106``) come back as ``"101-106"`` tokens, not as every number
    in between.

    Handles "Account 182.3", "Accounts 101-106", "Account Nos. 540 and 541",
    "accounts 500, 510, and 520", and parenthetical line labels such as "(801.5)".
    """
    out: set[str] = set()
    t = text.replace("–", "-").replace("—", "-")
    num = rf"\d{{{min_digits},3}}(?:\.\d+)?"
    pat = (
        r"(?i)\b(?:accounts?|accts?\.?|acc\.)(?:\s+nos?\.?)?\s*"
        rf"((?:\(?{num}\)?(?:(?:[\s,&-]|\band\b|\bor\b|\bthrough\b|\bthru\b|\bto\b)+)?)+)"
    )
    for m in re.finditer(pat, t):
        toks = re.findall(rf"{num}|through|thru|to|-", m.group(1))
        i = 0
        while i < len(toks):
            if toks[i][0].isdigit():
                if (
                    i + 2 < len(toks)
                    and toks[i + 1] in ("-", "through", "thru", "to")
                    and toks[i + 2][0].isdigit()
                ):
                    out.add(range_token(toks[i], toks[i + 2]))
                    i += 3
                    continue
                out.add(toks[i])
            i += 1
    # Parenthetical line labels: "(801.5)", "(101-106, 114)", "(120.1-120.6)".
    item = r"\d{3}(?:\.\d+)?"
    for m in re.finditer(rf"\(({item}(?:\s*(?:-|,|and|&)\s*{item})*)\)", t):
        for part in re.split(r",|\band\b|&", m.group(1)):
            nums = re.findall(item, part)
            if len(nums) == 2 and "-" in part:
                out.add(range_token(nums[0], nums[1]))
            else:
                out.update(nums)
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
        if float(a.split("-")[0]) >= floor
        and a not in FERC60_CELL_EXCLUDE.get(page, set())
    }


def account_sort_key(a: str) -> tuple[int, int, int, int]:
    """Sort key for account strings, single accounts, hyphen sub-accounts and ranges."""
    m = re.fullmatch(r"(\d+)(?:[.-](\d+))?(?:-(\d+)(?:\.(\d+))?)?", a)
    if not m:
        raise ValueError(f"Unrecognised account reference {a!r}")
    whole, sub, hi_whole, hi_sub = (int(g) if g else -1 for g in m.groups())
    return (whole, sub, hi_whole, hi_sub)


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
        lo_key = acct_key(lo)
        hi_key = acct_key(hi) if "." in hi else (int(hi), 10**9)
        return [a for a in self.concrete if lo_key <= acct_pos(a) <= hi_key]


# Account references no chart confirms, by form -> account -> schedules.
UNCONFIRMED: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))


def schedule_accounts(
    form: str, schedule: str, tokens: set[str], new_text: dict, charts: dict[str, Chart]
) -> tuple[list[str], dict[str, list[str]]]:
    """Combine the references found in a schedule with its hand-written overrides.

    ``extra_accounts`` adds references the form text does not cite, ``exclude_accounts``
    (account -> reason) removes them, and ``other_form_accounts`` (form -> accounts)
    assigns references to another form's chart when the text alone cannot tell.
    References that resolve in no chart are left out and recorded in ``UNCONFIRMED``.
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
    for account in unconfirmed:
        UNCONFIRMED[form][account].append(schedule)
    return (
        [a for a in own if a not in excluded],
        {
            g: sorted(v - excluded, key=account_sort_key)
            for g, v in sorted(merged.items())
            if v - excluded
        },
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
        charts[form] = Chart(json.loads(path.read_text(encoding="utf-8")))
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


def xbrl_resources(output: Path, form: str) -> list[str]:
    """Return XBRL table (resource) names from the datapackage."""
    dp = json.loads(
        (output / f"{form}_xbrl_datapackage.json").read_text(encoding="utf-8")
    )
    return [r["name"] for r in dp["resources"]]


def dbf_tables(output: Path, form: str) -> set[str]:
    """Return table names in the DBF-derived SQLite database."""
    con = sqlite3.connect(f"file:{output / (form + '_dbf.sqlite')}?mode=ro", uri=True)
    try:
        rows = con.execute(
            "select name from sqlite_master where type='table'"
        ).fetchall()
    finally:
        con.close()
    return {r[0] for r in rows}


# XBRL tables whose trailing number is not the schedule key. Each entry is
# (table-name prefix, table-name suffix before _duration/_instant, schedule key).
# These are the Form 2 cases where the table name ends in ``_N_1`` or the table
# covers a schedule the form numbers differently.
XBRL_KEY_OVERRIDES = [
    ("notes_to_financial_statements", "_122_1", "122.1"),
    ("securities_issued_or_assumed", "_255_1", "255.1"),
    ("important_changes_during_the_quarter_year", "_108_1", "108"),
    ("system_map", "_522", "522.1"),
]


def xbrl_schedule_key(name: str, known: set[str]) -> str | None:
    """Return the schedule key for an XBRL table name (Forms 1, 2, 6).

    The schedule number is the trailing number before ``_duration``/``_instant``
    (ignoring Form 2's monthly ``_m1``..``_m3`` suffixes), optionally followed by a
    letter (``401a``, ``600a``, ``230b``).
    Keys with a letter suffix are used only if the schedule already exists as such,
    or no plain-number schedule exists.
    ``XBRL_KEY_OVERRIDES`` handles names such as ``..._122_1_duration``.
    """
    base = re.sub(r"_(?:duration|instant)$", "", name)
    base = re.sub(r"_m[123]$", "", base)
    for prefix, suffix, key in XBRL_KEY_OVERRIDES:
        if base.startswith(prefix) and base.endswith(suffix):
            return key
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


def pudl_tables_by_schedule(output: Path, form: str) -> dict[str, list[str]]:
    """Map schedule number -> PUDL ``out_`` tables whose names end in ``_schedNNN``."""
    res: dict[str, list[str]] = defaultdict(list)
    for p in sorted((output / "parquet").glob(f"out_{form}__*_sched*.parquet")):
        m = re.search(r"_sched(\d+[a-z]?)$", p.stem)
        if m:
            res[m.group(1)].append(p.stem)
    return res


def sort_schedules(keys: list[str]) -> list[str]:
    """Sort schedule keys numerically then alphabetically (``122`` < ``122a``)."""

    def k(s: str) -> tuple[int, str]:
        m = re.match(r"(\d+)(.*)", s)
        return (int(m.group(1)), m.group(2)) if m else (10**6, s)

    return sorted(keys, key=k)


# Form 6 DBF table -> schedule(s). Established by cross-referencing ``f6_s0_sched_info``
# against table names; ``_s0_`` tables are internal metadata and are excluded.
FERC6_DBF = {
    "f6_ident_attsttn": ["1"],
    "f6_list_of_sched": ["2"],
    "f6_list_of_sched_add": ["2"],
    "f6_general_info": ["101"],
    "f6_cntrl_over_resp": ["102"],
    "f6_ctrl_by_resp": ["103"],
    "f6_principal_officers": ["104"],
    "f6_directors": ["105"],
    "f6_important_changes": ["108"],
    "f6_comp_bal_sheet": ["110"],
    "f6_income_stmnt": ["114"],
    "f6_cmpinc_hedge": ["116"],
    "f6_cmpinc_hedge_a": ["116"],
    "f6_approp_ret_inc": ["118"],
    "f6_unapprop_ret_inc": ["119"],
    "f6_stmnt_cash_flow": ["120"],
    "f6_note_fin_stmnt": ["122"],
    "f6_recv_affiliated": ["200"],
    "f6_invest_affil": ["202", "204"],  # appears in both schedules
    "f6_invest_affiliated": ["202"],
    "f6_invest_affil_a": ["204"],
    "f6_carrier_property": ["212"],
    "f6_undiv_joint_int_prop": ["214"],
    "f6_acc_depr_carrier": ["216"],
    "f6_depr_carrier_prop": ["216"],
    "f6_acc_depr_system": ["217"],
    "f6_depr_sys_prop": ["217"],
    "f6_amort_base": ["218"],
    "f6_noncarrier_prop": ["220"],
    "f6_other_defer_chrgs": ["221"],
    "f6_payables_affil": ["225"],
    "f6_long_term_debt": ["226"],
    "f6_analysis_inc_tax": ["230"],
    "f6_capital_stock": ["250"],
    "f6_cap_stk_chgs": ["252"],
    "f6_paid_in_cap": ["254"],
    "f6_300_op_revenues": ["300"],
    "f6_op_rev_accts": ["301"],
    "f6_op_rev_accts_a": ["301"],
    "f6_op_exp_accts": ["302"],
    "f6_pipeline_tax": ["305"],
    "f6_pipeline_tax_a": ["305"],
    "f6_inc_noncarrier": ["335"],
    "f6_int_div_inc": ["336"],
    "f6_misc_ret_inc": ["337"],
    "f6_pay_oth_emp": ["351"],
    "f6_stats_oper": ["600"],
    "f6_stats_oper_a": ["600"],
    "f6_miles_pipeline": ["602"],
    "f6_miles_pipe_a": ["602"],
    "f6_miles_pipe_b": ["602"],
    "f6_miles_pipe_c": ["602"],
    "f6_miles_pipe_d": ["602"],
    "f6_annual_cost_serv": ["700"],
}


def dbf_schedule_keys(table: str, known: set[str]) -> list[str]:
    """Schedule keys a DBF table can be placed on from source data alone.

    Form 6 tables come from the ``FERC6_DBF`` mapping (built from ``f6_s0_sched_info``
    and table names).
    Forms 1 and 2 DBF tables whose name embeds the page (``f2_204_gas_plant``) are placed
    on that page when it exists.
    Other tables are only placed through the existing compiled file.
    """
    if table in FERC6_DBF:
        return FERC6_DBF[table]
    m = re.match(r"^f[12]a?_(\d+[a-z]?)_", table)
    return [m.group(1)] if m and m.group(1) in known else []


# --- Per-form builders -------------------------------------------------------


def load_text(form_num: str) -> dict[str, dict]:
    """Load hand-written titles/descriptions, keyed by schedule."""
    p = pudl.PUDL_PACKAGE_DATA_PATH / f"ferc{form_num}" / "schedule_text.json"
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


# Pages reported as part of another schedule in the compiled index (Form 6 page 600a
# continues schedule 600).
FOLDED_PAGES = {"6": {"600a": "600"}}


def build_existing_form(  # noqa: C901
    form_num: str,
    pudl_repo: Path,
    output: Path,
    charts: dict[str, Chart],
    from_scratch: bool = False,
) -> list[dict]:
    """Rebuild Form 1, 2, or 6, on top of the existing compiled file unless ``from_scratch``."""
    form = f"ferc{form_num}"
    path = pudl.PUDL_PACKAGE_DATA_PATH / form / "schedules.json"
    existing = []
    if path.exists() and not from_scratch:
        existing = json.loads(path.read_text(encoding="utf-8"))
    by_key = {e["schedule"]: e for e in existing}
    text = load_text(form_num)
    toc: dict[str, dict] = {}
    for t in parse_toc_form(latest_blank_form(pudl_repo, form)):
        # Pages can repeat (e.g. two schedules on page 254); keep the one with text.
        if t["page"] and len(t["text"]) >= len(toc.get(t["page"], {}).get("text", "")):
            toc[t["page"]] = t
    xbrl = xbrl_resources(output, form)
    dbf = dbf_tables(output, form)
    folded = FOLDED_PAGES.get(form_num, {})
    known = set(by_key) | set(text) | (set(toc) if from_scratch else set())
    known -= set(folded)
    # Existing assignments that still match the datapackage are kept as-is; only tables
    # the existing file does not mention are placed using the trailing schedule number.
    xbrl_by: dict[str, list[str]] = defaultdict(list)
    assigned: set[str] = set()
    for key, entry in by_key.items():
        for name in entry["xbrl_tables"]:
            if name in xbrl:
                xbrl_by[key].append(name)
                assigned.add(name)
    for name in xbrl:
        key = None if name in assigned else xbrl_schedule_key(name, known)
        key = folded.get(key, key) if key else key
        if key:
            xbrl_by[key].append(name)
    dbf_by: dict[str, set[str]] = defaultdict(set)
    for table in dbf:
        for key in dbf_schedule_keys(table, known):
            dbf_by[key].add(table)
    pudl_by: dict[str, list[str]] = defaultdict(list)
    if form_num == "1":
        for num, tables in pudl_tables_by_schedule(output, form).items():
            # ``..._sched401`` tables belong to page 401a when 401 itself is not a page.
            key = num if num in known or num + "a" not in known else num + "a"
            pudl_by[key].extend(tables)
    min_digits = 2 if form_num == "6" else 3
    keys = sort_schedules(list(known | set(xbrl_by)))
    out = []
    for key in keys:
        old = by_key.get(key, {})
        new_text = text.get(key, {})
        form_text = toc.get(key, {}).get("text", "")
        tokens = set()
        if key not in FRONT_PAGES:
            tokens = extract_accounts(form_text, min_digits)
        own, other = schedule_accounts(form_num, key, tokens, new_text, charts)
        old_dbf = [t for t in old.get("dbf_tables", []) if t in dbf]
        out.append(
            {
                "title": new_text.get("title")
                or old.get("title")
                or toc.get(key, {}).get("title", ""),
                "description": new_text.get("description")
                or old.get("description", ""),
                "pudl_tables": sorted(
                    set(old.get("pudl_tables", [])) | set(pudl_by.get(key, []))
                ),
                "xbrl_tables": sorted(set(xbrl_by.get(key, []))),
                "dbf_tables": sorted(
                    set(old_dbf)
                    | dbf_by.get(key, set())
                    | set(new_text.get("extra_dbf_tables", []))
                ),
                "schedule": key,
                "ferc_accounts": own,
                "other_form_accounts": other,
            }
        )
    return out


def build_ferc60(  # noqa: C901
    pudl_repo: Path, output: Path, charts: dict[str, Chart]
) -> list[dict]:
    """Build Form 60 from the blank form, XBRL datapackage, and DBF table names."""
    text = load_text("60")
    toc = parse_toc_form(latest_blank_form(pudl_repo, "ferc60"))
    xbrl = xbrl_resources(output, "ferc60")
    dbf = dbf_tables(output, "ferc60")
    sched_text: dict[str, dict] = {}
    roman_to_page: dict[str, str] = {}
    for t in toc:
        m = re.match(r"Schedule ([IVXL]+) - ", t["title"])
        if m and "." in t["line"]:  # sub-schedule: text belongs to the parent page
            sched_text[t["page"]]["text"] += " | " + t["text"]
            continue
        if not m:
            continue
        roman_to_page[str(roman_to_int(m.group(1)))] = t["page"]
        sched_text[t["page"]] = {
            "title": t["title"].split(" - ", 1)[1],
            "text": t["text"],
        }
    xbrl_by: dict[str, list[str]] = defaultdict(list)
    for name in xbrl:
        m = re.search(r"_(\d{3})_(?:duration|instant)$", name)
        if not m:
            continue
        n = str(int(m.group(1)))
        if n == "0":
            key = "2" if name.startswith("list_of_schedules") else "1"
        else:
            key = roman_to_page[n]
        xbrl_by[key].append(name)
    dbf_by: dict[str, list[str]] = defaultdict(list)
    for table, key in FERC60_DBF.items():
        if table in dbf:
            dbf_by[key].append(table)
    out = []
    for key in sort_schedules(list(set(sched_text) | set(FERC60_FRONT))):
        info = sched_text.get(key, {"title": FERC60_FRONT.get(key, ""), "text": ""})
        new_text = text.get(key, {})
        tokens: set[str] = set()
        if key not in FRONT_PAGES:
            tokens = extract_accounts(info["text"]) | extract_cell_accounts(
                info["text"], key
            )
        own, other = schedule_accounts("60", key, tokens, new_text, charts)
        out.append(
            {
                "title": new_text.get("title") or info["title"],
                "description": new_text.get("description", ""),
                "pudl_tables": [],
                "xbrl_tables": sorted(xbrl_by.get(key, [])),
                "dbf_tables": sorted(dbf_by.get(key, [])),
                "schedule": key,
                "ferc_accounts": own,
                "other_form_accounts": other,
            }
        )
    return out


def build_ferc714(pudl_repo: Path, output: Path) -> list[dict]:
    """Build Form 714 (XBRL only) keyed by ``<part>_<schedule>`` like the XBRL tables."""
    text = load_text("714")
    form_text = parse_ferc714_form(latest_blank_form(pudl_repo, "ferc714"))
    pudl_map = {k: v.get("pudl_tables", []) for k, v in text.items()}
    xbrl_by: dict[str, list[str]] = defaultdict(list)
    for name in xbrl_resources(output, "ferc714"):
        m = re.search(r"_(\d{2}_\d+)_(?:duration|instant)$", name)
        if m:
            xbrl_by[m.group(1)].append(name)
    parquet = {p.stem for p in (output / "parquet").glob("*ferc714*.parquet")}
    out = []
    for key in sorted(set(xbrl_by) | set(form_text)):
        new_text = text.get(key, {})
        title = new_text.get("title") or form_text.get(key, {}).get("title", "")
        tables = sorted(t for t in pudl_map.get(key, []) if t in parquet)
        out.append(
            {
                "title": title,
                "description": new_text.get("description", ""),
                "pudl_tables": tables,
                "xbrl_tables": sorted(xbrl_by.get(key, [])),
                "dbf_tables": [],
                "schedule": key,
                "ferc_accounts": [],
                "other_form_accounts": {},
            }
        )
    return out


def write_json(path: Path, data: list[dict] | dict) -> None:
    """Write JSON with ``indent=2`` and ASCII escapes."""
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def compile_schedules(
    forms: list[str],
    out_dir: Path | None = None,
    accounts_dir: Path | None = None,
    from_scratch: bool = False,
) -> None:
    """Compile ``schedules.json`` and ``unconfirmed_accounts.json`` for each form.

    Args:
        forms: FERC form numbers to compile (``"1"``, ``"2"``, ``"6"``, ``"60"``,
            ``"714"``).
        out_dir: Directory containing the ``fercN`` subdirectories to write.
            Defaults to ``package_data``.
        accounts_dir: Directory containing the compiled ``fercN/accounts.json`` files.
            Defaults to ``package_data``.
        from_scratch: For Forms 1, 2, and 6, ignore the existing compiled file and
            derive everything from sources.
    """
    out_dir = out_dir or pudl.PUDL_PACKAGE_DATA_PATH
    accounts_dir = accounts_dir or pudl.PUDL_PACKAGE_DATA_PATH
    pudl_repo, output = pudl.PUDL_ROOT_PATH, PudlPaths().pudl_output
    charts = load_charts(accounts_dir)
    for f in forms:
        if f in ("1", "2", "6"):
            data = build_existing_form(f, pudl_repo, output, charts, from_scratch)
        elif f == "60":
            data = build_ferc60(pudl_repo, output, charts)
        else:
            data = build_ferc714(pudl_repo, output)
        write_json(out_dir / f"ferc{f}" / "schedules.json", data)
        empty = sum(not d["description"] for d in data)
        logger.info(f"ferc{f}: {len(data)} schedules, {empty} without description")
        unconfirmed = {
            a: sorted(set(v)) for a, v in sorted(UNCONFIRMED.get(f, {}).items())
        }
        for account, schedules in unconfirmed.items():
            logger.warning(
                f"ferc{f}: unconfirmed account {account} (schedules "
                f"{', '.join(schedules)})"
            )
        write_json(out_dir / f"ferc{f}" / "unconfirmed_accounts.json", unconfirmed)
