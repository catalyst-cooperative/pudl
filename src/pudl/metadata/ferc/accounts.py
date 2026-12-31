"""Compile each form's chart of accounts from 18 C.F.R. on eCFR.

Each form has its own chart of accounts:

* Form 1 (electric): 18 CFR Part 101
* Form 2 (natural gas): 18 CFR Part 201
* Form 6 (oil pipelines): 18 CFR Part 352
* Form 60 (service companies): 18 CFR Part 367

Form 714 has no chart of accounts.

The eCFR versioner API serves each part as XML.
Parts 101 and 201 hold their charts in ``<EXTRACT>`` blocks of ``<FP-n>`` lines under
``<HD1>``/``<HD2>`` headings.
Part 352 lists accounts as ``<HD5>`` headings plus one property table.
Part 367 has one ``<DIV8 TYPE="SECTION">`` per account.
The compact records are written to ``package_data/fercN/accounts.json``, with the eCFR
date they come from.
"""

import html
import json
import re
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

import pudl
from pudl.metadata.ferc import FORMAT_VERSION
from pudl.metadata.ferc.ecfr import (
    FORM_TO_PART,
    PART_TO_FORM,
    fetch_part_xml,
    latest_ecfr_date,
)
from pudl.metadata.ferc.models import AccountsFile, write_compiled

logger = pudl.logging_helpers.get_logger(__name__)

CHART_TAGS = ("HD1", "HD2", "HD3", "HD5", "HED1")  # spellchecker:ignore
SMALL_WORDS = {"and", "or", "of", "the", "for", "to", "in", "on", "a"}
ACCOUNT_RE = re.compile(r"^(\d{1,3}(?:[.-]\d+)?)\s+(.+?)\s*$")
RESERVED_RANGE_RE = re.compile(
    r"^(\d{1,3}(?:\.\d+)?)-(\d{1,3}(?:\.\d+)?)\s+\[Reserved\]", re.IGNORECASE
)
MAJOR_RE = re.compile(r"\s*\(Major only\)\.?", re.IGNORECASE)
NONMAJOR_RE = re.compile(r"\s*\(Nonmajor only\)\.?", re.IGNORECASE)

# Chart titles in Parts 101 and 201, mapped to stable chart identifiers.
CHART_TITLES = {
    "balance sheet chart of accounts": "balance_sheet",
    "electric plant chart of accounts": "electric_plant",
    "gas plant accounts": "gas_plant",
    "income chart of accounts": "income",
    "retained earnings chart of accounts": "retained_earnings",
    "operating revenue chart of accounts": "operating_revenue",
    "operation and maintenance expense chart of accounts": "om_expenses",
}
# Charts whose numbered "N. Title" headings are groups under a caps top-level section.
TOP_LEVEL_SECTIONS = {
    "assets and other debits": "Assets and Other Debits",
    "liabilities and other credits": "Liabilities and Other Credits",
    "liabilities and other credit": "Liabilities and Other Credits",
}

# Part 352 chart assignment by whole account number: (low, high, chart, section).
FORM6_RANGES = [
    (10, 19, "balance_sheet", "Assets"),
    (20, 49, "balance_sheet", "Assets"),
    (50, 77, "balance_sheet", "Liabilities and Stockholders' Equity"),
    (100, 199, "carrier_property", "Carrier Property Accounts"),
    (200, 299, "operating_revenue", "Operating Revenues"),
    (300, 399, "operating_expenses", "Operations and Maintenance"),
    (500, 599, "operating_expenses", "General"),
    (600, 699, "income", "Income Accounts"),
    (700, 799, "retained_income", "Retained Income Accounts"),
]


def smart_title(text: str) -> str:
    """Title-case text that is all lower or all upper case; leave mixed case alone."""
    text = " ".join(text.split()).rstrip(".:")
    if text != text.lower() and text != text.upper():
        return text
    words = text.lower().split()
    return " ".join(
        w if (i and w in SMALL_WORDS) else w[:1].upper() + w[1:]
        for i, w in enumerate(words)
    )


def text_of(el: ET.Element) -> str:
    """Return whitespace-normalised text of an element and its descendants."""
    return " ".join("".join(el.itertext()).split())


def head_text(el: ET.Element) -> str:
    """Return the text of an element's ``<HEAD>`` child."""
    head = el.find("HEAD")
    if head is None:
        raise ValueError(f"<{el.tag}> has no <HEAD>")
    return text_of(head)


ACCOUNT_REF_RE = re.compile(r"(\d+)(?:[.-](\d+))?(?:-(\d+)(?:\.(\d+))?)?")


def account_sort_key(ref: str) -> tuple[int, int, int, int]:
    """Parse an account reference into a key that orders and compares accounts.

    This is the only parser of account numbers. The key is ``(account, sub-account,
    range end, range end's sub-account)``, with -1 for the parts a reference lacks.

    The suffix is a sub-account number, not a decimal: ``338.27`` follows ``338.6``.
    Form 6 writes sub-accounts with a dot or a hyphen, so ``19-5`` equals ``19.5``.
    """
    m = ACCOUNT_REF_RE.fullmatch(ref)
    if not m:
        raise ValueError(f"Unrecognised account reference {ref!r}")
    whole, sub, hi_whole, hi_sub = (int(g) if g else -1 for g in m.groups())
    return (whole, sub, hi_whole, hi_sub)


def expand_reserved_range(text: str) -> list[str]:
    """Expand ``"112-113 [Reserved]"`` or ``"111.1-111.2 [Reserved]"`` to accounts."""
    m = RESERVED_RANGE_RE.match(text)
    if not m:
        return []
    lo, hi = m.groups()
    if "." not in lo and "." not in hi:
        return [str(n) for n in range(int(lo), int(hi) + 1)]
    if "." not in lo or "." not in hi:
        raise ValueError(
            f"Reserved range {text!r} runs between a whole account and a sub-account, so "
            "the accounts it covers are ambiguous. Check the CFR, then teach "
            "expand_reserved_range how to expand it."
        )
    (lo_int, lo_dec), (hi_int, hi_dec) = lo.split("."), hi.split(".")
    if lo_int != hi_int:
        return [lo, hi]
    return [f"{lo_int}.{n}" for n in range(int(lo_dec), int(hi_dec) + 1)]


def parse_account_line(
    text: str, allow_flags: bool
) -> tuple[str, str, bool, bool, bool] | None:
    """Split ``"101 Electric plant (Major only)."`` into its parts, or None."""
    m = ACCOUNT_RE.match(text)
    if not m:
        return None
    account, desc = m.groups()
    major = nonmajor = False
    if allow_flags:
        major = bool(MAJOR_RE.search(desc))
        nonmajor = bool(NONMAJOR_RE.search(desc))
        desc = NONMAJOR_RE.sub("", MAJOR_RE.sub("", desc))
    desc = desc.strip().rstrip(".").strip()
    reserved = desc.lower().startswith("[reserved")
    return account, desc, major, nonmajor, reserved


def record(
    account: str,
    description: str,
    chart: str,
    section: str | None,
    group: str | None,
    operation_type: str | None,
    cite: str,
    flags: tuple[bool, bool, bool],
    with_major: bool,
    placement_inferred: bool = False,
) -> dict:
    """Assemble one output record with a stable key order.

    ``placement_inferred`` means the CFR does not list the account in a chart, so its
    chart, section, group and operation type are copied from a related account.
    """
    major, nonmajor, reserved = flags
    out: dict = {
        "account": account,
        "description": description,
        "chart": chart,
        "section": section,
        "group": group,
        "operation_type": operation_type,
        "placement_inferred": placement_inferred,
    }
    if with_major:
        out["major_only"] = major
        out["nonmajor_only"] = nonmajor
    out["reserved"] = reserved
    out["cfr_cite"] = cite
    return out


class Trail:
    """Heading context while walking a chart: section, group levels, and O&M type."""

    def __init__(self) -> None:
        """Start with no chart and no heading state."""
        self.chart: str | None = None
        self.reset()

    def reset(self) -> None:
        """Clear all heading state (new chart or new numbered section)."""
        self.section: str | None = None
        self.base: str | None = None  # "a. steam production"
        self.sub: str | None = None  # "B.1. Natural Gas Production and Gathering"
        self.leaf: str | None = None  # unnumbered captions such as "Gas Fuels"
        self.op: str | None = None
        self.top_level = False
        self.items = False  # inside a sub-account list that follows an account text

    @property
    def group(self) -> str | None:
        """Join the group levels, skipping repeats."""
        parts: list[str] = []
        for part in (self.base, self.sub, self.leaf):
            if part and part not in parts:
                parts.append(part)
        return " / ".join(parts) or None

    def heading(self, text: str) -> None:
        """Update the trail from one ``HD1``/``HD2`` heading inside a chart."""
        low = text.lower().rstrip(".: ")
        self.items = low == "items"
        if self.items:
            return
        if low in ("operation", "maintenance"):
            self.op, self.leaf = low.capitalize(), None
        elif low in TOP_LEVEL_SECTIONS:
            self.reset()
            self.section, self.top_level = TOP_LEVEL_SECTIONS[low], True
        elif m := re.match(r"^[A-Z]\.\d+\.\s+(.+)$", text):  # "B.1. Products ..."
            self.sub, self.leaf, self.op = smart_title(m.group(1)), None, None
        elif m := re.match(r"^[a-z]\.\s+(.+)$", text):  # "a. steam production"
            self.base = smart_title(m.group(1))
            self.sub = self.leaf = self.op = None
        elif m := re.match(r"^\d+\.\s+(.+)$", text):  # "1. Utility Plant"
            title = text.rstrip(".: ")
            if self.top_level:
                self.base, self.sub, self.leaf, self.op = (
                    smart_title(m.group(1)),
                    None,
                    None,
                    None,
                )
            else:
                self.reset()
                self.section = title
        else:
            self.leaf, self.op = smart_title(text), None


def definition_only_accounts(
    root: ET.Element, listed: list[dict], cite: str, with_major: bool
) -> list[dict]:
    """Find accounts defined by an ``<HD5>`` heading but absent from the chart lists.

    Each is placed beside the highest-numbered listed account with the same integer part
    (``403.1`` beside ``403``).
    Accounts with no such neighbour are reported and omitted.
    """
    have = {r["account"] for r in listed}
    extra: list[dict] = []
    for hd in root.iter("HD5"):
        parsed = parse_account_line(text_of(hd), with_major)
        if parsed is None or parsed[0] in have or "-" in parsed[0]:
            continue
        account, desc, major, nonmajor, reserved = parsed
        base = account.split(".")[0]
        siblings = [
            r for r in listed
            if r["account"].split(".")[0] == base
            and account_sort_key(r["account"]) < account_sort_key(account)
        ]  # fmt: skip
        if not siblings:  # fall back to the nearest lower account in the same hundred
            siblings = [
                r for r in listed
                if r["account"].split(".")[0][0] == account[0]
                and account_sort_key(r["account"]) < account_sort_key(account)
            ]  # fmt: skip
            if siblings:
                logger.info(
                    f"{account} is in no chart list; placed beside lower account"
                )
        if not siblings:
            logger.info(f"{account} is defined in {cite} but is in no chart list")
            continue
        near = max(siblings, key=lambda r: account_sort_key(r["account"]))
        have.add(account)
        extra.append(
            record(
                account, desc, near["chart"], near["section"], near["group"],
                near["operation_type"], cite, (major, nonmajor, reserved), with_major,
                placement_inferred=True,
            )
        )  # fmt: skip
    return extra


def parse_extract_form(xml: str, part: str, with_major: bool) -> list[dict]:  # noqa: C901
    """Parse the chart-of-accounts ``<EXTRACT>`` blocks of Part 101 or Part 201."""
    root = ET.fromstring(xml)  # noqa: S314 (XML from the eCFR API over HTTPS)
    cite = f"18 CFR Part {part}"
    out: list[dict] = []
    trail = Trail()
    seen: set[str] = set()
    orphans: list[dict] = []

    def set_chart(title: str) -> bool:
        key = " ".join(title.lower().split())
        if key not in CHART_TITLES:
            return False
        trail.reset()
        trail.chart = CHART_TITLES[key]
        return True

    def own_text(el: ET.Element) -> str:
        """Title text of a heading, excluding the ``FP`` lines Part 101's ``HED1`` holds."""  # spellchecker:ignore
        parts = [el.text or ""]
        for child in el:
            if child.tag.startswith("FP"):
                break
            parts += ["".join(child.itertext()), child.tail or ""]
        return " ".join(" ".join(parts).split())

    def add_line(text: str) -> None:
        chart = trail.chart
        if chart is None:
            raise ValueError(f"Account line before any chart title: {text!r}")
        if reserved_range := expand_reserved_range(text):
            parsed_all = [(a, "[Reserved]", False, False, True) for a in reserved_range]
        else:
            one = parse_account_line(text, with_major)
            parsed_all = [one] if one else []
        for account, desc, major, nonmajor, reserved in parsed_all:
            key = f"{chart}|{account}"
            if key in seen:
                logger.info(f"Part {part} lists {account} twice in {chart}")
                continue
            seen.add(key)
            rec = record(
                account, desc, chart, trail.section, trail.group,
                trail.op, cite, (major, nonmajor, reserved), with_major,
            )  # fmt: skip
            out.append(rec)
            if trail.items:
                orphans.append(rec)

    done: set[int] = set()  # elements can be reached via a title and its container

    def walk(kids: list[ET.Element]) -> None:
        for kid in kids:
            if id(kid) in done:
                continue
            done.add(id(kid))
            if kid.tag in CHART_TAGS:
                if set_chart(own_text(kid)):
                    walk(list(kid))
                elif trail.chart is not None:
                    trail.heading(text_of(kid))
            elif kid.tag.startswith("FP") and trail.chart is not None:
                add_line(text_of(kid))

    # Chart titles can precede or sit inside an EXTRACT, so walk in document order.
    # The retained-earnings chart is in a malformed <P> that holds its own title.
    for el in root.iter():
        if (
            el.tag in CHART_TAGS
            and set_chart(own_text(el))
            or el.tag == "EXTRACT"
            or any(
                k.tag in CHART_TAGS and own_text(k).lower() in CHART_TITLES for k in el
            )
        ):
            walk(list(el))
    out.extend(definition_only_accounts(root, out, cite, with_major))
    # Sub-account lists ("Items") inherit the placement of their parent account.
    by_account = {r["account"]: r for r in out}
    for rec in orphans:
        parent = by_account.get(rec["account"].split(".")[0])
        if parent is None:
            raise ValueError(f"No parent account for sub-account {rec['account']}")
        for key in ("chart", "section", "group", "operation_type"):
            rec[key] = parent[key]
        rec["placement_inferred"] = True
    return out


def form6_chart(account: str) -> tuple[str, str]:
    """Return (chart, section) for a Part 352 account number."""
    number = account_sort_key(account)[0]
    for low, high, chart, section in FORM6_RANGES:
        if low <= number <= high:
            return chart, section
    raise ValueError(f"Form 6 account {account} is outside the known chart ranges")


def form6_groups(root: ET.Element) -> dict[str, tuple[str | None, str]]:
    """Map account -> (section, group) from the captions in Part 352's ``<EXTRACT>`` blocks.

    The balance sheet and income statement lists have no chart-title headings, so the
    captions (``Investments and Special Funds``, ``current liabilities``...) are the only
    source for groups.
    """
    placement: dict[str, tuple[str | None, str]] = {}
    for ex in root.iter("EXTRACT"):
        section, group = None, "Current Assets"
        for kid in ex:
            text = text_of(kid)
            if kid.tag in ("HD1", "HD2"):
                if "liabilities and stockholders" in text.lower():
                    section, group = "Liabilities and Stockholders' Equity", ""
                elif not text.lower().startswith("total"):
                    group = smart_title(text).replace("Discountinued", "Discontinued")
            elif kid.tag.startswith("FP") and not kid.tag.startswith("FP2"):
                parsed = parse_account_line(text, False)
                if parsed and group:
                    placement.setdefault(parsed[0].replace(".", "-"), (section, group))
    return placement


def parse_form6(xml: str) -> list[dict]:  # noqa: C901
    """Parse Part 352: ``<HD5>`` account headings, balance-sheet lines, property table."""
    cite = "18 CFR Part 352"
    root = ET.fromstring(xml)  # noqa: S314 (XML from the eCFR API over HTTPS)
    placement = form6_groups(root)
    found: dict[str, str] = {}
    # Balance sheet and income statement forms: <FP-n> lines inside <EXTRACT>.
    for fp in root.iter():
        if fp.tag.startswith("FP") and not fp.tag.startswith("FP2"):
            parsed = parse_account_line(text_of(fp), False)
            if parsed and not parsed[4]:
                found.setdefault(parsed[0].replace(".", "-"), parsed[1])
    # Carrier property table: gathering, trunk and general account numbers per title.
    for tr in root.iter("TR"):
        cells = [text_of(td) for td in tr.findall("TD")]
        if len(cells) == 4 and cells[3]:
            for acct in cells[:3]:
                if acct.isdigit():
                    found[acct] = cells[3].rstrip(".")
    # Sentence-case titles from the account definition headings take precedence.
    for hd in root.iter("HD5"):
        text = text_of(hd)
        m = re.match(r"^((?:\d+(?:[-.]\d+)?,\s*)*\d+(?:[-.]\d+)?)\s+(.+?)\.?$", text)
        if m and not m.group(2).startswith("Form of"):
            for acct in re.split(r",\s*", m.group(1)):
                found[acct] = m.group(2)
    out = []
    for acct in sorted(found, key=account_sort_key):
        chart, section = form6_chart(acct)
        placed_section, group = placement.get(acct, (None, None))
        inferred = False
        if acct not in placement and chart in ("balance_sheet", "income"):
            # Accounts defined only by <HD5> inherit the nearest lower placed account.
            lower = [
                a for a in placement if account_sort_key(a) < account_sort_key(acct)
            ]
            same = [a for a in lower if form6_chart(a)[0] == chart]
            if same:
                placed_section, group = placement[max(same, key=account_sort_key)]
                inferred = True
        section = placed_section or section
        out.append(
            record(
                acct, found[acct], chart, section, group, None, cite,
                (False, False, found[acct].lower().startswith("[reserved")), False,
                placement_inferred=inferred,
            )
        )  # fmt: skip
    return out


FORM60_CHARTS = {
    "balance_sheet": "balance_sheet",
    "service_company_property": "service_company_property",
    "income_statement": "income",
    "retained_earnings": "retained_earnings",
    "operating_revenue": "operating_revenue",
    "operation_and_maintenance_expense": "om_expenses",
}


def parse_form60(xml: str) -> list[dict]:  # noqa: C901
    """Parse Part 367: one record per ``Account N, Title`` section.

    Sections that cover a range of accounts (``Accounts 500-598, ...``) become a single
    range record only if no individual section exists for any account in the range.
    """
    root = ET.fromstring(xml)  # noqa: S314 (XML from the eCFR API over HTTPS)
    out: list[dict] = []
    ranges: list[tuple[int, int, dict]] = []
    for subpart in root.iter("DIV6"):
        chart_title = head_text(subpart).split("—", 1)[-1]
        chart = re.sub(r"[^a-z]+", "_", chart_title.lower()).strip("_")
        chart = chart.removesuffix("_chart_of_accounts").removesuffix("_accounts")
        chart = FORM60_CHARTS.get(chart, chart)

        def sections(node: ET.Element, group: str | None):
            for kid in node:
                if kid.tag == "DIV7":
                    yield from sections(kid, head_text(kid))
                elif kid.tag == "DIV8":
                    yield kid, group

        for sec, group in sections(subpart, None):
            title = head_text(sec)
            m = re.match(r"^§\s*(\S+)\s+Account,? (\d+(?:\.\d+)?), (.+?)\.?$", title)
            if m:
                number, account, desc = m.groups()
                out.append(
                    record(
                        account, desc, chart, None, group, None, f"18 CFR {number}",
                        (False, False, desc.lower().startswith("[reserved")), False,
                    )
                )  # fmt: skip
            elif m := re.match(r"^§\s*(\S+)\s+Accounts (\d+)-(\d+), (.+?)\.?$", title):
                number, lo, hi, desc = m.groups()
                rec = record(
                    f"{lo}-{hi}", desc, chart, None, group, None, f"18 CFR {number}",
                    (False, False, False), False,
                )  # fmt: skip
                # "Service companies must use accounts 500 through 598 in part 101".
                used = re.search(r"in part (\d+) of this chapter", text_of(sec))
                rec["uses_form"] = used and PART_TO_FORM.get(used.group(1))
                ranges.append((int(lo), int(hi), rec))
    for lo, hi, rec in ranges:
        covered = any(
            lo <= account_sort_key(r["account"])[0] <= hi
            for r in out
            if "-" not in r["account"]
        )
        if not covered:
            if not rec["uses_form"]:
                raise ValueError(f"Cannot tell which chart range {rec['account']} uses")
            out.append(rec)
    return out


SUB_ACCOUNT_RE = re.compile(r"^(\d+)\.\d+$")
HYPHEN_SUB_ACCOUNT_RE = re.compile(r"^(\d+)-\d+$")


def add_hierarchy(records: list[dict], form: str) -> list[dict]:
    """Add ``parent``, ``implied`` and (Form 60) ``uses_form`` to every record.

    A sub-account with a dotted suffix (``117.1``) belongs to its parent (``117``).
    Form 6 also writes sub-accounts with a hyphen (``19-5``).
    When the CFR lists sub-accounts but never lists the parent, an ``implied`` parent
    record (no description) is added just before its first sub-account, whose placement
    it takes, so that a reference to the parent resolves.
    """
    sub_re = HYPHEN_SUB_ACCOUNT_RE if form == "6" else SUB_ACCOUNT_RE
    listed = {r["account"] for r in records}
    out: list[dict] = []
    added: set[str] = set()
    for rec in records:
        m = sub_re.match(rec["account"])
        parent = m.group(1) if m else None
        if parent and parent not in listed and parent not in added:
            added.add(parent)
            stub = {**rec, "account": parent, "description": None, "reserved": False}
            stub["placement_inferred"] = True
            if "major_only" in rec:
                stub |= {"major_only": False, "nonmajor_only": False}
            out.append(finish(stub, form, None, True))
        out.append(finish(rec, form, parent, False))
    return out


def finish(rec: dict, form: str, parent: str | None, implied: bool) -> dict:
    """Return ``rec`` with the hierarchy fields in the documented key order."""
    keys = ["account", "description", "chart", "section", "group", "operation_type"]
    keys += ["placement_inferred"]
    if "major_only" in rec:
        keys += ["major_only", "nonmajor_only"]
    out = {k: rec[k] for k in keys} | {"reserved": rec["reserved"]}
    out |= {"parent": parent, "implied": implied}
    if form == "60":
        out["uses_form"] = rec.get("uses_form") if not implied else None
    out["cfr_cite"] = rec["cfr_cite"]
    return out


def same_accounts(old: dict, new: dict) -> bool:
    """Whether two compiled files differ in nothing but the eCFR date they came from."""

    def undated(compiled: dict) -> dict:
        metadata = compiled["metadata"].items()
        kept = {k: v for k, v in metadata if k not in ("ecfr_date", "ecfr_url")}
        return {**compiled, "metadata": kept}

    return undated(old) == undated(new)


def compile_accounts(
    forms: list[str],
    date: str | None = None,
    out_dir: Path | None = None,
    cache_dir: Path | None = None,
) -> None:
    """Compile ``accounts.json`` for each form from the eCFR text of its chart.

    A file is only rewritten if its accounts have changed, so ``ecfr_date`` is the date
    of the text they were first compiled from and not of the latest check.

    Args:
        forms: FERC form numbers to compile (``"1"``, ``"2"``, ``"6"``, ``"60"``).
        date: eCFR date (``YYYY-MM-DD``) to compile. Defaults to the latest.
        out_dir: Directory containing the ``fercN`` subdirectories to write.
            Defaults to ``package_data``.
        cache_dir: Where to cache downloaded XML. Defaults to a temporary directory.
    """
    out_dir = out_dir or pudl.PUDL_PACKAGE_DATA_PATH
    cache_dir = cache_dir or Path(tempfile.gettempdir()) / "ecfr_cache"
    date = date or latest_ecfr_date()
    cache_dir.mkdir(parents=True, exist_ok=True)
    for form in forms:
        part = FORM_TO_PART[form]
        cache = cache_dir / f"title18_part{part}_{date}.xml"
        if not cache.exists():
            cache.write_text(fetch_part_xml(date, part), encoding="utf-8")
        xml = cache.read_text(encoding="utf-8")
        if form == "6":
            data = parse_form6(xml)
        elif form == "60":
            data = parse_form60(xml)
        else:
            data = parse_extract_form(xml, part, with_major=True)
        for rec in data:
            rec["description"] = html.unescape(rec["description"])
        data = add_hierarchy(data, form)
        metadata = {
            "form": form,
            "format_version": FORMAT_VERSION,
            "source": f"18 CFR Part {part}",
            "ecfr_date": date,
            "ecfr_url": f"https://www.ecfr.gov/on/{date}/title-18/part-{part}",
        }
        path = out_dir / f"ferc{form}" / "accounts.json"
        compiled = {"metadata": metadata, "accounts": data}
        summary = f"ferc{form}: {len(data)} accounts from Part {part} as of {date}"
        if path.exists() and same_accounts(
            json.loads(path.read_text(encoding="utf-8")), compiled
        ):
            logger.info(f"{summary}, unchanged")
            continue
        write_compiled(path, AccountsFile.model_validate(compiled))
        logger.info(f"{summary}, written to {path}")
