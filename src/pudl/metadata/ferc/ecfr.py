"""Fetch text of 18 C.F.R. from the eCFR versioner API, and read one account from it.

Each FERC form that PUDL covers has its own chart of accounts, defined in a different
part of 18 C.F.R.:

* Form 1 (electric): Part 101
* Form 2 (natural gas): Part 201
* Form 6 (oil pipelines): Part 352
* Form 60 (service companies): Part 367
"""

import html
import json
import re

import requests

import pudl

ECFR_API = "https://www.ecfr.gov/api/versioner/v1"
FORM_TO_PART = {"1": "101", "2": "201", "6": "352", "60": "367"}
PART_TO_FORM = {part: form for form, part in FORM_TO_PART.items()}


def _get(url: str) -> str:
    """GET a URL from the eCFR API and return its text.

    ``requests`` sends the ``Accept-Encoding: gzip`` header the API requires and
    decompresses the response. The body is always UTF-8, but a section response does not
    say so, and ``response.text`` would then guess Latin-1 and garble ``§``.
    """
    response = requests.get(url, timeout=180)
    response.raise_for_status()
    return response.content.decode("utf-8")


def latest_ecfr_date() -> str:
    """Return the most recent date for which eCFR title 18 text is available."""
    titles = json.loads(_get(f"{ECFR_API}/titles.json"))["titles"]
    return next(t["up_to_date_as_of"] for t in titles if t["number"] == 18)


def fetch_part_xml(date: str, part: str, section: str | None = None) -> str:
    """Download eCFR XML for a whole part or a single section of title 18."""
    url = f"{ECFR_API}/full/{date}/title-18.xml?part={part}"
    if section:
        url += f"&section={section}"
    return _get(url)


def to_text(fragment: str) -> str:
    """Convert an eCFR XML fragment to plain text, keeping paragraph breaks."""
    fragment = re.sub(r"</(P|FP[^>]*|HD\d|NOTE|CITA|TR)>", "\n", fragment)
    fragment = re.sub(r"<[^>]+>", "", fragment)
    lines = [" ".join(line.split()) for line in html.unescape(fragment).splitlines()]
    return "\n".join(line for line in lines if line)


def section_text(xml: str, start: int, through_lists: bool = False) -> str:
    """Return the text from the heading at offset ``start`` to the next heading.

    An ``<EXTRACT>`` block may start the next chart, so it ends the text too, unless
    ``through_lists`` is set to keep the lists of sub-accounts such blocks also hold.
    """
    stop = r"<HD5>|<DIV\d" if through_lists else r"<HD5>|<EXTRACT|<DIV\d"
    end = re.compile(stop).search(xml, start + 5)
    return to_text(xml[start : end.start() if end else len(xml)])


def account_text(xml: str, account: str) -> str:
    """Return the text under the heading for ``account`` in Part 101, 201 or 352 XML.

    A parent account that the CFR defines only through its sub-accounts (``117`` for
    ``117.1`` to ``117.4``) has no heading of its own; the text of its sub-accounts is
    returned instead, after a line saying so.

    Raises:
        LookupError: If the part has no heading for the account or its sub-accounts.
    """
    # Headings look like "<HD5>182.3 Other regulatory assets.</HD5>" or, in Part 352,
    # "<HD5>117, 167, 186.1 Asset retirement costs.</HD5>" where accounts share one text.
    number = r"\d+(?:[-.]\d+)?"

    def find_heading(acct: str) -> re.Match[str] | None:
        return re.search(
            rf"<HD5>\s*(?:{number},\s*)*{re.escape(acct)}(?:,\s*{number})*\s", xml
        )

    match = find_heading(account)
    if match is not None:
        return section_text(xml, match.start())
    children = re.compile(r"<HD5>\s*" + re.escape(account) + r"[.-]\d+\s")
    starts = [m.start() for m in children.finditer(xml)]
    if not starts:
        # "351.1 Well structures" is only a line in the text of account 351.
        parent = re.split(r"[.-]", account)[0]
        match = find_heading(parent) if parent != account else None
        text = section_text(xml, match.start(), through_lists=True) if match else ""
        if re.search(rf"^{re.escape(account)}\s", text, re.MULTILINE):
            return f"Account {account} is described under account {parent}:\n\n{text}"
        raise LookupError(f"The part has no text for account {account}.")
    texts = [section_text(xml, start) for start in starts]
    return (
        f"Account {account} has no heading of its own; its sub-accounts:\n\n"
        + "\n\n".join(texts)
    )


def form60_sections(account: str, records: list[dict]) -> list[str]:
    """Return the Part 367 section(s) that define a Form 60 account.

    Part 367 has one eCFR section per account, recorded as ``cfr_cite`` in
    ``ferc60/accounts.json``. An implied parent (``407``) has no section of its own, so
    its sub-accounts' sections are returned.

    Args:
        account: Form 60 account number, such as ``930.2``.
        records: The ``accounts`` in ``package_data/ferc60/accounts.json``.

    Raises:
        LookupError: If the account is not in the chart.
    """
    for rec in records:
        if rec["account"] == account and not rec["implied"]:
            return [rec["cfr_cite"].removeprefix("18 CFR ")]
    children = [
        r["cfr_cite"].removeprefix("18 CFR ") for r in records if r["parent"] == account
    ]
    if not children:
        raise LookupError(f"Account {account} is not in the Form 60 chart.")
    return children


def fetch_account_text(form: str, account: str, date: str | None = None) -> str:
    """Download and return the eCFR text of one account in a form's chart of accounts.

    Args:
        form: FERC form number: ``"1"``, ``"2"``, ``"6"`` or ``"60"``.
        account: Account number, such as ``182.3`` or (Form 6) ``19-5``.
        date: eCFR date (``YYYY-MM-DD``). Defaults to the latest available.

    Raises:
        LookupError: If the form's chart has no such account.
    """
    date = date or latest_ecfr_date()
    part = FORM_TO_PART[form]
    if form != "60":
        return account_text(fetch_part_xml(date, part), account)
    path = pudl.PUDL_PACKAGE_DATA_PATH / "ferc60" / "accounts.json"
    records = json.loads(path.read_text(encoding="utf-8"))["accounts"]
    return "\n".join(
        to_text(fetch_part_xml(date, part, section))
        for section in form60_sections(account, records)
    )
