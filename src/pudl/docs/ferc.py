"""Prepare the compiled FERC metadata for rendering in the documentation.

The data dictionary pages for each FERC form are generated from the compiled
``schedules.json`` and ``accounts.json`` files at docs build time, so the JSON files
remain the only copy of the metadata. This module turns the records into the RST
fragments and anchors the page template needs. Every schedule and account gets its own
label, e.g. ``ferc1-schedule-204`` and ``ferc1-account-101.1``, so it can be linked
individually. Sphinx writes the dots and underscores in a label as hyphens in the HTML
anchor (``#ferc1-account-101-1``).
"""

import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pudl.logging_helpers
from pudl import PUDL_DOCS_PATH
from pudl.docs.templates import get_environment
from pudl.metadata.classes import all_resources
from pudl.metadata.ferc import FERC_FORMS, load_compiled_metadata

logger = pudl.logging_helpers.get_logger(__name__)

PREVIEW_URL = "https://data.catalyst.coop/preview"
"""Base URL of the PUDL Data Viewer table previews."""

ECFR_URL = "https://www.ecfr.gov/current/title-18"
"""Base URL of Title 18 of the eCFR."""

CHART_TITLES = {
    "balance_sheet": "Balance sheet",
    "carrier_property": "Carrier property",
    "electric_plant": "Electric plant",
    "gas_plant": "Gas plant",
    "income": "Income",
    "om_expenses": "Operation and maintenance expenses",
    "operating_expenses": "Operating expenses",
    "operating_revenue": "Operating revenue",
    "retained_earnings": "Retained earnings",
    "retained_income": "Retained income",
    "service_company_property": "Service company property",
}
"""Display titles for the charts of accounts, which are keyed by snake case names."""


def account_label(form: str, account: str) -> str:
    """Return the label of an account's anchor."""
    return f"ferc{form}-account-{account}"


def schedule_label(form: str, rec: dict) -> str:
    """Return the label of a schedule's anchor.

    The label uses the page the schedule starts on. FERC reuses the pages of schedules it
    drops, so a dropped schedule's label also has its final report year. Form 714's list
    of schedules is the only schedule with no page.
    """
    label = f"ferc{form}-schedule-{rec['page'] or 'list'}"
    if rec["final_report_year"]:
        label += f"-{rec['final_report_year']}"
    return label


def schedule_title(rec: dict) -> str:
    """Return a schedule's title, with the name or page number the form gives it."""
    title = rst_escape(rec["title"])
    if name := rec["schedule"]:
        # Form 714's names already contain the word (Part II - Schedule 1).
        title = f"{name if 'Schedule' in name else f'Schedule {name}'}: {title}"
    elif rec["page"]:
        title = f"Page {rec['page']}: {title}"
    if rec["final_report_year"]:
        title += f" (dropped after {rec['final_report_year']})"
    return title


def rst_escape(text: str | None) -> str:
    """Escape RST inline markup characters and collapse whitespace."""
    if not text:
        return ""
    return re.sub(r"([\\*`|_])", r"\\\1", " ".join(text.split()))


def heading(text: str, char: str) -> str:
    """Return an RST heading with an underline as long as its text."""
    return f"{text}\n{char * len(text)}"


def cfr_url(cite: str) -> str | None:
    """Return the eCFR URL for a citation like ``18 CFR Part 101`` or ``18 CFR 367.1010``."""
    if match := re.fullmatch(r"18 CFR Part (\d+)", cite):
        return f"{ECFR_URL}/part-{match[1]}"
    if match := re.fullmatch(r"18 CFR (\d+\.\d+)", cite):
        return f"{ECFR_URL}/section-{match[1]}"
    return None


def _link(text: str, url: str) -> str:
    return f"`{text} <{url}>`__"


def _ref(text: str, label: str) -> str:
    return f":ref:`{text} <{label}>`"


def _cite_link(cite: str) -> str:
    url = cfr_url(cite)
    return _link(cite, url) if url else rst_escape(cite)


def _account_details(form: str, rec: dict, show_cite: bool) -> str:
    """Summarize the flags of an account record as one RST line."""
    notes = []
    if rec.get("uses_form"):
        other = rec["uses_form"]
        notes.append(
            f"Defined by the {_ref(f'Form {other} chart', f'ferc{other}-accounts')}"
        )
    if rec["implied"]:
        notes.append("Not listed on its own in the CFR")
    if rec["parent"]:
        notes.append(
            f"Sub-account of {_ref(rec['parent'], account_label(form, rec['parent']))}"
        )
    if rec["reserved"]:
        notes.append("Reserved")
    if rec.get("major_only"):
        notes.append("Major respondents only")
    if rec.get("nonmajor_only"):
        notes.append("Non-major respondents only")
    if rec["operation_type"]:
        notes.append(rec["operation_type"])
    if show_cite:
        notes.append(_cite_link(rec["cfr_cite"]))
    return "; ".join(notes)


def _charts(form: str, accounts: list[dict]) -> list[dict[str, Any]]:
    """Group the accounts by chart, in order of appearance."""
    charts: dict[str, list[dict]] = {}
    for rec in accounts:
        charts.setdefault(rec["chart"], []).append(rec)
    out = []
    for key, recs in charts.items():
        cites = sorted({rec["cfr_cite"] for rec in recs})
        title = CHART_TITLES.get(key, key.replace("_", " ").capitalize())
        out.append(
            {
                "heading": heading(title, "^"),
                "count": len(recs),
                # One citation per chart is stated once; otherwise list it per account.
                "cite": _cite_link(cites[0]) if len(cites) == 1 else None,
                "rows": [
                    {
                        "label": account_label(form, rec["account"]),
                        "account": rst_escape(rec["account"]),
                        "description": rst_escape(rec["description"]) or "—",
                        "section": rst_escape(rec["section"]) or "—",
                        "group": rst_escape(rec["group"]) or "—",
                        "details": _account_details(form, rec, show_cite=len(cites) > 1)
                        or "—",
                    }
                    for rec in recs
                ],
            }
        )
    return out


def _account_refs(form: str, accounts: list[str], known: set[str]) -> str:
    missing = sorted(set(accounts) - known)
    if missing:
        raise ValueError(f"Form {form} refers to accounts not in its chart: {missing}")
    return ", ".join(_ref(acct, account_label(form, acct)) for acct in accounts)


def _schedules(
    form: str,
    schedules: list[dict],
    accounts: dict[str, set[str]],
    pudl_ref_names: Mapping[str, str],
) -> list[dict[str, Any]]:
    out = []
    for rec in schedules:
        pudl_tables = {*rec["pudl_tables"], *rec["derived_pudl_tables"]}
        unknown = sorted(pudl_tables - set(pudl_ref_names))
        if unknown:
            raise ValueError(f"{schedule_title(rec)} has unknown tables: {unknown}")
        other = {
            other_form: _account_refs(
                other_form, accts, accounts.get(other_form, set())
            )
            for other_form, accts in rec["other_form_accounts"].items()
        }
        out.append(
            {
                "label": schedule_label(form, rec),
                "heading": heading(schedule_title(rec), "^"),
                # Forms 1, 2 and 6 name their schedules by page, so don't repeat it.
                "page": rec["page"]
                if rec["schedule"] and rec["schedule"] != rec["page"]
                else None,
                "description": rst_escape(rec["description"]),
                "pudl_tables": ",\n".join(
                    _ref(name, pudl_ref_names[name]) for name in rec["pudl_tables"]
                ),
                "derived_pudl_tables": ",\n".join(
                    _ref(name, pudl_ref_names[name])
                    for name in rec["derived_pudl_tables"]
                ),
                "xbrl_tables": ",\n".join(
                    _link(name, f"{PREVIEW_URL}/ferc{form}_xbrl/{name}")
                    for name in rec["xbrl_tables"]
                ),
                "dbf_tables": ",\n".join(
                    _link(name, f"{PREVIEW_URL}/ferc{form}_dbf/{name}")
                    for name in rec["dbf_tables"]
                ),
                "accounts": _account_refs(form, rec["ferc_accounts"], accounts[form])
                if rec["ferc_accounts"]
                else "",
                "other_form_accounts": {
                    f"Form {other_form} accounts": refs
                    for other_form, refs in other.items()
                },
            }
        )
    return out


def form_page_context(form: str, pudl_ref_names: Mapping[str, str]) -> dict[str, Any]:
    """Build the template context for one FERC form's schedules and accounts page.

    Args:
        form: The form number, e.g. ``"1"`` or ``"714"``.
        pudl_ref_names: Map from PUDL table name to its Sphinx reference label.

    Raises:
        ValueError: If a schedule refers to a PUDL table or account that doesn't exist,
            so that a stale reference fails the docs build instead of rendering a dead
            link.
    """
    source = f"ferc{form}"
    schedules = load_compiled_metadata(source, "schedules")
    accounts = load_compiled_metadata(source, "accounts")
    # Accounts of every form, since schedules can cite accounts of another form's chart.
    known = {
        other: {
            rec["account"] for rec in load_compiled_metadata(f"ferc{other}", "accounts")
        }
        for other in {form, *(f for s in schedules for f in s["other_form_accounts"])}
    }
    return {
        "form": form,
        "title": f"FERC Form {form} Schedules and Accounts",
        "schedules": _schedules(form, schedules, known, pudl_ref_names),
        "schedule_count": len(schedules),
        "dropped_count": sum(1 for rec in schedules if rec["final_report_year"]),
        "charts": _charts(form, accounts),
        "account_count": len(accounts),
    }


def ferc_page_paths(docs_dir: Path = PUDL_DOCS_PATH) -> list[Path]:
    """Return the paths of the generated schedule and account pages.

    Args:
        docs_dir: The documentation source directory.

    Returns:
        One path per form in :data:`pudl.metadata.ferc.FERC_FORMS`, in the same order.
        The files need not exist yet.
    """
    return [
        docs_dir / "data_dictionaries" / f"ferc{form}_schedules_accounts.rst"
        for form in FERC_FORMS
    ]


def ferc_schedules_accounts_to_rst(docs_dir: Path = PUDL_DOCS_PATH) -> None:
    """Write a page of schedules and accounts for every FERC form.

    Args:
        docs_dir: The documentation source directory. It must contain the
            ``ferc_schedules_accounts.rst.jinja`` template and an existing
            ``data_dictionaries/`` output directory.

    Raises:
        ValueError: If a schedule refers to a table or account that doesn't exist.
    """
    logger.info("Exporting FERC schedule and account metadata to RST.")
    # The template produces RST, not HTML, so escaping would corrupt it.
    env = get_environment(docs_dir / "templates", autoescape=False, trim_blocks=True)
    template = env.get_template("ferc_schedules_accounts.rst.jinja")
    pudl_ref_names = {res.name: res.sphinx_ref_name for res in all_resources()}
    for form, path in zip(FERC_FORMS, ferc_page_paths(docs_dir), strict=True):
        context = form_page_context(form, pudl_ref_names)
        path.write_text(template.render(**context), encoding="utf-8")
