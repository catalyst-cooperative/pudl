"""Tests for preparing the compiled FERC metadata for the documentation."""

import pytest

from pudl.metadata.ferc import FERC_FORMS, load_compiled_metadata
from pudl.metadata.ferc.docs import cfr_url, form_page_context, rst_escape
from pudl.metadata.resources import RESOURCE_METADATA

PUDL_REF_NAMES = {name: name for name in RESOURCE_METADATA}


@pytest.mark.parametrize("form", FERC_FORMS)
def test_form_page_context_labels_are_unique(form):
    """Every schedule and account gets exactly one link target."""
    context = form_page_context(form, PUDL_REF_NAMES)
    schedule_labels = [s["label"] for s in context["schedules"]]
    account_labels = [r["label"] for c in context["charts"] for r in c["rows"]]
    assert len(schedule_labels) == context["schedule_count"] > 0
    assert len(schedule_labels) == len(set(schedule_labels))
    assert len(account_labels) == context["account_count"]
    assert len(account_labels) == len(set(account_labels))
    assert all(label.startswith(f"ferc{form}-") for label in schedule_labels)


@pytest.mark.parametrize("form", FERC_FORMS)
def test_form_page_context_has_accounts_only_where_charted(form):
    """Form 714 has no chart of accounts, so its page has no accounts section."""
    context = form_page_context(form, PUDL_REF_NAMES)
    assert bool(context["charts"]) == bool(
        load_compiled_metadata(f"ferc{form}", "accounts")
    )


def test_reused_pages_have_their_own_labels_and_titles():
    """A dropped schedule is distinguished from the current one on the same page."""
    schedules = {
        s["label"]: s["heading"].splitlines()[0]
        for s in form_page_context("1", PUDL_REF_NAMES)["schedules"]
    }
    assert "dropped" not in schedules["ferc1-schedule-429"]
    assert schedules["ferc1-schedule-429-2001"].endswith("(dropped after 2001)")


@pytest.mark.parametrize(
    ("form", "label", "title", "page"),
    [
        ("1", "ferc1-schedule-204", "Schedule 204: ", None),
        ("60", "ferc60-schedule-101", "Schedule I: ", "101"),
        ("60", "ferc60-schedule-2", "Page 2: ", None),
        ("714", "ferc714-schedule-2", "Part II - Schedule 1: ", "2"),
        ("714", "ferc714-schedule-list", "List of Schedules", None),
    ],
)
def test_schedules_use_the_names_on_the_form(form, label, title, page):
    """Titles use the form's own names, and pages are given where they differ."""
    schedules = {
        s["label"]: s for s in form_page_context(form, PUDL_REF_NAMES)["schedules"]
    }
    assert schedules[label]["heading"].startswith(title)
    assert schedules[label]["page"] == page


def test_form_page_context_rejects_unknown_pudl_tables():
    """A schedule that cites a renamed PUDL table fails instead of linking nowhere."""
    with pytest.raises(ValueError, match="unknown tables"):
        form_page_context("1", {})


def test_rst_escape():
    """Markup characters are escaped and whitespace is collapsed."""
    assert rst_escape("a *b*  `c`\n| d_") == r"a \*b\* \`c\` \| d\_"
    assert rst_escape(None) == ""


def test_cfr_url():
    """Part and section citations map to eCFR URLs, and others to nothing."""
    base = "https://www.ecfr.gov/current/title-18"
    assert cfr_url("18 CFR Part 101") == f"{base}/part-101"
    assert cfr_url("18 CFR Part 201") == f"{base}/part-201"
    assert cfr_url("18 CFR 367.1010") == f"{base}/section-367.1010"
    assert cfr_url("see the regulation") is None
