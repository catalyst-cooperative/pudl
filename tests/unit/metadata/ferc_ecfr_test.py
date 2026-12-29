"""Tests for reading one FERC account from 18 C.F.R. (``ferc_account_text``).

The text extraction is tested offline against small XML fragments shaped like the eCFR
output, and the command with the eCFR download stubbed out.
"""

import pytest
from click.testing import CliRunner
from pytest_mock import MockerFixture

from pudl.metadata.ferc import ecfr
from pudl.scripts.ferc_account_text import main

PART_XML = """<DIV5>
<P>Intro text.</P>
<HD5>10-5 Special deposits.
</HD5>
<P>Deposits of cash.</P>
<HD5>102, 152 Right of way.
</HD5></P>
<P>The cost of rights of way.</P>
<NOTE><P>Note: keep records.</P></NOTE>
<HD5>103, 153 Line pipe.
</HD5>
<P>Pipe.</P>
</DIV5>"""

PARENT_XML = """<DIV5>
<HD5>117.1 Gas stored-base gas.
</HD5>
<P>Base gas.</P>
<HD5>117.2 System balancing gas.
</HD5>
<P>Balancing gas.</P>
<HD5>118 Other.
</HD5>
</DIV5>"""

# Shared headings can list dotted accounts, and some sub-accounts are only list items.
LISTED_XML = """<DIV5>
<HD5>117, 167, 186.1 Asset retirement costs.
</HD5>
<P>Retirement costs.</P>
<HD5>351 Structures and improvements.
</HD5>
<P>This account shall be subdivided as follows:</P>
<EXTRACT>
<FP-1>351.1 Well structures.
</FP-1>
</EXTRACT>
<HD5>352 Wells.
</HD5>
</DIV5>"""

FORM60 = [
    {
        "account": "930.2",
        "implied": False,
        "parent": None,
        "cfr_cite": "18 CFR 367.9302",
    },
    {"account": "407", "implied": True, "parent": None, "cfr_cite": "18 CFR 367.4073"},
    {
        "account": "407.3",
        "implied": False,
        "parent": "407",
        "cfr_cite": "18 CFR 367.4073",
    },
    {
        "account": "407.4",
        "implied": False,
        "parent": "407",
        "cfr_cite": "18 CFR 367.4074",
    },
]


def test_account_text_stops_at_next_heading() -> None:
    text = ecfr.account_text(PART_XML, "10-5")
    assert text.splitlines()[0] == "10-5 Special deposits."
    assert "Deposits of cash." in text
    assert "Right of way" not in text


@pytest.mark.parametrize("account", ["102", "152"])
def test_account_text_finds_shared_heading_in_any_position(account: str) -> None:
    text = ecfr.account_text(PART_XML, account)
    assert "102, 152 Right of way." in text
    assert "keep records" in text
    assert "Line pipe" not in text


def test_parent_without_heading_prints_its_sub_accounts() -> None:
    text = ecfr.account_text(PARENT_XML, "117")
    assert "no heading of its own" in text
    assert "Base gas." in text and "Balancing gas." in text
    assert "Other." not in text


def test_account_text_finds_shared_heading_with_a_dotted_account() -> None:
    for account in ("117", "167", "186.1"):
        assert "Retirement costs." in ecfr.account_text(LISTED_XML, account)


def test_sub_account_without_heading_prints_its_parent() -> None:
    text = ecfr.account_text(LISTED_XML, "351.1")
    assert text.startswith("Account 351.1 is described under account 351:")
    assert "351.1 Well structures." in text
    assert "352 Wells" not in text


def test_sub_account_its_parent_does_not_mention_is_unknown() -> None:
    with pytest.raises(LookupError):
        ecfr.account_text(LISTED_XML, "351.9")


def test_account_text_raises_for_unknown_account() -> None:
    with pytest.raises(LookupError, match="999"):
        ecfr.account_text(PART_XML, "999")


def test_to_text_unescapes_and_drops_tags() -> None:
    assert ecfr.to_text("<P>a &amp; <I>b</I></P><P>c</P>") == "a & b\nc"


def test_form60_account_maps_to_its_section() -> None:
    assert ecfr.form60_sections("930.2", FORM60) == ["367.9302"]


def test_form60_implied_parent_maps_to_its_sub_accounts_sections() -> None:
    assert ecfr.form60_sections("407", FORM60) == ["367.4073", "367.4074"]


def test_form60_unknown_account_raises() -> None:
    with pytest.raises(LookupError, match="999"):
        ecfr.form60_sections("999", FORM60)


def test_command_prints_account_text(mocker: MockerFixture) -> None:
    calls = []

    def fake_fetch(date: str, part: str, section: str | None = None) -> str:
        calls.append((date, part, section))
        return PART_XML

    mocker.patch.object(ecfr, "fetch_part_xml", fake_fetch)
    result = CliRunner().invoke(main, ["6", "10-5", "--date", "2026-01-02"])
    assert result.exit_code == 0, result.output
    assert "Deposits of cash." in result.output
    assert calls == [("2026-01-02", "352", None)]


def test_command_fetches_the_form60_section(mocker: MockerFixture) -> None:
    calls = []

    def fake_fetch(date: str, part: str, section: str | None = None) -> str:
        calls.append((part, section))
        return "<P>Miscellaneous general expenses.</P>"

    mocker.patch.object(ecfr, "fetch_part_xml", fake_fetch)
    result = CliRunner().invoke(main, ["60", "930.2", "--date", "2026-01-02"])
    assert result.exit_code == 0, result.output
    assert "Miscellaneous general expenses." in result.output
    assert calls == [("367", "367.9302")]


def test_command_reports_an_unknown_account(mocker: MockerFixture) -> None:
    mocker.patch.object(ecfr, "fetch_part_xml", lambda *args, **kwargs: PART_XML)
    result = CliRunner().invoke(main, ["6", "999", "--date", "2026-01-02"])
    assert result.exit_code != 0
    assert "999" in result.output


def test_get_decodes_the_body_as_utf8(mocker: MockerFixture) -> None:
    class FakeResponse:
        content = "§ 367.9302".encode()
        text = "Â§ 367.9302"  # what response.text yields without a declared charset

        def raise_for_status(self) -> None:
            pass

    mocker.patch.object(ecfr.requests, "get", lambda *args, **kwargs: FakeResponse())
    assert (
        ecfr._get("https://www.ecfr.gov/api/versioner/v1/titles.json") == "§ 367.9302"
    )
