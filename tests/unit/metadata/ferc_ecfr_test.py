"""Tests for downloading 18 C.F.R. from the eCFR API."""

from pytest_mock import MockerFixture

from pudl.metadata.ferc import ecfr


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
