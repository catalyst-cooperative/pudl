"""Tests for keeping the addresses of the old Sphinx docs working."""

import pytest

from pudl.docs.legacy_urls import write_legacy_urls


def test_write_legacy_urls(tmp_path):
    for page in ["data_access", "autoapi/pudl/index", "autoapi/pudl/helpers"]:
        path = tmp_path / page
        path.parent.mkdir(parents=True, exist_ok=True)
        path.with_suffix(".html").write_text(f"{page} html")
        path.with_suffix(".md").write_text(f"{page} markdown")

    write_legacy_urls(tmp_path)

    def read(path: str) -> str:
        return (tmp_path / path).read_text()

    assert read("data_access.html") == "data_access html"
    assert read("data_access.html.md") == "data_access markdown"
    assert read("autoapi/pudl/index.html") == "autoapi/pudl/index html"
    assert read("autoapi/pudl/index.html.md") == "autoapi/pudl/index markdown"
    assert 'href="../helpers.html"' in read("autoapi/pudl/helpers/index.html")
    assert read("autoapi/pudl/helpers/index.html.md") == "autoapi/pudl/helpers markdown"


def test_write_legacy_urls_without_a_site(tmp_path):
    with pytest.raises(FileNotFoundError, match="No API reference"):
        write_legacy_urls(tmp_path)
