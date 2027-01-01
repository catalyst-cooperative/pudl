"""Tests of how the main notebook starts and links to the one for exploring tests."""

import socket
import subprocess
import urllib.error
import urllib.request
from urllib.parse import parse_qs, urlsplit

import pytest
from conftest import is_up, use_modules_from, wait_for


@pytest.fixture
def server(project):
    """The module, which starts the project's copy of the notebook."""
    with use_modules_from(project.notebooks):
        import explorer_server  # noqa: PLC0415

        yield explorer_server


def test_links_leave_out_what_is_missing(server, mocker):
    """Tests don't always have groups or categories."""
    options = {"access_token": "secret"}
    mocker.patch.object(server, "start_explorer", return_value=("http://x/", options))
    link = server.get_explorer_link("t", "c", None, "a & b", None, mode="edit")
    assert parse_qs(urlsplit(link).query) == {
        "table": ["t"],
        "column": ["c"],
        "test": ["a & b"],
        "access_token": ["secret"],
    }


def test_find_port(server, mocker):
    """If the usual port is busy, use another one."""
    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        favorite = busy.getsockname()[1]
        mocker.patch.object(server, "FAVORITE_PORT", favorite)
        assert server.find_port() != favorite
    assert server.find_port() == favorite


def get_status(url: str) -> int:
    """Try to open a page."""
    # The password only has to be in the first link, because marimo saves it in a cookie.
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor())
    try:
        with opener.open(url, timeout=10) as response:
            # Without the password, marimo shows a page that asks for it.
            return 401 if "/auth/login" in response.url else response.status
    except urllib.error.HTTPError as error:
        return error.code


@pytest.mark.parametrize("mode", ["run", "edit"])
def test_start_explorer(server, mocker, mode):
    """Editing needs a password, and the server stops when nothing needs it anymore."""
    start = mocker.spy(subprocess, "Popen")
    url, options = server.start_explorer(mode)
    process = start.spy_return
    try:
        assert urlsplit(url).hostname == "127.0.0.1"
        wait_for(lambda: is_up(url), url, 60)
        assert server.start_explorer(mode)[0] == url  # It only starts one.
        if mode == "run":
            assert options == {}
            assert get_status(url) == 200
        else:
            password = options["access_token"]
            assert get_status(url) == 401
            assert get_status(f"{url}?access_token={password}") == 200
            assert not any(password in word for word in process.args)
        process.stdin.close()  # This is what happens when the main notebook stops.
        assert process.wait(10) == 0
    finally:
        process.kill()
