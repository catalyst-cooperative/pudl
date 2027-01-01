"""Serve the notebook for exploring tests, so that the one for editing them can link to it.

The notebook for editing tests starts this in the background, in the same mode as itself. So if
that one was started with ``marimo edit``, then so is this one, and its code can be changed.
"""

import atexit
import functools
import os
import secrets
import socket
import subprocess
import sys
import threading
from pathlib import Path
from urllib.parse import urlencode

NOTEBOOK = Path(__file__).parent / "explore-quantile-tests.py"
FAVORITE_PORT = 2728
"""Use the same port if possible, so that links keep working after a restart."""


def find_port() -> int:
    """Find a port that nothing else is using."""
    for port in (FAVORITE_PORT, 0):  # 0 means any port that's free.
        with socket.socket() as test:
            if sys.platform != "win32":  # Don't wait for old connections to time out.
                test.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                test.bind(("127.0.0.1", port))
            except OSError:
                continue
            return test.getsockname()[1]
    raise RuntimeError("There are no free ports.")


@functools.cache  # One is enough.
def start_explorer(mode: str = "run") -> tuple[str, dict[str, str]]:
    """Start serving the notebook, and get its URL and what every link to it needs.

    Only this computer can open it. It stops when this process does.

    Args:
        mode: "run" shows it as an app that can't change any files. "edit" also allows
            changing and running any code, so that needs a password, which is in the links.
    """
    port = find_port()
    password = secrets.token_urlsafe(16) if mode == "edit" else ""
    # It keeps running for as long as we hold the other end of its standard input.
    server = subprocess.Popen(  # noqa: S603
        [sys.executable, __file__, mode, str(port)],
        stdin=subprocess.PIPE,
        text=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,  # So that Ctrl-C asks only marimo whether to stop.
    )
    # Other users can see the options of our commands, so don't put the password there.
    server.stdin.write(f"{password}\n")
    server.stdin.flush()
    atexit.register(server.terminate)
    # Look like an app at first in both modes.
    options = {"access_token": password, "view-as": "present"} if password else {}
    return f"http://127.0.0.1:{port}/", options


def get_explorer_link(
    table: str,
    column: str,
    group_by: str | None,
    test: str,
    category: str | None,
    mode: str = "run",
) -> str:
    """Get a link to one distribution. The notebook reads these from its address."""
    url, options = start_explorer(mode)
    location = {
        "table": table,
        "column": column,
        "group_by": group_by,
        "test": test,
        "category": category,
    }
    known = {name: value for name, value in location.items() if value is not None}
    return f"{url}?{urlencode({**options, **known})}"


def _stop_with_parent() -> None:
    """Wait until whatever started this has stopped, no matter how that happens."""
    sys.stdin.buffer.read()
    os._exit(0)


if __name__ == "__main__":
    from marimo._cli.cli import main

    mode, port = sys.argv[1:]
    password = sys.stdin.buffer.readline().decode().strip()
    threading.Thread(target=_stop_with_parent, daemon=True).start()
    options = ["--headless", "--host", "127.0.0.1", "--port", port]
    options += ["--token-password", password] if password else ["--no-token"]
    main([mode, *options, str(NOTEBOOK)])
