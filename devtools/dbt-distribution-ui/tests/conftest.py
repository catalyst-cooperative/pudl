"""What the notebooks' tests have in common. See README.md for how to run them.

Nothing here can change the real dbt project or the real unsaved edits. The notebooks run from
copies in a temporary directory, which only know about a small dbt project next to them.
"""

import base64
import contextlib
import importlib.util
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import urlencode

import numpy as np
import polars as pl
import pytest
import yaml
from websockets.sync.client import connect

NOTEBOOKS = Path(__file__).parent.parent
ROOT = NOTEBOOKS.parent.parent
STYLESHEET = "src/pudl/viz/notebook.css"
EDITOR = "dbt-distribution-ui.py"
EXPLORER = "explore-quantile-tests.py"
# What the notebooks need, and the Python modules that they import
FILES = [path for path in NOTEBOOKS.iterdir() if path.suffix in (".py", ".js", ".css")]
MODULES = [path.stem for path in FILES if path.suffix == ".py" and "-" not in path.stem]

TABLE = "out_eia923__fuel_receipts_costs"
COLUMN = "fuel_mmbtu_per_unit"
GROUPED_TEST = f"{TABLE}__{COLUMN}__energy_source_code__quantiles"
UNGROUPED_TEST = f"{TABLE}__sulfur_content_pct__fuel_received_units__quantiles"
TABLE_WITHOUT_YEARS = "core_eia__entity_plants"

sys.path.insert(0, str(NOTEBOOKS))  # So that tests can import the modules


def pytest_addoption(parser):
    """Add an option for also checking the notebooks with our real tests and data."""
    parser.addoption(
        "--real-data",
        action="store_true",
        help="Also try every quantile test in dbt, using the data in $PUDL_OUTPUT.",
    )


def pytest_configure(config):
    """Describe our marker."""
    config.addinivalue_line("markers", "real_data: needs --real-data and $PUDL_OUTPUT")


def pytest_collection_modifyitems(config, items):
    """Skip the tests that need real data, unless someone asked for them."""
    if not config.getoption("--real-data"):
        for item in items:
            if item.get_closest_marker("real_data"):
                item.add_marker(pytest.mark.skip(reason="needs --real-data"))


# ------------------------------------ A small project ------------------------------------


def make_fuel_receipts() -> pl.DataFrame:
    """Make up monthly deliveries of 3 fuels to 12 plants over 10 years."""
    rng = np.random.default_rng(0)
    fuels = pl.DataFrame(
        {
            "energy_source_code": ["BIT", "NG", "WC"],
            "typical": [24.0, 1.03, 13.0],
            "spread": [1.2, 0.01, 2.0],
        }
    )
    plants = pl.DataFrame({"plant_id_eia": range(1, 13)}).with_columns(
        plant_name_eia=pl.format("Plant {}", "plant_id_eia"),
        state=pl.Series(["CO", "TX", "OH"] * 4),
    )
    months = pl.DataFrame({"year": range(2016, 2026)}).join(
        pl.DataFrame({"month": range(1, 13)}), how="cross"
    )
    data = fuels.join(plants, how="cross").join(months, how="cross")
    n = len(data)
    noise = pl.Series(rng.normal(size=n).clip(-3, 3))
    return data.select(
        "energy_source_code",
        "plant_id_eia",
        "plant_name_eia",
        "state",
        report_date=pl.date("year", "month", 1),
        fuel_mmbtu_per_unit=pl.col("typical") + pl.col("spread") * noise,
        fuel_received_units=pl.Series(rng.lognormal(3, 1, size=n)),
        # Some aren't reported.
        sulfur_content_pct=pl.Series(rng.lognormal(0, 0.5, size=n))
        * pl.Series(rng.random(n) > 0.1),
    )


def make_plants() -> pl.DataFrame:
    """Make up a table that has no years."""
    rng = np.random.default_rng(1)
    return pl.DataFrame(
        {
            "plant_id_eia": range(1, 301),
            "latitude": rng.normal(39, 5, size=300).clip(25, 49),
        }
    )


def limit(quantile: float, low: float | None = None, high: float | None = None) -> dict:
    """Make one constraint."""
    limits = {"min_value": low, "max_value": high}
    return {"quantile": quantile} | {k: v for k, v in limits.items() if v is not None}


SCHEMAS = {
    ("eia923", TABLE): {
        COLUMN: {
            "name": GROUPED_TEST,
            "description": "Heat content depends on the fuel.",
            "arguments": {
                "weight_column": "fuel_received_units",
                "group_by": "energy_source_code",
                "constraints": {
                    "BIT": [limit(0.05, 20), limit(0.5, 22, 26), limit(0.95, None, 28)],
                    "NG": [limit(0.05, 1), limit(0.95, None, 1.06)],
                    "WC": [limit(0.5, 14)],  # This fails.
                },
            },
        },
        "sulfur_content_pct": {
            "name": UNGROUPED_TEST,
            "arguments": {
                "weight_column": "fuel_received_units",
                "row_condition": "sulfur_content_pct <> 0",
                "constraints": [limit(0.05, 0.2), limit(0.95, None, 4)],
            },
        },
    },
    ("eia", TABLE_WITHOUT_YEARS): {
        "latitude": {
            "name": f"{TABLE_WITHOUT_YEARS}__latitude__quantiles",
            "arguments": {"constraints": [limit(0.5, 30, 45)]},
        }
    },
}


class Project:
    """Copies of the notebooks, with a dbt project and some data for them to use."""

    def __init__(self, root: Path):
        """Write all of the files, and commit them to a new git repository."""
        self.root = root
        self.dbt = root / "dbt"
        self.output = root / "output"
        self.notebooks = root / "notebooks"
        self.drafts = self.notebooks / "drafts.json"
        self.environment = {
            "PUDL_INPUT": str(root / "input"),
            "PUDL_OUTPUT": str(self.output),
        }
        parquet = self.output / "parquet"
        parquet.mkdir(parents=True)
        make_fuel_receipts().write_parquet(parquet / f"{TABLE}.parquet")
        make_plants().write_parquet(parquet / f"{TABLE_WITHOUT_YEARS}.parquet")
        for (source, table), columns in SCHEMAS.items():
            schema = {
                "name": table,
                "columns": [
                    {
                        "name": name,
                        "data_tests": [{"expect_quantile_constraints": test}],
                    }
                    for name, test in columns.items()
                ],
            }
            path = self.dbt / "schema_inputs/pudl" / source / table / "schema.human.yml"
            path.parent.mkdir(parents=True)
            sources = {"sources": [{"name": "pudl", "tables": [schema]}]}
            path.write_text(yaml.safe_dump(sources, sort_keys=False))
            generated = self.dbt / "models/pudl" / source / table / "schema.yml"
            generated.parent.mkdir(parents=True)
            generated.write_text("version: 2\n")
        self.git("init", "--quiet")
        self.git("add", "--all")
        self.git("commit", "--quiet", "--message", "Start")
        copy_notebooks(self.notebooks, self.dbt)

    def git(self, *args: str) -> str:
        """Run git in the dbt project, without using any of the user's settings."""
        environment = {
            **os.environ,
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_SYSTEM": os.devnull,
        }
        for role in ("AUTHOR", "COMMITTER"):
            environment |= {
                f"GIT_{role}_NAME": "Test",
                f"GIT_{role}_EMAIL": "test@example.com",
            }
        return subprocess.run(
            ["git", *args],
            cwd=self.dbt,
            env=environment,
            check=True,
            capture_output=True,
            text=True,
        ).stdout

    def reset(self) -> None:
        """Undo everything that a test may have changed."""
        self.git("reset", "--quiet", "--hard")
        self.git("clean", "--quiet", "--force", "-d")
        self.drafts.unlink(missing_ok=True)

    def read_test(self, column: str = COLUMN) -> dict:
        """Read a saved test from its schema file."""
        path = self.dbt / f"schema_inputs/pudl/eia923/{TABLE}/schema.human.yml"
        ((table,),) = (
            source["tables"] for source in yaml.safe_load(path.read_text())["sources"]
        )
        (data_test,) = next(
            c["data_tests"] for c in table["columns"] if c["name"] == column
        )
        return data_test["expect_quantile_constraints"]


def copy_notebooks(directory: Path, dbt: Path) -> None:
    """Copy the notebooks, and make them use another dbt project."""
    directory.mkdir(parents=True)
    # These don't add any lines, so that line numbers in error messages are still right.
    changes = {
        "from pudl import PUDL_DBT_PATH\n": (
            f'PUDL_DBT_PATH = __import__("pathlib").Path({str(dbt)!r})\n'
        ),
        # Always use a random port, in case someone is using the notebooks, or tests are
        # running in parallel.
        "FAVORITE_PORT = 2728\n": "FAVORITE_PORT = 0\n",
        # The path is relative to the notebook.
        f'css_file="../../{STYLESHEET}"': f'css_file="{ROOT / STYLESHEET}"',
    }
    n_changes = dict.fromkeys(changes, 0)
    for path in FILES:
        text = path.read_text()
        for old, new in changes.items():
            n_changes[old] += text.count(old)
            text = text.replace(old, new)
        assert not re.search(r"import.*PUDL_(DBT|ROOT)_PATH", text), path
        (directory / path.name).write_text(text)
    assert list(n_changes.values()) == [3, 1, 2], (
        "The notebooks do this differently now."
    )


@pytest.fixture(scope="session")
def _project(tmp_path_factory) -> Project:
    return Project(tmp_path_factory.mktemp("project"))


@pytest.fixture
def project(_project, mocker) -> Iterator[Project]:
    """A small project, which is the same at the start of every test."""
    _project.reset()
    mocker.patch.dict(os.environ, _project.environment)
    yield _project
    _project.reset()


@contextlib.contextmanager
def use_modules_from(directory: Path) -> Iterator[None]:
    """Import our modules from a copy, and then go back to the ones we had before."""
    before = {name: sys.modules.pop(name, None) for name in MODULES}
    sys.path.insert(0, str(directory))
    try:
        yield
    finally:
        sys.path.remove(str(directory))
        for name, module in before.items():
            sys.modules.pop(name, None)
            if module:
                sys.modules[name] = module


def run_notebook(path: Path, **replacements) -> dict:
    """Run all of a notebook's cells without a browser, and get everything they define.

    Args:
        path: The notebook.
        replacements: What to use instead of running some cells. This has to include
            everything that those cells define.
    """
    with use_modules_from(path.parent):
        spec = importlib.util.spec_from_file_location("notebook", path)
        notebook = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(notebook)
        _, definitions = notebook.app.run(defs=replacements)
    return definitions


# --------------------------------------- A browser ---------------------------------------

# marimo puts most things in shadow roots, which document.querySelector can't see into.
HELPERS = """
window.findAll = (selector, text = "", root = document) => {
  const found = [];
  const search = (node) => {
    for (const element of node.querySelectorAll("*")) {
      if (element.matches(selector) && element.textContent.includes(text)) {
        found.push(element);
      }
      if (element.shadowRoot) search(element.shadowRoot);
    }
  };
  if (root?.shadowRoot) search(root.shadowRoot);
  if (root) search(root);
  return found;
};
window.find = (...args) => findAll(...args)[0];

// Keep track of whether Python is still working on something that the page asked for. Marimo says
// when it finishes, but on a busy computer, it can take a while before it even starts.
window.asked = window.finished = 0;
const realFetch = window.fetch;
window.fetch = (...args) => {
  if (/set_(ui_element|model)_value/.test(args[0].url ?? args[0])) {
    window.asked = performance.now();
  }
  return realFetch(...args);
};
window.WebSocket = class extends WebSocket {
  constructor(...args) {
    super(...args);
    this.addEventListener("message", ({ data }) => {
      if (`${data}`.includes('"completed-run"')) window.finished = performance.now();
    });
  }
};

// Get the middle of an element, if that's where a click would go. marimo ignores the mouse for
// about a second after a page opens.
window.findMiddle = (element) => {
  const box = element.getBoundingClientRect();
  const middle = [box.x + box.width / 2, box.y + box.height / 2];
  let hit = document.elementFromPoint(...middle);
  while (hit?.shadowRoot?.elementFromPoint(...middle)) {
    const inner = hit.shadowRoot.elementFromPoint(...middle);
    if (inner === hit) break;
    hit = inner;
  }
  // Parts of a chart can be on top of each other.
  const target = element.ownerSVGElement ?? element;
  for (let node = hit; node; node = node.parentNode ?? node.host) {
    if (node === target) return middle;
  }
  return null;
};
"""


def find_chrome() -> str | None:
    """Find Chrome, Chromium or Edge."""
    names = ("google-chrome", "chromium", "chromium-browser", "chrome", "msedge")
    options = [
        os.environ.get("CHROME_PATH"),
        *(shutil.which(name) for name in names),
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "/Applications/Chromium.app/Contents/MacOS/Chromium",
    ]
    return next((path for path in options if path and Path(path).exists()), None)


def wait_for(check, description: str, timeout: float = 30):
    """Wait until something returns a true value, and return that."""
    end = time.monotonic() + timeout
    while not (result := check()):
        if time.monotonic() > end:
            raise TimeoutError(f"Waited {timeout} seconds for {description}")
        time.sleep(0.05)
    return result


class Connection:
    """Sends commands to Chrome using its DevTools protocol."""

    def __init__(self, url: str):
        """Connect to the whole browser, or one page."""
        self.socket = connect(url, max_size=None)
        self.n_sent = 0
        self.errors: list[str] = []

    def send(self, method: str, **params) -> dict:
        """Send a command, and wait for its result."""
        self.n_sent += 1
        message = {"id": self.n_sent, "method": method, "params": params}
        self.socket.send(json.dumps(message))
        while True:
            reply = json.loads(self.socket.recv(timeout=60))
            if reply.get("method") == "Runtime.exceptionThrown":
                details = reply["params"]["exceptionDetails"]
                error = details.get("exception", {}).get("description")
                self.errors.append(error or details["text"])
            if reply.get("id") == self.n_sent:
                if "error" in reply:
                    raise RuntimeError(f"{method}: {reply['error']}")
                return reply["result"]


class Page(Connection):
    """A tab in a browser."""

    def __init__(self, url: str):
        """Prepare the tab before it opens anything."""
        super().__init__(url)
        self.send("Page.enable")
        self.send("Runtime.enable")
        self.send("Page.addScriptToEvaluateOnNewDocument", source=HELPERS)
        self.resize(1680, 1000)

    def resize(self, width: int, height: int) -> None:
        """Change the size of the window."""
        self.send(
            "Emulation.setDeviceMetricsOverride",
            width=width,
            height=height,
            deviceScaleFactor=1,
            mobile=False,
        )

    def js(self, expression: str):
        """Run some JavaScript, and get its result."""
        result = self.send(
            "Runtime.evaluate",
            expression=expression,
            awaitPromise=True,
            returnByValue=True,
        )
        if "exceptionDetails" in result:
            raise RuntimeError(result["exceptionDetails"]["exception"]["description"])
        return result["result"].get("value")

    def wait(self, expression: str, timeout: float = 30):
        """Wait until some JavaScript has a true value, and return that."""
        return wait_for(lambda: self.js(expression), expression, timeout)

    def open(self, url: str, **query) -> None:
        """Open a notebook, and wait until it has finished running."""
        self.send("Page.navigate", url=f"{url}?{urlencode(query)}" if query else url)
        self.wait("document.readyState === 'complete' && !!window.find", 60)
        self.settle()

    def settle(self, quiet: float = 0.6) -> None:
        """Wait until the notebook isn't running, and the page has stopped changing."""
        self.js("""(() => {
            window.lastChange = performance.now();
            window.watcher ??= new MutationObserver(
              () => (window.lastChange = performance.now())
            );
            window.watcher.observe(document.body, { childList: true, subtree: true });
        })()""")
        self.wait(
            "window.finished >= window.asked"
            " && !document.querySelector('[data-status=running], [data-status=queued]')"
            " && !document.title.includes('⏳')"
            f" && performance.now() - window.lastChange > {1000 * quiet}",
            60,
        )

    def locate(self, element: str) -> tuple[float, float]:
        """Scroll to an element, and find its middle once it can be clicked."""
        self.wait(f"!!({element})")
        self.js(f"({element}).scrollIntoView({{ block: 'center' }})")
        time.sleep(0.1)
        return tuple(self.wait(f"findMiddle({element})"))

    def mouse(self, kind: str, x: float, y: float, clicks: int = 1) -> None:
        """Move the mouse, or press or release its button."""
        self.send(
            "Input.dispatchMouseEvent",
            type=f"mouse{kind}",
            x=x,
            y=y,
            button="left",
            buttons=0 if kind == "Released" else self.is_pressed,
            clickCount=0 if kind == "Moved" else clicks,
        )

    is_pressed = 0

    def click(self, element: str) -> None:
        """Click on the middle of an element."""
        self.drag(self.locate(element))

    def drag(self, *points: tuple[float, float]) -> None:
        """Press the button at the first point, and release it at the last one."""
        self.mouse("Moved", *points[0])
        self.is_pressed = 1
        self.mouse("Pressed", *points[0])
        for start, end in zip(points, points[1:], strict=False):
            for step in (0.3, 0.6, 1):
                self.mouse(
                    "Moved",
                    *(a + step * (b - a) for a, b in zip(start, end, strict=True)),
                )
        self.is_pressed = 0
        self.mouse("Released", *points[-1])

    def type(self, text: str) -> None:
        """Type some text into whatever has the focus."""
        self.send("Input.insertText", text=text)

    def press(self, key: str, code: int, text: str = "", modifiers: int = 0) -> None:
        """Press a key. The code is its Windows virtual key code."""
        options = {"key": key, "windowsVirtualKeyCode": code, "modifiers": modifiers}
        self.send("Input.dispatchKeyEvent", type="keyDown", text=text, **options)
        self.send("Input.dispatchKeyEvent", type="keyUp", **options)

    def choose(self, dropdown: str, option: str) -> None:
        """Choose an option from a plain dropdown."""
        self.wait(f"!!({dropdown})")
        self.js(f"""(() => {{
            const dropdown = {dropdown};
            const options = [...dropdown.options];
            const option = options.find((o) => o.textContent === {json.dumps(option)});
            dropdown.value = option.value;
            dropdown.dispatchEvent(new Event("change", {{ bubbles: true }}));
        }})()""")
        self.settle()

    def screenshot(self, path: Path) -> None:
        """Save a picture, which is useful for finding out why a test fails."""
        picture = self.send("Page.captureScreenshot", format="png")["data"]
        path.write_bytes(base64.b64decode(picture))


@pytest.fixture(scope="session")
def _browser(tmp_path_factory) -> Iterator[tuple[Connection, str]]:
    if not (chrome := find_chrome()):
        pytest.skip(
            "Chrome isn't installed. Set $CHROME_PATH if it's somewhere unusual."
        )
    profile = tmp_path_factory.mktemp("chrome")
    options = ["--headless=new", "--remote-debugging-port=0", "--no-first-run"]
    options += ["--disable-gpu", f"--user-data-dir={profile}"]
    if os.environ.get("CI"):  # Its containers don't allow this.
        options.append("--no-sandbox")
    process = subprocess.Popen(
        [chrome, *options, "about:blank"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        ready = profile / "DevToolsActivePort"
        wait_for(lambda: ready.exists() and ready.read_text().count("\n"), "Chrome")
        port, path = ready.read_text().split("\n")[:2]
        yield Connection(f"ws://127.0.0.1:{port}{path}"), port
    finally:
        process.terminate()
        process.wait(10)


@pytest.fixture
def page(_browser, request, tmp_path) -> Iterator[Page]:
    """A new tab that doesn't remember anything. Any JavaScript error makes the test fail."""
    browser, port = _browser
    context = browser.send("Target.createBrowserContext")["browserContextId"]
    target = browser.send(
        "Target.createTarget", url="about:blank", browserContextId=context
    )["targetId"]
    page = Page(f"ws://127.0.0.1:{port}/devtools/page/{target}")
    yield page
    if request.session.testsfailed:
        with contextlib.suppress(Exception):
            page.screenshot(tmp_path / "page.png")
            print(f"The page looked like {tmp_path / 'page.png'}")  # noqa: T201
    page.socket.close()
    browser.send("Target.disposeBrowserContext", browserContextId=context)
    assert not page.errors


def is_up(url: str) -> bool:
    """Check whether a server is ready."""
    try:
        urllib.request.urlopen(url, timeout=5).close()
    except urllib.error.HTTPError:
        return True  # It wants a password.
    except OSError:
        return False
    return True


def find_port() -> int:
    """Find a port that nothing else is using."""
    with socket.socket() as test:
        test.bind(("127.0.0.1", 0))
        return test.getsockname()[1]


@pytest.fixture(scope="session")
def _servers(_project, tmp_path_factory) -> Iterator[dict[str, str]]:
    """Serve the notebooks as apps, so that each tab has its own session."""
    log = tmp_path_factory.mktemp("servers") / "log.txt"
    processes, urls = [], {}
    with log.open("w") as output:
        for name in (EDITOR, EXPLORER):
            port = find_port()
            options = ["--headless", "--no-token", "--host", "127.0.0.1"]
            process = subprocess.Popen(
                [sys.executable, "-m", "marimo", "run", *options, "--port", str(port)]
                + [str(_project.notebooks / name)],
                env=os.environ | _project.environment,
                stdout=output,
                stderr=output,
            )
            processes.append(process)
            urls[name] = f"http://127.0.0.1:{port}/"
            wait_for(lambda url=urls[name]: is_up(url), f"{name}. See {log}", 60)
            assert process.poll() is None, f"{name} stopped. See {log}"
    yield urls
    for process in processes:
        process.terminate()
        process.wait(10)


@pytest.fixture
def explorer(project, _servers, page) -> Page:
    """The notebook for exploring tests, open in a browser."""
    page.open(_servers[EXPLORER])
    page.wait("!!document.querySelector('#filter')", 60)
    page.settle()
    return page


@pytest.fixture
def editor(project, _servers, page) -> Page:
    """The notebook for editing tests, open in a browser."""
    page.open(_servers[EDITOR])
    page.wait("findAll('.quantile-charts .chart').length > 0", 60)
    page.settle()
    return page
