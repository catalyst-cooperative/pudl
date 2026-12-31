"""Run the JavaScript tests that don't need a browser."""

import shutil
import subprocess
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    "path", Path(__file__).parent.glob("*.test.js"), ids=lambda path: path.name
)
def test_javascript(path):
    """Use the test runner that comes with Node, so there's nothing to install with npm."""
    if not (node := shutil.which("node")):
        pytest.skip("Node isn't installed.")
    result = subprocess.run(
        [node, "--test", "--test-reporter=spec", path], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stdout + result.stderr
