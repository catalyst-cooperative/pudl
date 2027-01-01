"""Find mistakes in the notebooks' code without running it."""

import subprocess
import sys
from pathlib import Path

import pytest
from conftest import EDITOR, EXPLORER, NOTEBOOKS


@pytest.mark.parametrize("name", [EDITOR, EXPLORER])
@pytest.mark.parametrize(
    "command",
    [
        ["marimo", "check", "--strict"],
        # Every cell has to list the variables that it uses. This works in marimo even if one is
        # missing, until something else runs the cell.
        ["ruff", "check", "--isolated", "--select", "F821"],
    ],
    ids=["marimo", "undefined-names"],
)
def test_notebook(command, name):
    """There are no problems."""
    result = subprocess.run(
        [Path(sys.executable).parent / command[0], *command[1:], NOTEBOOKS / name],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
