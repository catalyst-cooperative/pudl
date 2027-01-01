"""Small widgets for things that marimo can't do on its own.

Import these in the same cell that makes them. If a cell that only has imports runs again,
marimo disconnects every widget that depends on it, but doesn't make them again. The next time
the page is loaded, it says "Model not found for key".
"""

from pathlib import Path

import traitlets
from anywidget import AnyWidget


class ColumnDivider(AnyWidget):
    """A line between the columns that can be dragged to change their widths."""

    _esm = Path(__file__).parent / "column-divider.js"


class PageAddress(AnyWidget):
    """Tells us when the page is opened, because marimo only does that the first time."""

    _esm = Path(__file__).parent / "page-address.js"
    opened = traitlets.Dict().tag(sync=True)
