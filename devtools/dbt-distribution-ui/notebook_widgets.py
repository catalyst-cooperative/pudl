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


class PageLoad(AnyWidget):
    """Report when a browser opens the page.

    When a page is reloaded, marimo shows the first value of each control, even though
    Python still has the current value. Making the controls again fixes this.
    """

    _esm = """
    function render({ model }) {
      if (window.quantilePageLoaded) return;
      window.quantilePageLoaded = true;
      model.set("page", crypto.randomUUID());
      model.save_changes();
    }
    export default { render };
    """
    page = traitlets.Unicode("").tag(sync=True)
    n_loads = 0


class WindowFocus(AnyWidget):
    """Report when the user comes back to this window, maybe after making a commit."""

    _esm = """
    function render({ model }) {
      const report = () => {
        model.set("time", Date.now());
        model.save_changes();
      };
      window.addEventListener("focus", report);
      return () => window.removeEventListener("focus", report);
    }
    export default { render };
    """
    time = traitlets.Float(0).tag(sync=True)
