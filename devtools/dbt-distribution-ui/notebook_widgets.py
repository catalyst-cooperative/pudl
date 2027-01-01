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


class CopyPrompt(AnyWidget):
    """A button that copies a prompt, for agents that the notebook can't talk to."""

    _esm = """
    function render({ model, el }) {
      const button = document.createElement("button");
      button.className = "copy-prompt";
      const draw = () => {
        button.disabled = !model.get("prompt");
        button.textContent = "📋 Copy a prompt instead";
      };
      button.addEventListener("click", async () => {
        try {
          await navigator.clipboard.writeText(model.get("prompt"));
        } catch {
          button.textContent = "📋 Your browser didn't let us copy it";
          return;
        }
        button.textContent = "📋 Copied. Paste it into your agent.";
        model.set("copied", model.get("prompt"));
        model.save_changes();
      });
      model.on("change:prompt", draw);
      draw();
      el.replaceChildren(button);
    }
    export default { render };
    """
    _css = """
    .copy-prompt { color: var(--viz-data); font: 14px "PT Sans", sans-serif; }
    .copy-prompt:hover { text-decoration: underline; }
    .copy-prompt:disabled { color: var(--viz-muted); cursor: not-allowed; text-decoration: none; }
    """
    prompt = traitlets.Unicode("").tag(sync=True)
    copied = traitlets.Unicode("").tag(sync=True)

    def set_prompt(self, prompt):
        """Change what the button copies."""
        self.prompt = prompt
