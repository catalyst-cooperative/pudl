// Tell the notebook which address the page was opened with. Marimo only does that when a session
// starts, but when we're editing the notebook, every link opens the same session again.

function render({ model }) {
  // The time makes this different if the same link is opened twice.
  model.set("opened", { search: window.location.search, time: Date.now() });
  model.save_changes();
}

export default { render };
