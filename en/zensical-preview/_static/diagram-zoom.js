// Let readers open Mermaid diagrams full screen, zoom with the scroll wheel or the
// buttons, and drag to pan. Zensical only does this for images.
//
// Zensical draws each diagram in a closed shadow root, which can't be copied, so the
// diagram itself is moved into the dialog and put back when it closes.
function openDiagram(diagram) {
  const placeholder = document.createElement("div");
  placeholder.style.height = `${diagram.offsetHeight}px`;
  const dialog = document.createElement("dialog");
  dialog.className = "diagram-zoom";
  dialog.setAttribute("aria-label", "Enlarged diagram");
  const toolbar = document.createElement("div");
  toolbar.className = "diagram-zoom__toolbar";
  const canvas = document.createElement("div");
  canvas.className = "diagram-zoom__canvas";
  dialog.append(toolbar, canvas);

  let scale, x, y;
  const draw = () => {
    diagram.style.transform = `translate(${x}px, ${y}px) scale(${scale})`;
  };
  // Keep the point under the cursor, or the middle of the screen, where it is.
  const zoom = (factor, clientX, clientY) => {
    const box = canvas.getBoundingClientRect();
    const px = (clientX ?? box.left + box.width / 2) - box.left;
    const py = (clientY ?? box.top + box.height / 2) - box.top;
    const next = Math.min(Math.max(scale * factor, 0.1), 12);
    x = px - ((px - x) * next) / scale;
    y = py - ((py - y) * next) / scale;
    scale = next;
    draw();
  };
  // Show the whole diagram in the middle of the dialog.
  const fit = () => {
    const { clientWidth, clientHeight } = canvas;
    scale = Math.min(1, clientHeight / diagram.offsetHeight);
    x = (clientWidth - diagram.offsetWidth * scale) / 2;
    y = (clientHeight - diagram.offsetHeight * scale) / 2;
    draw();
  };

  for (const [text, label, action] of [
    ["+", "Zoom in", () => zoom(1.4)],
    ["−", "Zoom out", () => zoom(1 / 1.4)],
    ["Reset", "Reset zoom", fit],
    ["Close", "Close", () => dialog.close()],
  ]) {
    const button = document.createElement("button");
    button.textContent = text;
    button.setAttribute("aria-label", label);
    button.addEventListener("click", action);
    toolbar.append(button);
  }

  canvas.addEventListener(
    "wheel",
    (event) => {
      event.preventDefault();
      zoom(Math.exp(-event.deltaY / 500), event.clientX, event.clientY);
    },
    { passive: false },
  );
  // One pointer pans. Two pinch to zoom.
  const pointers = new Map();
  const spread = () => {
    const [a, b] = [...pointers.values()];
    return Math.hypot(a.clientX - b.clientX, a.clientY - b.clientY);
  };
  canvas.addEventListener("pointerdown", (event) => {
    canvas.setPointerCapture(event.pointerId);
    pointers.set(event.pointerId, event);
  });
  canvas.addEventListener("pointermove", (event) => {
    const last = pointers.get(event.pointerId);
    if (!last) return;
    if (pointers.size === 1) {
      x += event.clientX - last.clientX;
      y += event.clientY - last.clientY;
      pointers.set(event.pointerId, event);
      draw();
    } else if (pointers.size === 2) {
      const before = spread();
      pointers.set(event.pointerId, event);
      const [a, b] = [...pointers.values()];
      zoom(
        spread() / before,
        (a.clientX + b.clientX) / 2,
        (a.clientY + b.clientY) / 2,
      );
    }
  });
  for (const type of ["pointerup", "pointercancel"]) {
    canvas.addEventListener(type, (event) => pointers.delete(event.pointerId));
  }

  dialog.addEventListener("close", () => {
    diagram.style.transform = "";
    placeholder.replaceWith(diagram);
    dialog.remove();
  });
  diagram.replaceWith(placeholder);
  canvas.append(diagram);
  document.body.append(dialog);
  dialog.showModal();
  fit();
}

// Diagrams are drawn after the page loads, and again when it's navigated without a full
// reload, so add the button whenever a finished diagram shows up.
new MutationObserver(() => {
  for (const diagram of document.querySelectorAll("div.mermaid")) {
    if (diagram.closest("dialog, .diagram")) continue;
    const wrapper = document.createElement("div");
    wrapper.className = "diagram";
    const button = document.createElement("button");
    button.className = "diagram__open";
    button.textContent = "Enlarge diagram";
    button.addEventListener("click", () => openDiagram(diagram));
    diagram.replaceWith(wrapper);
    wrapper.append(button, diagram);
  }
}).observe(document.documentElement, { childList: true, subtree: true });
