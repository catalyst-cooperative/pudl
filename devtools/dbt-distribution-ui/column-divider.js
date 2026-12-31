// A line between the two columns that can be dragged to change their widths. Marimo doesn't have
// one when the code is hidden. notebook.css uses --chosen-width to set the width of the controls,
// and makes sure that there's enough room for both columns.

const COLUMNS = ".grid:has(.published) > div, .flex-row.gap-8.w-full > .flex-1.flex-col";

// Remember a width for each size of window, so that one chosen for a large window isn't used in a
// small one.
const getStorageKey = () =>
  `quantile-constraints-width-${Math.round(window.innerWidth / 400)}`;

function render() {
  const root = document.documentElement;
  const divider = document.createElement("div");
  divider.className = "column-divider";
  divider.title = "Drag to resize the columns. Double-click to reset them.";
  document.body.append(divider);

  let columns = [];
  const place = () => {
    const [controls, charts] = columns.map((column) => column.getBoundingClientRect());
    divider.hidden = !charts;
    if (charts) divider.style.left = `${(controls.right + charts.left) / 2}px`;
  };
  const setWidth = (width) => {
    if (width) root.style.setProperty("--chosen-width", `${width}px`);
    else root.style.removeProperty("--chosen-width");
    place();
  };
  const useSavedWidth = () => setWidth(Number(localStorage.getItem(getStorageKey())));

  divider.addEventListener("pointerdown", (event) => {
    event.preventDefault(); // Don't select text
    divider.setPointerCapture(event.pointerId);
    const offset = event.clientX - columns[0].getBoundingClientRect().width;
    let isDragged = false;
    const drag = ({ clientX }) => {
      isDragged = true;
      setWidth(Math.max(1, clientX - offset));
    };
    const stop = () => {
      divider.removeEventListener("pointermove", drag);
      divider.removeEventListener("pointerup", stop);
      divider.removeEventListener("pointercancel", stop);
      if (!isDragged) return;
      // Save the actual width, which may have been limited.
      const { width } = columns[0].getBoundingClientRect();
      setWidth(width);
      localStorage.setItem(getStorageKey(), width);
    };
    divider.addEventListener("pointermove", drag);
    divider.addEventListener("pointerup", stop);
    divider.addEventListener("pointercancel", stop);
  });
  divider.addEventListener("dblclick", () => {
    localStorage.removeItem(getStorageKey());
    setWidth(null);
  });

  // The columns may not exist yet, and marimo replaces them if the view changes.
  const resizes = new ResizeObserver(place);
  const findColumns = () => {
    const found = [...document.querySelectorAll(COLUMNS)];
    if (found.length === columns.length && found.every((c, i) => c === columns[i])) return;
    columns = found.length === 2 ? found : [];
    resizes.disconnect();
    columns.forEach((column) => resizes.observe(column));
    place();
  };
  const timer = setInterval(findColumns, 500);
  window.addEventListener("resize", useSavedWidth);
  findColumns();
  useSavedWidth();

  return () => {
    clearInterval(timer);
    resizes.disconnect();
    window.removeEventListener("resize", useSavedWidth);
    divider.remove();
  };
}

export default { render };
