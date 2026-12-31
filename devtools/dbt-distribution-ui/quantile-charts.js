/* Charts of weighted distributions, with bars that show the range allowed for each
quantile.

All of the constraints can be edited here: drag the ends of the bars, drag the line that
marks a quantile, click on a number to type a new one, and add, remove or describe
constraints.

This is an anywidget, with two traits:

`chart_data` comes from Python, and has everything that's needed to draw the charts:

- applied: the number of the last edit that Python has applied (see below)
- version: changes when the page is reloaded, so that the data is always sent again
- view: "Histogram" or "Cumulative"
- log: whether the x-axis has a log scale
- charts_per_row: how many charts to show side by side, if there's enough space
- x_title: the title of the x-axis
- colors: CSS colors by name. The names are used in quantile-charts.css.
- charts: a list with an object for each category:
  - key: identifies the chart. If it stays the same, the chart is updated in place.
  - category: the category's value in the data, or null if there are no categories
  - title, label, description: its name, and what it means if it's a code. The label
    and description can be missing.
  - records: how many records it has
  - off_chart: the share of the weight that's outside of the x-axis, from 0 to 1
  - low, high: the limits of the x-axis
  - is_zoomed: whether the user chose those
  - x, y: the distribution. In a histogram, x has the edges of the bins, so it has one
    more item than y, which has the share in each bin. In the cumulative view, y is the
    share of the weight at or below each x.
  - quantile_values: the values of quantiles 0.001, 0.002, ... 0.999
  - rows: the constraints, sorted by quantile. Each has an id, a quantile, its current
    value, and the min and max allowed. Any of the last three can be null.
  - missing: suggested constraints that can be added with a "+". Each has a quantile,
    value, min and max.
  - can_explain: whether the category can have an explanation
  - explanation: why its distribution or its limits are like that, or null
  - provenance: where its constraints came from, or null if we don't know
  - explore_url: a link to the notebook that explains its distribution, or null if it has
    no constraints
  - can_undo: whether the last edit was in this chart

`edits` goes to Python, and lists the edits that it might not have applied yet:

- n: the number of the edit, counting up from 1. Python sends back the last one that
  it has applied, so that we can ignore charts that were made before our latest edit.
- category: which chart was edited
- action: "add", "change", "remove", "describe", "undo" or "zoom"
- row: the id of the constraint to change or remove, or null if it was just added
- quantile: its quantile before the edit
- changes: the new values, by the names in COLUMN_NAMES. If there are none when adding a
  constraint, Python suggests limits.
- description: if it's "describe", the new explanation, or null to remove it
- range: if it's "zoom", the new [low, high] limits of the x-axis, or null to reset them

After some helper functions, there's a class for each job:

- ChartData: a distribution, and the constraints on its quantiles.
- Layout: where everything goes, and what's at a given point.
- Drawing: turns the data and the layout into SVG.
- Explanation: the text box below a chart, and where its constraints came from.
- Chart: responds to the mouse and keyboard, using all of the above.

`render`, at the end, makes a Chart for each category, and talks to Python.

Whenever something changes, a Chart makes a new Layout and draws all of its SVG again.
That's fast enough to do while dragging, and means there's only one way to draw things.
*/

const MARGIN = { left: 98, right: 48, top: 10, bottom: 58 };
const ROW_HEIGHT = 60; // For each quantile, below the histogram
const ROW_GAP = 14; // Between the histogram and the first quantile
const AXIS_TITLE_HEIGHT = 26; // How much space the title of the x-axis needs
const BAR_HEIGHT = 12;
const ARROW_LENGTH = 16;
const GRAB_DISTANCE = 14; // How close the mouse has to be to the end of a bar
const LINE_DISTANCE = 7; // How close it has to be to the line that marks a quantile
const ZOOM_DISTANCE = 8; // How far to drag across the chart to zoom in
const REMOVE_DISTANCE = 12; // How far past the edge to drag a limit to remove it
const MIN_WIDTH = 330; // Show fewer charts in each row if they'd be narrower than this.
const GAP = 24; // Between charts
const FONT = "PT Sans, sans-serif";

// How the two ends of a bar differ
const SIDES = {
  min: { other: "max", edge: "left", outward: -1, anchor: "end", name: "lowest" },
  max: { other: "min", edge: "right", outward: 1, anchor: "start", name: "highest" },
};

// What Python calls the values that can be edited
const COLUMN_NAMES = {
  quantile: "quantile",
  min: "min_value",
  max: "max_value",
};

const ARROW_KEYS = { ArrowLeft: -1, ArrowDown: -1, ArrowRight: 1, ArrowUp: 1 };

/* ---------------------------------- Numbers ---------------------------------- */

const clamp = (value, low, high) => Math.min(Math.max(value, low), high);

/** Round to a multiple of `step`, without leftovers like 0.30000000000000004. */
function roundTo(value, step) {
  return Number((Math.round(value / step) * step).toPrecision(12));
}

/** Show about 4 significant digits, without scientific notation for most values. */
function formatNumber(value) {
  const size = Math.abs(value);
  if (size && (size < 1e-4 || size >= 1e9)) return String(Number(value.toPrecision(3)));
  const digits = size ? Math.max(0, 3 - Math.floor(Math.log10(size))) : 0;
  return value.toLocaleString("en-US", { maximumFractionDigits: digits });
}

/** Distinguish shares that are tiny from zero. */
function formatShare(share) {
  return share > 0 && share < 0.001 ? "<0.1%" : `${(100 * share).toFixed(1)}%`;
}

/** Read a number that was typed. Allow commas, and percentages if it's a quantile. */
function parseNumber(text, isQuantile) {
  const digits = text.replaceAll(/[,\s]/g, "");
  if (digits === "") return null;
  if (isQuantile && digits.endsWith("%")) {
    return roundTo(Number(digits.slice(0, -1)) / 100, 1e-9);
  }
  return Number(digits);
}

/* ----------------------------------- Scales ----------------------------------- */

/** The smallest of 1, 2, 5, 10, 20, 50... (or 0.5, 0.2, 0.1...) that's at least `size`.
 */
function niceStep(size) {
  const power = 10 ** Math.floor(Math.log10(size));
  return power * [1, 2, 5, 10].find((multiple) => multiple * power >= size * 0.999999);
}

function linearTicks(low, high, count) {
  const step = niceStep((high - low) / count);
  const ticks = [];
  for (let i = Math.ceil(low / step); i * step <= high; i++)
    ticks.push(roundTo(i * step, step));
  return ticks;
}

function logTicks(low, high, count) {
  const decades = Math.log10(high / low);
  if (decades < 1) return linearTicks(low, high, count);
  const multiples = decades * 3 <= count ? [1, 2, 5] : [1];
  const every = Math.ceil(decades / count);
  const ticks = [];
  for (let power = Math.floor(Math.log10(low)); 10 ** power <= high; power++) {
    if (power % every) continue;
    ticks.push(
      ...multiples.map((multiple) => Number((multiple * 10 ** power).toPrecision(12))),
    );
  }
  return ticks.filter((tick) => tick >= low && tick <= high);
}

/** Convert between values and pixels. For a y-axis, `left` and `right` are its bottom
and top. */
function makeScale(low, high, left, right, log = false) {
  const [transform, invert] = log ? [Math.log, Math.exp] : [(v) => v, (v) => v];
  const start = transform(low);
  const perPixel = (transform(high) - start) / (right - left);
  return {
    left,
    right,
    // There's no place for zero or negative values on a log scale, so they're off the
    // left side.
    toPixel: (value) =>
      log && value <= 0 ? -Infinity : left + (transform(value) - start) / perPixel,
    toValue: (pixel) => invert(start + (pixel - left) * perPixel),
    // Limits that are dragged snap to tidy numbers that are at least 3 pixels apart,
    // because more digits than that would be noise. Type a number to be more precise.
    stepAt: (value) => niceStep(3 * perPixel * (log ? Math.abs(value) : 1)),
    ticks: (log ? logTicks : linearTicks)(low, high, Math.max(3, (right - left) / 80)),
  };
}

/* ---------------------------------- Elements ---------------------------------- */

function html(tag, className, ...children) {
  const node = document.createElement(tag);
  node.className = className;
  node.append(...children);
  return node;
}

function svg(tag, attributes = {}, ...children) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [name, value] of Object.entries(attributes))
    node.setAttribute(name, value);
  node.append(...children);
  return node;
}

const group = (...children) => svg("g", {}, ...children);

const rect = (x, y, width, height, className, rx = 0) =>
  svg("rect", { x, y, width, height, rx, class: className });

const line = (x1, y1, x2, y2, className) =>
  svg("line", { x1, y1, x2, y2, class: className });

const label = (x, y, anchor, className, ...content) =>
  svg("text", { x, y, "text-anchor": anchor, class: className }, ...content);

function linkButton(text, onClick) {
  const button = html("button", "link", text);
  button.addEventListener("click", onClick);
  return button;
}

const canvas = document.createElement("canvas").getContext("2d");
function textWidth(text, size) {
  canvas.font = `${size}px ${FONT}`;
  return canvas.measureText(text).width;
}

/** Change an element and everything in it to match another one, replacing as little as
possible. That way, the browser doesn't lose track of what's being clicked, or what has
the focus. */
function morph(before, after) {
  for (const { name } of [...before.attributes]) {
    if (!after.hasAttribute(name)) before.removeAttribute(name);
  }
  for (const { name, value } of after.attributes) {
    if (before.getAttribute(name) !== value) before.setAttribute(name, value);
  }
  const existing = [...before.childNodes];
  const wanted = [...after.childNodes];
  existing.slice(wanted.length).forEach((node) => node.remove());
  wanted.forEach((node, i) => {
    const old = existing[i];
    if (!old) before.append(node);
    else if (old.nodeName !== node.nodeName) old.replaceWith(node);
    else if (node.nodeType !== Node.TEXT_NODE) morph(old, node);
    else if (old.data !== node.data) old.data = node.data;
  });
}

/** Find what has the keyboard's focus. Marimo puts the widget in a shadow root. */
const getFocusedElement = (host) => host.getRootNode().activeElement;

/* --------------------------------- Constraints --------------------------------- */

// Each constraint is a row: {quantile, value, min, max, description, id, key}. `value`
// is the quantile's actual value. A limit is null if there isn't one, but there's
// always at least one.

const passes = ({ value, min, max }) =>
  value !== null && (min === null || value >= min) && (max === null || value <= max);

function describeRange({ min, max }) {
  if (max === null) return `at least ${formatNumber(min)}`;
  if (min === null) return `at most ${formatNumber(max)}`;
  return `${formatNumber(min)} to ${formatNumber(max)}`;
}

/** Describe what's different about a row, which Python finds using its old quantile. */
function describeEdit(row, before) {
  const changes = {};
  for (const [name, columnName] of Object.entries(COLUMN_NAMES)) {
    const value = row[name] ?? null;
    if (value !== (before[name] ?? null)) changes[columnName] = value;
  }
  // Rows that were just added don't have an ID until Python sends it back.
  return { row: row.id ?? null, quantile: before.quantile ?? row.quantile, changes };
}

/* The mouse and keyboard act on parts of rows, like {row, part: "min"}. These are the
parts:

- "min" and "max" are the ends of the bar, and "min_text" and "max_text" are their
  labels.
- "value" is the line and dot that mark the quantile's actual value.
- "quantile" is its name, and "remove" is a button.
- "add" is the only part of a suggested row, which hasn't been added yet.

In the SVG, they're identified by keys like "0.05-1-min". */
const getPartKey = (row, part) => `${row.key}-${part}`;

/** The distribution of one category, and the constraints on its quantiles. */
class ChartData {
  constructor(data) {
    Object.assign(this, data);
    // Editing changes these, so make copies.
    this.rows = data.rows.map((row) => ({ ...row }));
    this.missing = data.missing.map((row) => ({ ...row }));
    this.nameRows();
  }

  /** The constraints and the suggestions for missing ones, from low to high */
  get allRows() {
    return [...this.rows, ...this.missing].sort((a, b) => a.quantile - b.quantile);
  }

  /** Name rows in a way that stays the same when others are added or moved. */
  nameRows() {
    const counts = {};
    for (const row of this.allRows) {
      counts[row.quantile] = (counts[row.quantile] ?? 0) + 1;
      row.key = `${row.quantile}-${counts[row.quantile]}`;
    }
  }

  sortRows() {
    this.rows.sort((a, b) => a.quantile - b.quantile);
    this.nameRows();
  }

  /** Find the {row, part} that has this key. */
  findPart(key) {
    if (!key) return null;
    const part = key.slice(key.lastIndexOf("-") + 1);
    const rows = part === "add" ? this.missing : this.rows;
    const row = rows.find((r) => getPartKey(r, part) === key);
    return row ? { row, part } : null;
  }

  /** Is there another constraint on this quantile? */
  isTaken(quantile, row) {
    return this.rows.some((other) => other !== row && other.quantile === quantile);
  }

  /** Find a tidy quantile in the middle of the widest gap between the ones we have. */
  findGap() {
    const quantiles = [0, ...this.allRows.map((row) => row.quantile), 1];
    const gaps = quantiles.slice(1).map((end, i) => [quantiles[i], end]);
    const [start, end] = gaps.reduce((a, b) => (b[1] - b[0] > a[1] - a[0] ? b : a));
    const middle = (start + end) / 2;
    const options = [0.25, 0.05, 0.01, 0.001].map((step) => roundTo(middle, step));
    return options.find((quantile) => quantile > start && quantile < end) ?? middle;
  }

  /** Add a suggested constraint. */
  add(row) {
    this.missing = this.missing.filter((other) => other !== row);
    this.rows.push(row);
    this.sortRows();
  }

  remove(row) {
    this.rows = this.rows.filter((other) => other !== row);
  }

  /** Change which quantile a constraint is about. */
  setQuantile(row, quantile) {
    // This lists the values of quantiles 0.001, 0.002... 0.999. Only Python knows the
    // others, so don't show the old value while waiting for it.
    const value = this.quantile_values[roundTo(quantile * 1000, 1e-6) - 1] ?? null;
    Object.assign(row, { quantile, value, isPending: value === null });
    this.sortRows();
  }

  /** Why can't this value be used? */
  findProblem(row, name, value) {
    if (value !== null && !Number.isFinite(value)) return "This needs to be a number";
    if (name === "quantile") {
      if (value === null || value < 0 || value > 1) {
        return "Quantiles are between 0 and 1, or 0% and 100%";
      }
      const isTaken = this.isTaken(value, row);
      return isTaken ? `There's already a constraint on quantile ${value}` : null;
    }
    const other = row[SIDES[name].other];
    if (value === null) return other === null ? "At least one limit is needed" : null;
    if (other === null) return null;
    if (name === "min" && value > other) {
      return `This can't be more than ${formatNumber(other)}`;
    }
    if (name === "max" && value < other) {
      return `This can't be less than ${formatNumber(other)}`;
    }
    return null;
  }
}
