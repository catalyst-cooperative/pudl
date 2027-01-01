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

/* ----------------------------------- Layout ----------------------------------- */

/** Where everything goes in a chart, and what's at a given point. */
class Layout {
  /** `view` has the limits of both axes: [low, high, top]. */
  constructor(data, view, { width, isCumulative, isLog }) {
    const [low, high, top] = view;
    this.data = data;
    this.width = width;
    this.isCumulative = isCumulative;
    this.allRows = data.allRows;
    // Keep about the same proportions at any width, but don't fill the whole screen.
    const plotHeight = isCumulative
      ? clamp(0.62 * width, 300, 700)
      : clamp(0.5 * width, 240, 560);
    this.plotBottom = MARGIN.top + plotHeight;
    // The cumulative view shows the constraints on top of the curve instead.
    const hasRowsBelow = !isCumulative && this.allRows.length > 0;
    this.bottom =
      this.plotBottom + (hasRowsBelow ? ROW_GAP + ROW_HEIGHT * this.allRows.length : 0);
    this.x = makeScale(low, high, MARGIN.left, width - MARGIN.right, isLog);
    const [yLow, yHigh] = isCumulative ? [-0.03, 1.03] : [0, top];
    this.y = makeScale(yLow, yHigh, this.plotBottom, MARGIN.top);
    this.yTicks = isCumulative ? [0, 0.2, 0.4, 0.6, 0.8, 1] : linearTicks(0, top, 6);
    // Where to click to add a constraint. The cumulative view has its y-axis labels
    // where the names of the quantiles would be.
    const { left } = this.x;
    this.addButton = isCumulative ? [left - 26, left - 2] : [left - 80, left - 8];
  }

  /** The vertical position of a constraint */
  rowY(row) {
    if (this.isCumulative) return this.y.toPixel(row.quantile);
    return this.plotBottom + ROW_GAP + ROW_HEIGHT * (this.allRows.indexOf(row) + 0.6);
  }

  /** The position of a "min", "max" or "value". Missing limits are at the edges. */
  partX(row, part) {
    return row[part] === null ? this.x[SIDES[part].edge] : this.x.toPixel(row[part]);
  }

  /** Is this limit on the chart? It isn't if it's 0 on a log scale, for example.
  Rounding can put a limit that's dragged to the edge slightly past it, so allow for
  that. */
  isLimitVisible(row, side) {
    const position = this.partX(row, side);
    return position >= this.x.left - 4 && position <= this.x.right + 4;
  }

  /** Where the actual value of a quantile is, or null if it's not on the chart */
  actualX(row) {
    const position = row.value === null ? -Infinity : this.x.toPixel(row.value);
    return position >= this.x.left && position <= this.x.right ? position : null;
  }

  /** Is this point somewhere that can be dragged across to zoom in? */
  isInPlot(px, py) {
    const { left, right } = this.x;
    return px >= left && px <= right && py >= MARGIN.top && py <= this.plotBottom;
  }

  /** Find the constraint at this height. */
  findRow(py) {
    const reach = this.isCumulative ? 10 : ROW_HEIGHT / 2;
    return this.data.rows.find((row) => Math.abs(py - this.rowY(row)) < reach);
  }

  /** Find the "+" at this point. */
  findAdd(px, py) {
    const [left, right] = this.addButton;
    if (px < left || px > right) return null;
    const row = this.data.missing.find((r) => Math.abs(py - this.rowY(r)) <= 14);
    return row ? { row, part: "add" } : null;
  }

  /** Find what can be dragged from this point: a bar's end, or a quantile's value. */
  findHandle(px, py) {
    const candidates = this.data.rows.flatMap((row) => [
      { row, part: "min", distance: this.distanceToEnd(row, "min", px, py) },
      { row, part: "max", distance: this.distanceToEnd(row, "max", px, py) },
      { row, part: "value", distance: this.distanceToActual(row, px, py) },
    ]);
    const closest = candidates.reduce((a, b) => (b.distance < a.distance ? b : a), {
      distance: Infinity,
    });
    return closest.row ? { row: closest.row, part: closest.part } : null;
  }

  /** How far this point is from a bar's end, or Infinity if that can't be grabbed */
  distanceToEnd(row, side, px, py) {
    if (!this.isLimitVisible(row, side)) return Infinity;
    const { outward } = SIDES[side];
    const middleOfArrow = row[side] === null ? (outward * ARROW_LENGTH) / 2 : 0;
    // This is positive if the point is outside of the bar.
    const dx = (px - this.partX(row, side) - middleOfArrow) * outward;
    const dy = Math.abs(py - this.rowY(row));
    if (Math.abs(dx) > GRAB_DISTANCE || dy > GRAB_DISTANCE + 2) return Infinity;
    // If both ends are in the same place, prefer the one on this side.
    return Math.hypot(dx, dy) - (dx > 0 ? 0.5 : 0);
  }

  /** How far this point is from a quantile's line or dot, or Infinity, as above */
  distanceToActual(row, px, py) {
    const position = this.actualX(row);
    if (position === null) return Infinity;
    const dx = px - position;
    const toDot = Math.hypot(dx, py - this.rowY(row));
    const isOnLine =
      !this.isCumulative && py <= this.plotBottom && Math.abs(dx) <= LINE_DISTANCE;
    if (!isOnLine && toDot > GRAB_DISTANCE - 3) return Infinity;
    // If several quantiles have the same value, get the lowest from the left, or the
    // highest from the right, so that they can be pulled apart.
    const tie = 0.01 * (dx < 0 ? row.quantile : -row.quantile);
    return (isOnLine ? Math.abs(dx) : toDot) + tie;
  }

  /** Find the tidiest quantile whose value is within a few pixels of a position. */
  findQuantile(position, row) {
    const { x, data } = this;
    const px = clamp(position, x.left, x.right);
    const values = data.quantile_values;
    let first = values.findIndex((value) => x.toPixel(value) >= px - 3);
    let last = values.findLastIndex((value) => x.toPixel(value) <= px + 3);
    if (first === -1) first = last;
    if (last === -1) last = first;
    if (first > last) {
      // There's no data here, so use whichever side is closer.
      const isLast = px - x.toPixel(values[last]) < x.toPixel(values[first]) - px;
      [first, last] = isLast ? [last, last] : [first, first];
    }
    for (const step of [500, 250, 100, 50, 10, 5, 1]) {
      const nearest = Math.round(((first + last) / 2 + 1) / step) * step;
      // If the nearest one already has a constraint, try the ones beside it.
      for (const thousandths of [nearest, nearest - step, nearest + step]) {
        const quantile = thousandths / 1000;
        const isClose = thousandths > first && thousandths <= last + 1;
        if (isClose && !data.isTaken(quantile, row)) return quantile;
      }
    }
    return row.quantile;
  }
}

/* ----------------------------------- Drawing ----------------------------------- */

/** Draws a chart's SVG. This only reads the chart's state, and never changes it. */
class Drawing {
  /** The options are:
  - active: the {row, part} that's being pointed at, dragged, or has the focus
  - highlighted: the rows to show everything about, including what's usually hidden
  - isStuck: is the user trying to remove the only limit?
  - xTitle, yTitle: titles for the axes, which are blank if another chart shows them */
  constructor(data, layout, options) {
    Object.assign(this, { data, layout }, options);
    this.lowLabels = []; // Where there are labels just above the x-axis: [left, right]
  }

  draw() {
    const { data, layout } = this;
    // Do this before the axes, which leave space for the lowest labels.
    const rows = layout.allRows.map((row) =>
      data.missing.includes(row) ? this.drawMissing(row) : this.drawRow(row),
    );
    // These groups keep each part in the same place if the number of ticks changes.
    return group(
      group(...this.drawAxes()),
      group(...data.rows.map((row) => this.drawBar(row, "allowed"))),
      group(...this.drawDistribution()), // Above the bars, so they don't hide the curve
      group(...rows),
    );
  }

  isActive(row, part) {
    return this.active?.row === row && this.active.part === part;
  }

  /** The attributes of something that can be used with the mouse and keyboard */
  control(row, part, role, description) {
    return {
      "data-key": getPartKey(row, part),
      tabindex: 0,
      role,
      "aria-label": `${this.data.title}, ${description}`,
    };
  }

  drawAxes() {
    const { x, y, yTicks, bottom, plotBottom, isCumulative } = this.layout;
    const middle = (MARGIN.top + plotBottom) / 2;
    const smallest = isCumulative ? 1 : (yTicks[1] ?? 1);
    const digits = clamp(-Math.floor(Math.log10(smallest * 100) + 1e-9), 0, 3);
    return [
      ...x.ticks.flatMap((tick) => {
        const position = x.toPixel(tick);
        const text = formatNumber(tick);
        const half = textWidth(text, 15) / 2 + 4;
        const isFree = this.lowLabels.every(
          ([left, right]) => position + half < left || position - half > right,
        );
        return [
          line(position, MARGIN.top, position, bottom, "gridline"),
          label(position, bottom + 20, "middle", "tick", isFree ? text : ""),
        ];
      }),
      ...yTicks.flatMap((tick) => [
        line(x.left, y.toPixel(tick), x.right, y.toPixel(tick), "gridline"),
        label(
          x.left - 30,
          y.toPixel(tick) + 5,
          "end",
          "tick",
          `${(100 * tick).toFixed(digits)}%`,
        ),
      ]),
      label((x.left + x.right) / 2, bottom + 46, "middle", "axis-title", this.xTitle),
      svg(
        "text",
        {
          transform: `translate(16 ${middle}) rotate(-90)`,
          "text-anchor": "middle",
          class: "axis-title",
        },
        this.yTitle,
      ),
    ];
  }

  drawDistribution() {
    const { x, y, plotBottom, isCumulative } = this.layout;
    const { data } = this;
    if (!data.x.length) {
      const middle = [(x.left + x.right) / 2, (MARGIN.top + plotBottom) / 2];
      return [label(...middle, "middle", "no-data", "No data")];
    }
    // Each value lasts until the next x, so the line goes across and then up or down.
    const position = (value) => clamp(x.toPixel(value), x.left - 1000, x.right + 1000);
    let path = `M${position(data.x[0])} ${y.toPixel(isCumulative ? 0 : data.y[0])}`;
    data.y.forEach((share, i) => {
      path += `V${y.toPixel(share)}H${position(data.x[i + 1] ?? Infinity)}`;
    });
    const shapes = [svg("path", { d: path, class: "curve" })];
    if (!isCumulative) {
      const area = `${path}V${plotBottom}H${position(data.x[0])}Z`;
      shapes.unshift(svg("path", { d: area, class: "area" }));
    }
    // An SVG inside of another cuts off whatever is beyond its edges.
    const box = { x: x.left, y: 0, width: x.right - x.left, height: plotBottom + 1 };
    const viewBox = `${box.x} ${box.y} ${box.width} ${box.height}`;
    return [svg("svg", { ...box, viewBox, class: "distribution" }, ...shapes)];
  }

  /** Draw the range that one constraint allows, or would allow. */
  drawBar(row, className) {
    const { x } = this.layout;
    const [start, end] = ["min", "max"].map((side) =>
      clamp(this.layout.partX(row, side), x.left, x.right),
    );
    const top = this.layout.rowY(row) - BAR_HEIGHT / 2;
    return rect(start, top, end - start, BAR_HEIGHT, className);
  }

  /** Draw a "+" that adds a constraint, and preview that if it's being pointed at. */
  drawMissing(row) {
    const { x, addButton, isCumulative } = this.layout;
    const y = this.layout.rowY(row);
    const isActive = this.isActive(row, "add");
    const range = describeRange(row);
    const [left, right] = addButton;
    const button = svg(
      "g",
      {
        class: `add ${isActive ? "active" : ""}`,
        ...this.control(
          row,
          "add",
          "button",
          `add a constraint: quantile ${row.quantile}, ${range}`,
        ),
      },
      rect(left, y - 14, right - left, 28, "button", 5),
      isCumulative
        ? label((left + right) / 2, y + 7, "middle", "plus", "+")
        : label(
            x.left - 30,
            y + 5,
            "end",
            "tick",
            svg("tspan", { class: "plus" }, "+ "),
            String(row.quantile),
          ),
    );
    if (isActive) {
      const text = `Add quantile ${row.quantile}: ${range}`;
      button.append(
        this.drawBar(row, "preview"),
        label(x.left + 6, y - 14, "start", "value", text),
      );
    }
    return button;
  }

  /** Draw a bar's ends, the quantile's actual value, and buttons to edit them. */
  drawRow(row) {
    const isHighlighted = this.highlighted.includes(row);
    // The cumulative view's y-axis shows quantiles, so only cover its labels on demand.
    const hasName = isHighlighted || !this.layout.isCumulative;
    return svg(
      "g",
      { class: `row ${isHighlighted ? "highlighted" : ""}`, "data-row": row.key },
      group(...(hasName ? [this.drawName(row)] : [])),
      this.drawEnd(row, "min"),
      this.drawEnd(row, "max"),
      this.drawActual(row),
      this.drawRemove(row),
    );
  }

  /** Draw the name of a quantile, and whether it passes. */
  drawName(row) {
    const y = this.layout.rowY(row);
    const right = this.layout.x.left - 30;
    const text = String(row.quantile);
    const [status, mark] = passes(row) ? ["pass", "✓"] : ["fail", "✗"];
    return group(
      rect(right - 45, y - 14, 48, 28, "cover"),
      label(
        right - textWidth(text, 15) - 6,
        y + 5,
        "end",
        `mark ${status}`,
        row.isPending ? "" : mark,
      ),
      this.drawEditable(
        text,
        { x: right, y: y + 5, anchor: "end", className: "tick", size: 15 },
        this.control(row, "quantile", "button", `change quantile ${row.quantile}`),
      ),
    );
  }

  /** Draw a trash can, which CSS hides unless the row is highlighted. */
  drawRemove(row) {
    const y = this.layout.rowY(row);
    const middle = this.layout.width - 13;
    const description = `remove the constraint on quantile ${row.quantile}`;
    return svg(
      "g",
      {
        class: "remove",
        "data-button": "",
        ...this.control(row, "remove", "button", description),
      },
      rect(middle - 12, y - 14, 24, 28, "button", 5),
      svg("path", {
        d: `M${middle - 7} ${y - 5}h14m-9 0v-3h4v3m-7 0l1 12h8l1 -12m-6.5 3v6m3 -6v6`,
        class: "trash",
      }),
    );
  }

  /** Draw text that can be clicked to change it. */
  drawEditable(content, { x, y, anchor, className, size }, attributes) {
    const width = textWidth(content, size);
    const left = x - width * { start: 0, middle: 0.5, end: 1 }[anchor];
    return svg(
      "g",
      { class: "editable", "data-button": "", ...attributes },
      rect(left - 3, y - 16, width + 6, 22, "button", 4),
      label(x, y, anchor, className, content),
      line(left, y + 4, left + width, y + 4, "underline"),
    );
  }

  /** Mark the actual value of a quantile, on its bar and in the histogram. Dragging
  this changes the quantile. */
  drawActual(row) {
    const { x, plotBottom, isCumulative } = this.layout;
    const actual = this.layout.actualX(row);
    if (actual === null) return group();
    const y = this.layout.rowY(row);
    const status = passes(row) ? "pass" : "fail";
    const isActive = this.isActive(row, "value");
    const handle = svg("g", {
      class: `actual-handle ${status} ${isActive ? "active" : ""}`,
      ...this.control(row, "value", "slider", "choose a quantile by its value"),
      "aria-valuemin": 0,
      "aria-valuemax": 1,
      "aria-valuenow": row.quantile,
      "aria-valuetext": `Quantile ${row.quantile} is ${formatNumber(row.value)}`,
    });
    const { top } = MARGIN;
    if (!isCumulative) {
      handle.append(
        line(actual, top, actual, plotBottom, "actual-line"),
        svg("path", { d: `M${actual - 6} ${top - 8}h12l-6 9Z`, class: "actual-grip" }),
      );
    }
    // Use a smaller dot if it would hide a limit.
    const isCrowded = [row.min, row.max].some(
      (limit) => limit !== null && Math.abs(x.toPixel(limit) - actual) < 11,
    );
    handle.append(
      status === "pass"
        ? svg("circle", { cx: actual, cy: y, r: isCrowded ? 5 : 7, class: "actual" })
        : svg("path", {
            d: `M${actual - 6} ${y - 6}l12 12m0 -12l-12 12`,
            class: "actual cross",
          }),
      this.drawActualLabel(row, actual),
    );
    if (isActive && !isCumulative) {
      const text = `Quantile ${row.quantile}`;
      const isRight = actual + 12 + textWidth(text, 16) > x.right;
      const position = isRight ? actual - 10 : actual + 10;
      handle.append(
        label(position, top + 14, isRight ? "end" : "start", "value name", text),
      );
    }
    return handle;
  }

  /** Label the actual value of a quantile, close to its dot. */
  drawActualLabel(row, actual) {
    const { x, isCumulative } = this.layout;
    const y = this.layout.rowY(row);
    const text = formatNumber(row.value);
    if (isCumulative) {
      // The curve goes up and to the right, so there's space on either side of it.
      return row.quantile >= 0.5
        ? label(actual + 10, y + 26, "start", "value", text)
        : label(actual - 10, y - 15, "end", "value", text);
    }
    const half = textWidth(text, 15) / 2;
    const middle = clamp(actual, x.left + half, x.right - half);
    return label(middle, y - 15, "middle", "value", text);
  }

  /** Draw one end of a bar: a grip if there's a limit, or an arrow if there isn't. */
  drawEnd(row, side) {
    const { layout } = this;
    if (!layout.isLimitVisible(row, side)) return this.drawHiddenLimit(row, side);
    const limit = row[side];
    const isActive = this.isActive(row, side);
    const position = layout.partX(row, side);
    const y = layout.rowY(row);
    const handle = svg(
      "g",
      {
        class: `end ${isActive ? "active" : ""}`,
        ...this.control(
          row,
          side,
          "slider",
          `quantile ${row.quantile}, ${SIDES[side].name} allowed value`,
        ),
        "aria-valuetext": limit === null ? "no limit" : formatNumber(limit),
        "aria-valuenow": limit ?? "",
      },
      limit === null
        ? this.drawArrow(position, y, SIDES[side].outward)
        : rect(position - 3.5, y - 12, 7, 24, "grip", 3),
    );
    // The curve is in the way of these in the cumulative view, so show them on demand.
    if (this.highlighted.includes(row) || (limit !== null && !layout.isCumulative)) {
      handle.append(this.drawLimitLabel(row, side));
    }
    if (isActive && limit !== null) {
      // Show where this limit is in the distribution.
      const end = layout.isCumulative ? layout.plotBottom : y - 12;
      handle.append(line(position, MARGIN.top, position, end, "limit-line"));
    }
    return handle;
  }

  drawArrow(edge, y, outward) {
    const base = edge + outward * 2;
    const tip = base + outward * ARROW_LENGTH;
    const half = BAR_HEIGHT / 2;
    const top = `M${edge} ${y - half}H${base}V${y - 12}L${tip} ${y}`;
    const bottom = `L${base} ${y + 12}V${y + half}H${edge}Z`;
    return svg("path", { d: top + bottom, class: "arrow" });
  }

  /** Point toward a limit that's off the chart. */
  drawHiddenLimit(row, side) {
    const { x, isCumulative } = this.layout;
    if (isCumulative) return group();
    const text = formatNumber(row[side]);
    const isLow = this.layout.partX(row, side) < x.left;
    const position = isLow
      ? { x: x.left - 20, anchor: "start" }
      : { x: x.right + 20, anchor: "end" };
    const style = {
      ...position,
      y: this.layout.rowY(row) + 25,
      className: "limit",
      size: 14,
    };
    const attributes = { "data-key": getPartKey(row, `${side}_text`) };
    const content = isLow ? `← ${text}` : `${text} →`;
    return svg("g", { class: "end" }, this.drawEditable(content, style, attributes));
  }

  /** Label a limit, beside the end of its bar, or below that if something's there. */
  drawLimitLabel(row, side) {
    const { x, width, allRows } = this.layout;
    const { outward, anchor } = SIDES[side];
    const limit = row[side];
    const isActive = this.isActive(row, side);
    const position = this.layout.partX(row, side);
    const y = this.layout.rowY(row);

    let text = limit === null ? "no limit" : formatNumber(limit);
    if (isActive && this.isStuck) text += " (at least one limit is needed)";
    const size = isActive ? 15 : 14;
    const length = textWidth(text, size) * (isActive ? 1.08 : 1); // Bold text is wider.
    const style = { className: `limit ${isActive ? "active" : ""}`, size };
    const attributes = { "data-key": getPartKey(row, `${side}_text`) };

    // Leave enough space to grab the end without clicking on the label.
    const inner = position + outward * 14;
    const outer = inner + outward * length;
    const actual = this.layout.actualX(row);
    const isBlocked =
      limit === null ||
      outer < x.left - 14 || // The quantile's name is there.
      outer > width - 28 || // The trash can is there.
      (actual !== null &&
        actual > Math.min(inner, outer) - 12 &&
        actual < Math.max(inner, outer) + 12);
    if (!isBlocked) {
      return this.drawEditable(
        text,
        { ...style, x: inner, y: y + 5, anchor },
        attributes,
      );
    }
    const middle = clamp(position, x.left + length / 2 - 20, x.right - length / 2 + 20);
    if (limit !== null && row === allRows.at(-1)) {
      this.lowLabels.push([middle - length / 2, middle + length / 2]);
    }
    return this.drawEditable(
      text,
      { ...style, x: middle, y: y + 25, anchor: "middle" },
      attributes,
    );
  }
}

/* --------------------------------- Explanation --------------------------------- */

/** The description of a chart's category, or a button to add one. */
class Explanation {
  /** Call `onChange(text)` when the user has changed it, or `onChange()` if they
  didn't. The text is null if they removed it. */
  constructor(onChange) {
    this.onChange = onChange;
    this.host = html("div", "explanation");
    this.source = html("div", "source"); // Where the constraints came from
    this.isEditing = false;
    this.contents = null; // What's being shown now
  }

  show(data) {
    this.data = data;
    this.draw();
  }

  draw() {
    const { can_explain, explanation, provenance, rows } = this.data;
    this.source.textContent = provenance ?? "";
    this.source.hidden = !provenance || !rows.length;
    if (this.isEditing) return; // Don't replace what the user is writing.
    // It's only saved if there are constraints.
    this.host.hidden = !can_explain || !rows.length;
    // Only replace this if necessary, because someone might be clicking it. The height of
    // the text box depends on its width.
    const contents = JSON.stringify([
      this.host.clientWidth,
      this.host.hidden,
      explanation,
    ]);
    if (contents === this.contents) return;
    this.contents = contents;
    if (explanation) this.showBox();
    else this.showButton();
  }

  showButton() {
    const button = linkButton("+ Add a description", () => {
      this.showBox().focus({ preventScroll: true });
    });
    button.setAttribute("aria-label", `${this.data.title}, add a description`);
    this.host.replaceChildren(button);
  }

  showBox() {
    const box = html("textarea", "");
    box.defaultValue = this.data.explanation ?? "";
    box.rows = 1;
    box.placeholder = "Why does it look like this, or why do these limits make sense?";
    box.setAttribute("aria-label", `${this.data.title}, description`);
    box.addEventListener("input", () => fitToText(box));
    box.addEventListener("focus", () => (this.isEditing = true));
    box.addEventListener("blur", () => this.finish(box.value));
    box.addEventListener("keydown", (event) => {
      event.stopPropagation(); // Marimo has its own shortcuts.
      if (event.key === "Escape") box.value = box.defaultValue;
      else if (event.key !== "Enter" || event.shiftKey) return;
      event.preventDefault();
      box.blur();
    });
    this.host.replaceChildren(box);
    fitToText(box); // It doesn't have a size until it's on the page.
    return box;
  }

  finish(text) {
    this.isEditing = false;
    this.contents = null; // Show a button again if there's no text.
    const before = this.data.explanation ?? null;
    this.data.explanation = text.trim() || null;
    this.draw();
    if (this.data.explanation === before) this.onChange();
    else this.onChange(this.data.explanation);
  }
}

/** Make a text box tall enough to show everything in it. */
function fitToText(box) {
  box.style.height = 0; // Otherwise, it never gets smaller.
  box.style.height = `${box.scrollHeight}px`;
}

/* ------------------------------------ Chart ------------------------------------ */

/** One category's chart, which can be edited with the mouse and keyboard. */
class Chart {
  /** Call `sendEdit(edit)` when the user has changed something, or `sendEdit(null)`
  when they're done but nothing changed. */
  constructor(sendEdit) {
    this.sendEdit = sendEdit;
    this.active = null; // The {row, part} that's pointed at, dragged, or has the focus
    this.hovered = null; // The row that the mouse is closest to
    this.typing = null; // The {row, part} whose number is being typed
    this.gesture = null; // What the mouse is doing while its button is down
    this.pendingKeys = null; // Changes made with the arrow keys: {row, before, timer}
    this.isDrawing = false;
    this.isFocusedByMouse = false;
    this.makeElements();
    this.listen();
  }

  makeElements() {
    this.name = html("span", "name");
    this.label = html("span", "label");
    this.status = html("span", "status");
    this.note = html("span", "note");
    this.undoButton = linkButton("Undo last change", () =>
      this.sendEdit({ action: "undo" }),
    );
    this.zoomButton = linkButton("Reset zoom", () => this.resetZoom());
    this.exploreLink = html("a", "link", "Explore ↗");
    this.exploreLink.target = "quantile-explorer"; // Always use the same tab.
    this.exploreLink.title =
      "See how this has changed, who it comes from, and what its constraints would catch";
    this.addButton = linkButton("+ Add a quantile", () => this.addAnother());
    this.addButton.classList.add("add-another");
    this.marks = svg("g");
    this.overlay = svg("g", { class: "overlay" }); // What's drawn under the mouse
    this.svg = svg("svg", {}, this.marks, this.overlay);
    this.explanation = new Explanation((description) =>
      this.sendEdit(
        description === undefined ? null : { action: "describe", description },
      ),
    );
    this.input = html("input", "number"); // For typing on top of a number in the chart
    this.input.hidden = true;
    this.tooltip = html("div", "tooltip");
    this.tooltip.hidden = true;
    this.host = html(
      "div",
      "chart",
      html("div", "title", this.name, this.label, this.status),
      html(
        "div",
        "subtitle",
        this.note,
        this.exploreLink,
        this.zoomButton,
        this.undoButton,
      ),
      this.svg,
      this.addButton,
      this.explanation.host,
      this.explanation.source,
      this.input,
      this.tooltip,
    );
  }

  listen() {
    const on = (element, handlers) => {
      for (const [name, handler] of Object.entries(handlers)) {
        element.addEventListener(name, handler.bind(this));
      }
    };
    on(this.svg, {
      pointerdown: this.onPointerDown,
      pointermove: this.onPointerMove,
      pointerup: this.onPointerUp,
      pointercancel: () => this.endGesture("cancel"),
      pointerleave: this.onPointerLeave,
      click: this.onClick,
      dblclick: this.onDoubleClick,
      keydown: this.onKeyDown,
    });
    // If the SVG listened for these, Chrome would let the whole chart have the focus.
    on(this.host, { focusin: this.onFocus, focusout: this.onBlur });
    on(this.input, {
      keydown: this.onInputKeyDown,
      input: () => (this.tooltip.hidden = true),
      blur: () => this.finishTyping(true),
    });
    this.cancelOnEscape = (event) =>
      event.key === "Escape" && this.endGesture("cancel");
    this.resizes = new ResizeObserver(() => {
      if (this.host.clientWidth !== this.layout?.width) this.draw();
    });
    this.resizes.observe(this.host);
  }

  remove() {
    this.finishEditing();
    window.removeEventListener("keydown", this.cancelOnEscape);
    this.resizes.disconnect();
    cancelAnimationFrame(this.frame);
    this.host.remove();
  }

  /** Is there a change that Python doesn't know about yet? */
  get isBusy() {
    return Boolean(
      this.gesture || this.pendingKeys || this.typing || this.explanation.isEditing,
    );
  }

  /* ---- Showing data ---- */

  /** Show new data from Python. */
  update(data, settings) {
    const { view, active, hovered } = this;
    this.data = new ChartData(data);
    this.settings = settings;
    // The row that's being pointed at has been replaced by a new object.
    this.active = active && this.data.findPart(getPartKey(active.row, active.part));
    this.hovered = this.data.rows.find((row) => row.key === hovered?.key) ?? null;
    this.animateFrom(view);
  }

  /** The limits of both axes: [low, high, top] */
  get targetView() {
    const { low, high, y } = this.data;
    return [low, high, 1.05 * Math.max(...y, 0) || 1];
  }

  /** Slide to a new range instead of jumping, so that it's clear what has moved. */
  animateFrom(before) {
    const after = this.targetView;
    const isStill = matchMedia("(prefers-reduced-motion: reduce)").matches;
    if (!before || isStill || before.every((value, i) => value === after[i])) {
      return this.finishAnimation();
    }
    const mix = (a, b, t, isLog) => (isLog ? a * (b / a) ** t : a + (b - a) * t);
    const start = performance.now();
    const step = (now) => {
      const t = (now - start) / 250;
      if (t >= 1) return this.finishAnimation();
      const eased = 1 - (1 - Math.max(t, 0)) ** 3;
      this.view = after.map((end, i) =>
        mix(before[i], end, eased, this.settings.log && i < 2),
      );
      this.draw();
      this.frame = requestAnimationFrame(step);
    };
    cancelAnimationFrame(this.frame);
    step(start);
  }

  /** Skip the rest of an animation, so that nothing moves away from the mouse. */
  finishAnimation() {
    cancelAnimationFrame(this.frame);
    this.view = this.targetView;
    this.draw();
  }

  /** Draw everything, and keep the focus on a {row, part}, even if its row moves. */
  draw(focused = this.focused) {
    const width = this.host.clientWidth;
    if (!width || !this.data) return;
    const { data, settings, hovered, active, typing } = this;
    const isCumulative = settings.view === "Cumulative";
    // All charts have the same axis titles, so only show them at the left and bottom.
    const { isLeft, isLast } = findPlace(this.host);
    this.layout = new Layout(data, this.view, {
      width,
      isCumulative,
      isLog: settings.log,
    });
    const drawing = new Drawing(data, this.layout, {
      active,
      highlighted: [active?.row, hovered, typing?.row],
      isStuck: this.gesture?.isStuck,
      xTitle: isLast ? settings.x_title : "",
      yTitle: !isLeft ? "" : isCumulative ? "Share at or below" : "Share in each bin",
    });
    const height =
      this.layout.bottom + MARGIN.bottom - (isLast ? 0 : AXIS_TITLE_HEIGHT);
    this.svg.setAttribute("width", width);
    this.svg.setAttribute("height", height);
    this.isDrawing = true; // Ignore changes to the focus that the user didn't make.
    morph(this.marks, drawing.draw());
    if (focused) this.focus(focused);
    this.isDrawing = false;
    this.drawHeader();
    this.explanation.show(data);
  }

  drawHeader() {
    const { rows, title, label: name, description, records } = this.data;
    const nFailing = rows.filter((row) => !row.isPending && !passes(row)).length;
    let status = "";
    let result = "no constraints";
    if (nFailing) {
      status = "fail";
      result = `${nFailing} of ${rows.length} ${nFailing === 1 ? "fails" : "fail"}`;
    } else if (rows.length) {
      status = "pass";
      result = `${rows.length} of ${rows.length} pass`;
    }
    this.status.className = `status ${status}`;
    this.status.textContent = result;
    this.name.textContent = title;
    this.label.textContent = name ? `(${name})` : "";
    // The label may be cut short, so show all of it here.
    const details = [...new Set([name, description])].filter(Boolean).join(": ");
    this.name.title = details;
    this.label.title = details;
    const offChart = this.data.off_chart;
    const extra = offChart ? ` · ${formatShare(offChart)} off chart` : "";
    this.note.textContent = `${records.toLocaleString("en-US")} records${extra}`;
    this.exploreLink.hidden = !this.data.explore_url;
    this.exploreLink.href = this.data.explore_url ?? "";
    this.exploreLink.setAttribute("aria-label", `${title}, explore`);
    this.undoButton.hidden = !this.data.can_undo;
    this.zoomButton.hidden = !this.data.is_zoomed;
    this.addButton.hidden = !records;
    this.addButton.setAttribute("aria-label", `${title}, add a quantile`);
  }

  /* ---- Focus ---- */

  /** The {row, part} that has the keyboard's focus, if it's in this chart */
  get focused() {
    const element = getFocusedElement(this.host);
    return this.marks.contains(element)
      ? this.data.findPart(element.dataset.key)
      : null;
  }

  focus({ row, part }) {
    const element = this.marks.querySelector(`[data-key="${getPartKey(row, part)}"]`);
    element?.focus({ preventScroll: true });
  }

  setActive(active, hovered = this.hovered) {
    const isSame =
      active?.row === this.active?.row && active?.part === this.active?.part;
    if (isSame && hovered === this.hovered) return;
    this.active = active;
    this.hovered = hovered;
    this.draw();
  }

  onFocus({ target }) {
    if (this.isDrawing || !this.marks.contains(target)) return;
    this.isFocusedByMouse = false;
    this.setActive(this.focused);
  }

  onBlur({ target }) {
    if (this.isDrawing || !this.marks.contains(target)) return;
    this.commitKeys();
    this.setActive(null);
  }

  /* ---- Changing constraints ---- */

  /** Add a suggested constraint, and select one of its limits, ready to change. */
  add(row) {
    this.data.add(row);
    this.hideHover();
    this.active = { row, part: row.min === null ? "max" : "min" };
    this.draw(this.active);
    this.sendEdit({ action: "add", ...describeEdit(row, {}) });
  }

  /** Add a constraint on any quantile. The user types which one before Python knows about
  it, so that Python can suggest limits that suit it. */
  addAnother() {
    this.finishEditing();
    this.finishAnimation();
    const quantile = this.data.findGap();
    const row = { min: null, max: null, isNew: true };
    this.data.rows.push(row);
    this.data.setQuantile(row, quantile);
    this.startTyping({ row, part: "quantile" });
  }

  removeRow(row) {
    this.data.remove(row);
    this.active = null;
    this.hovered = null;
    this.draw();
    this.sendEdit({ action: "remove", row: row.id ?? null, quantile: row.quantile });
  }

  /** Change some of a row's values. */
  change(row, changes) {
    const before = { ...row };
    Object.assign(row, changes);
    if (row.quantile !== before.quantile) this.data.setQuantile(row, row.quantile);
    this.draw();
    this.commit(row, before);
  }

  /** Tell Python about a row that has changed, if it's different. */
  commit(row, before) {
    const edit = describeEdit(row, before);
    this.sendEdit(
      Object.keys(edit.changes).length ? { action: "change", ...edit } : null,
    );
  }

  /** Change a limit, rounding it to a tidy number, without crossing the other limit. */
  setLimit(row, side, value) {
    const rounded = roundTo(value, this.layout.x.stepAt(value));
    const other = row[SIDES[side].other];
    if (other === null) {
      row[side] = rounded;
    } else {
      row[side] = side === "min" ? Math.min(rounded, other) : Math.max(rounded, other);
    }
  }

  /* ---- Mouse ---- */

  getPoint(event) {
    const box = this.svg.getBoundingClientRect();
    return [event.clientX - box.left, event.clientY - box.top];
  }

  /** Find the label or button that an event is about. The layout finds the other parts
  by their position, because they're small, and the mouse only needs to be close to
  them. */
  findButton(event) {
    return this.data.findPart(event.target.closest("[data-button]")?.dataset.key);
  }

  onPointerDown(event) {
    if (event.button !== 0 || this.findButton(event)) return; // See onClick.
    this.finishEditing();
    this.finishAnimation();
    this.gesture = this.startGesture(...this.getPoint(event));
    if (!this.gesture) return;
    this.hideHover();
    window.addEventListener("keydown", this.cancelOnEscape);
    this.svg.setPointerCapture(event.pointerId);
    event.preventDefault();
  }

  /** Gestures have functions to call when they `move`, `finish`, or `cancel`. */
  startGesture(px, py) {
    const button = this.layout.findAdd(px, py);
    if (button) return this.startAdding(button.row);
    const handle = this.layout.findHandle(px, py);
    if (handle) return this.startDragging(handle, px);
    return this.layout.isInPlot(px, py) ? this.startZooming(px) : null;
  }

  endGesture(action, ...point) {
    const { gesture } = this;
    if (!gesture) return;
    this.gesture = null;
    window.removeEventListener("keydown", this.cancelOnEscape);
    gesture[action]?.(...point);
    this.sendEdit(null); // Show any data that arrived in the meantime.
  }

  /** Add a constraint once the button is released, unless the mouse has moved away. */
  startAdding(row) {
    return {
      finish: (px, py) => {
        if (this.layout.findAdd(px, py)?.row !== row) return;
        this.add(row);
        this.isFocusedByMouse = true;
      },
    };
  }

  /** Select part of the x-axis by dragging across it, and then zoom in on that. */
  startZooming(startX) {
    const { x, plotBottom } = this.layout;
    const getRange = (px) =>
      [startX, clamp(px, x.left, x.right)].sort((a, b) => a - b);
    const isFarEnough = ([start, end]) => end - start >= ZOOM_DISTANCE;
    return {
      move: (px) => {
        const [start, end] = getRange(px);
        const height = plotBottom - MARGIN.top;
        const selection = rect(start, MARGIN.top, end - start, height, "selection");
        this.overlay.replaceChildren(...(isFarEnough([start, end]) ? [selection] : []));
      },
      finish: (px) => {
        this.hideHover();
        const range = getRange(px);
        if (isFarEnough(range)) this.zoom(range.map(x.toValue));
      },
      cancel: () => this.hideHover(),
    };
  }

  /** Show part of the x-axis. Python will send the details of the distribution there. */
  zoom([low, high]) {
    Object.assign(this.data, { low, high, is_zoomed: true });
    this.animateFrom(this.view);
    this.sendEdit({ action: "zoom", range: [low, high] });
  }

  /** Go back to the limits that Python chose. */
  resetZoom() {
    this.sendEdit({ action: "zoom", range: null });
  }

  /** Drag a limit, or the line that marks a quantile. */
  startDragging({ row, part }, startX) {
    const before = { ...row };
    const offset = startX - this.layout.partX(row, part);
    let hasMoved = false;
    this.active = { row, part };
    this.draw(this.active);
    this.isFocusedByMouse = true;
    const gesture = {
      isStuck: false, // Is the user trying to remove the only limit?
      move: (px) => {
        hasMoved ||= Math.abs(px - startX) >= 2;
        if (!hasMoved) return; // This is only a click so far.
        const position = px - offset;
        if (part === "value") {
          this.data.setQuantile(row, this.layout.findQuantile(position, row));
        } else {
          gesture.isStuck = !this.dragLimit(row, part, position);
        }
        this.draw({ row, part });
      },
      finish: () => {
        this.draw();
        this.commit(row, before);
      },
      cancel: () => {
        Object.assign(row, before);
        this.data.sortRows();
        this.draw({ row, part });
      },
    };
    return gesture;
  }

  /** Move a limit, or remove it past the edge. Return whether that's allowed. */
  dragLimit(row, side, position) {
    const { x } = this.layout;
    const { other, edge, outward } = SIDES[side];
    const past = (position - x[edge]) * outward;
    const isRemoving = past > REMOVE_DISTANCE;
    const isAllowed = !isRemoving || row[other] !== null;
    if (isRemoving && isAllowed) row[side] = null;
    else if (row[side] !== null || past < 0) {
      this.setLimit(row, side, x.toValue(clamp(position, x.left, x.right)));
    }
    return isAllowed;
  }

  onPointerMove(event) {
    const [px, py] = this.getPoint(event);
    if (this.gesture) return this.gesture.move?.(px, py);
    const button = this.findButton(event);
    const target = button ?? this.findTarget(px, py);
    this.setCursor(button ? null : target, this.layout.isInPlot(px, py));
    const key = event.target.closest("[data-row]")?.dataset.row;
    const hovered =
      this.data.rows.find((row) => row.key === key) ?? this.layout.findRow(py);
    this.setActive(target ?? this.focused, hovered);
    if (this.typing) return; // The tooltip might be showing what's wrong with it.
    if (button) this.hideHover();
    else this.showHover(px, py, target);
  }

  onPointerUp(event) {
    const point = this.getPoint(event);
    this.endGesture("finish", ...point);
    this.setCursor(this.findTarget(...point), this.layout.isInPlot(...point));
  }

  onPointerLeave() {
    this.hideHover();
    if (this.gesture) return;
    // Clicking on an end selects it for the arrow keys, but only while the mouse is
    // nearby.
    if (this.isFocusedByMouse && this.focused) getFocusedElement(this.host).blur();
    this.setActive(this.focused, null);
  }

  onClick(event) {
    const button = this.findButton(event);
    if (button) this.press(button);
  }

  onDoubleClick(event) {
    const point = this.getPoint(event);
    const isEmpty = !this.findButton(event) && !this.findTarget(...point);
    if (isEmpty && this.data.is_zoomed && this.layout.isInPlot(...point)) {
      this.resetZoom();
    }
  }

  findTarget(px, py) {
    return this.layout.findAdd(px, py) ?? this.layout.findHandle(px, py);
  }

  /** Buttons set their own cursors. */
  setCursor(target, isInPlot) {
    this.svg.style.cursor = !target
      ? isInPlot
        ? "crosshair"
        : ""
      : target.part === "add"
        ? "pointer"
        : "ew-resize";
  }

  /* ---- Keyboard ---- */

  onKeyDown(event) {
    const target = this.focused;
    if (!target || this.gesture || !this.useKey(event, target)) return;
    event.preventDefault();
    event.stopPropagation(); // Marimo has its own shortcuts.
  }

  /** Enter presses a button, or lets you type a number. Arrow keys move a limit or a
  quantile, ten times as far with Shift. Delete removes a limit. Return whether the key
  does anything. */
  useKey({ key, shiftKey, ctrlKey, metaKey, altKey }, target) {
    const { row, part } = target;
    const isLimit = part in SIDES;
    const direction = ARROW_KEYS[key];
    if (key === "z" && (ctrlKey || metaKey) && this.data.can_undo) {
      this.sendEdit({ action: "undo" });
    } else if (ctrlKey || metaKey || altKey) {
      return false;
    } else if (key === "Enter" || key === " ") {
      this.press(target);
    } else if (/^[\d.-]$/.test(key) && part !== "add" && part !== "remove") {
      this.startTyping(target, key);
    } else if (direction && isLimit) {
      this.changeWithKeys(target, () =>
        this.stepLimit(row, part, direction * (shiftKey ? 10 : 1)),
      );
    } else if (direction && part === "value") {
      this.changeWithKeys(target, () =>
        this.stepQuantile(row, direction, shiftKey ? 0.1 : 0.01),
      );
    } else if ((key === "Delete" || key === "Backspace") && isLimit) {
      this.changeWithKeys(target, () => {
        if (row[SIDES[part].other] !== null) row[part] = null;
      });
    } else {
      return false;
    }
    return true;
  }

  /** Do what a button does. */
  press({ row, part }) {
    if (part === "add") this.add(row);
    else if (part === "remove") this.removeRow(row);
    else this.startTyping({ row, part });
  }

  /** Change a row, but wait until the user stops pressing keys to tell Python. */
  changeWithKeys({ row, part }, change) {
    this.finishAnimation();
    this.pendingKeys ??= { row, before: { ...row } };
    clearTimeout(this.pendingKeys.timer);
    this.pendingKeys.timer = setTimeout(() => this.commitKeys(), 500);
    change();
    this.active = { row, part };
    this.draw(this.active);
  }

  /** Save whatever the user is typing, or changing with the keyboard. */
  finishEditing() {
    const element = getFocusedElement(this.host);
    if (element?.matches("input, textarea")) element.blur();
    this.commitKeys();
  }

  commitKeys() {
    if (!this.pendingKeys) return;
    const { row, before, timer } = this.pendingKeys;
    clearTimeout(timer);
    this.pendingKeys = null;
    this.commit(row, before);
  }

  stepLimit(row, side, nSteps) {
    const { x } = this.layout;
    const value = row[side] ?? x.toValue(x[SIDES[side].edge]);
    this.setLimit(row, side, value + nSteps * x.stepAt(value));
  }

  /** Move to the next quantile, skipping any that already have a constraint. */
  stepQuantile(row, direction, step) {
    let { quantile } = row;
    do {
      const next = roundTo(quantile + direction * step, 0.001);
      // Take smaller steps close to 0 and 1.
      quantile =
        next > 0 && next < 1 ? next : roundTo(quantile + direction * 0.001, 0.001);
      if (quantile <= 0 || quantile >= 1) return;
    } while (this.data.isTaken(quantile, row));
    this.data.setQuantile(row, quantile);
  }

  /* ---- Typing ---- */

  /** Put a text box on top of a number. */
  startTyping({ row, part: target }, firstCharacter) {
    this.commitKeys();
    // A limit can be typed by selecting its end or its label, and a quantile by its
    // line or name.
    const part = target === "value" ? "quantile" : target.replace("_text", "");
    this.typing = { row, part };
    this.active = null;
    this.draw(); // Show the label, so that we know where to put the text box.
    this.hideHover();
    const key = getPartKey(row, part === "quantile" ? part : `${part}_text`);
    const button = this.marks.querySelector(`[data-key="${key}"] .button`);
    const box = button.getBoundingClientRect();
    const host = this.host.getBoundingClientRect();
    const { input } = this;
    input.value = firstCharacter ?? row[part] ?? "";
    input.placeholder = part === "quantile" ? "" : "no limit";
    const description = `quantile ${row.quantile}, ${COLUMN_NAMES[part]}`;
    input.setAttribute("aria-label", `${this.data.title}, ${description}`);
    input.hidden = false;
    // Line up with the label, which grows to the right if it's a maximum.
    const left =
      (part === "max" ? box.left : box.right - input.offsetWidth) - host.left;
    const middle = (box.top + box.bottom) / 2 - host.top;
    input.style.textAlign = part === "max" ? "left" : "right";
    input.style.left = `${clamp(left, 0, this.layout.width - input.offsetWidth)}px`;
    input.style.top = `${middle - input.offsetHeight / 2}px`;
    input.focus({ preventScroll: true });
    if (firstCharacter === undefined) input.select();
  }

  onInputKeyDown(event) {
    event.stopPropagation(); // Marimo has its own shortcuts.
    if (event.key !== "Enter" && event.key !== "Escape") return;
    event.preventDefault();
    const { row, part } = this.typing;
    if (event.key === "Escape") this.input.value = row.isNew ? "" : (row[part] ?? "");
    if (event.key === "Escape" && row.isNew) return this.finishTyping(true); // Cancel it.
    // Go back to where the keyboard was, unless the number has a problem that needs to
    // be fixed.
    if (this.finishTyping(false)) this.focus({ row, part });
  }

  /** Use the number that was typed. If it has a problem, explain it, or give up if
  `isLeaving`. Return whether the user is done typing. */
  finishTyping(isLeaving) {
    if (!this.typing) return true;
    const { row, part } = this.typing;
    const value = parseNumber(this.input.value, part === "quantile");
    const problem = this.data.findProblem(row, part, value);
    if (problem && !isLeaving) {
      this.showTooltip(problem, this.input.offsetLeft, this.input.offsetTop);
      return false;
    }
    this.typing = null;
    this.tooltip.hidden = true;
    this.input.hidden = true;
    this.input.blur(); // Firefox leaves the focus on hidden elements.
    if (row.isNew) this.finishAdding(row, problem ? null : value);
    else this.change(row, problem ? {} : { [part]: value });
    return true;
  }

  /** Add the quantile that was typed, or forget about it if there isn't one. */
  finishAdding(row, quantile) {
    if (quantile === null) {
      this.data.remove(row);
      this.draw();
      this.sendEdit(null); // Show any data that was waiting for this.
      return;
    }
    row.isNew = false;
    this.data.setQuantile(row, quantile);
    this.draw();
    this.sendEdit({ action: "add", row: null, quantile, changes: {} });
  }

  /* ---- Hover ---- */

  /** Show a line and a description of whatever is under the mouse. */
  showHover(px, py, target) {
    const { data, layout } = this;
    const { x, y, bottom, isCumulative } = layout;
    const isInside = px >= x.left && px <= x.right && py >= MARGIN.top && py <= bottom;
    if (!isInside && (!target || target.part === "add")) return this.hideHover();
    const row = layout.findRow(py);
    const value = x.toValue(clamp(px, x.left, x.right));
    const bin = data.x.findLastIndex((edge) => edge <= value); // -1 if there isn't one
    const marks = [];
    // The line of the limit that's being pointed at already shows its position.
    if (!target) marks.push(line(px, MARGIN.top, px, bottom, "crosshair"));
    if (!target && !row && isCumulative && data.x.length) {
      const cy = y.toPixel(data.y[bin] ?? 0);
      marks.push(svg("circle", { cx: px, cy, r: 4, class: "crosshair-dot" }));
    }
    this.overlay.replaceChildren(...marks);

    let text = "";
    if (target?.part === "value") {
      text = "Drag to choose a different quantile";
    } else if (!row && py < layout.plotBottom && data.x.length) {
      const share = formatShare(data.y[bin] ?? 0);
      if (isCumulative) {
        text = `${share} at or below ${formatNumber(value)}`;
      } else if (bin >= 0 && bin < data.y.length) {
        const [start, end] = data.x.slice(bin, bin + 2).map(formatNumber);
        text = `${share} from ${start} to ${end}`;
      }
    }
    const { top } = this.host.getBoundingClientRect();
    this.showTooltip(text, px, this.svg.getBoundingClientRect().top - top + py);
  }

  hideHover() {
    this.overlay.replaceChildren();
    this.tooltip.hidden = true;
  }

  /** Show text above a point in the chart. */
  showTooltip(text, x, y) {
    this.tooltip.textContent = text;
    this.tooltip.hidden = !text;
    const { offsetWidth, offsetHeight } = this.tooltip;
    const isTooWide = x + 16 + offsetWidth > this.host.clientWidth;
    const left = isTooWide ? x - 16 - offsetWidth : x + 16;
    this.tooltip.style.left = `${Math.max(0, left)}px`;
    this.tooltip.style.top = `${y - offsetHeight - 14}px`;
  }
}

/** Find out whether a chart is the first in its row, and whether it's the last in its
column. */
function findPlace(host) {
  const charts = [...host.parentElement.children];
  const position = charts.indexOf(host);
  const secondRow = charts.findIndex(
    (chart, i) => i && chart.offsetLeft === charts[0].offsetLeft,
  );
  const nColumns = secondRow === -1 ? charts.length : secondRow;
  return {
    isLeft: position % nColumns === 0,
    isLast: position + nColumns >= charts.length,
  };
}

/* ----------------------------------- Widget ----------------------------------- */

function render({ model, el }) {
  // marimo should add our CSS, but if the page is ready before the data is, it adds an empty
  // stylesheet instead, and never fills it. So we add it too.
  const style = html("style", "", model.get("_css") ?? "");
  const grid = html("div", "quantile-charts");
  el.append(style, grid);
  let charts = new Map();
  let lastEdit = 0;
  let edits = []; // The ones that Python hasn't applied yet
  let isWaiting = false; // There's new data that can't be shown until the user is done.

  function update() {
    const data = model.get("chart_data");
    if (!data.charts) return;
    // Python hasn't seen our latest edit yet, but it will soon, and then it'll send new
    // data.
    if (data.applied < lastEdit) return;
    lastEdit = data.applied;
    edits = edits.filter((edit) => edit.n > data.applied);
    isWaiting = [...charts.values()].some((chart) => chart.isBusy);
    if (isWaiting) return;

    styleGrid(grid, data);
    const before = charts;
    charts = new Map(
      data.charts.map(({ key, category }) => [
        key,
        before.get(key) ?? new Chart((edit) => sendEdit(category, edit)),
      ]),
    );
    before.forEach((chart, key) => charts.has(key) || chart.remove());
    const hosts = [...charts.values()].map((chart) => chart.host);
    if (hosts.some((host, i) => host !== grid.children[i]))
      grid.replaceChildren(...hosts);
    for (const item of data.charts) charts.get(item.key).update(item, data);
  }

  function sendEdit(category, edit) {
    if (edit) {
      lastEdit += 1;
      edits = [...edits, { n: lastEdit, category, ...edit }];
      model.set("edits", edits);
      model.save_changes();
    } else if (isWaiting) {
      update();
    }
  }

  model.on("change:chart_data", update);
  update();
  return () => charts.forEach((chart) => chart.remove());
}

function styleGrid(grid, { colors, charts_per_row: n }) {
  for (const [name, color] of Object.entries(colors))
    grid.style.setProperty(`--${name}`, color);
  // Fill the whole width. If there aren't enough charts to fill a row, make them wider.
  // Take away an extra pixel, in case the width is rounded up.
  const width = `calc((100% - ${(n - 1) * GAP + 1}px) / ${n})`;
  const minWidth = `max(${width}, min(${MIN_WIDTH}px, 100%))`;
  grid.style.columnGap = `${GAP}px`;
  grid.style.gridTemplateColumns = `repeat(auto-fit, minmax(${minWidth}, 1fr))`;
}

// The tests use these, but marimo only uses `render`.
export {
  ChartData,
  Layout,
  describeEdit,
  describeRange,
  formatNumber,
  formatShare,
  linearTicks,
  logTicks,
  makeScale,
  niceStep,
  parseNumber,
  passes,
  roundTo,
};
export default { render };
