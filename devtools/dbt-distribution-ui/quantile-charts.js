/* Charts of weighted distributions, with bars that show the range allowed for each
quantile.

This is an anywidget. Its `chart_data` trait comes from Python, and has everything that's
needed to draw the charts:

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
  - x, y: the distribution. In a histogram, x has the edges of the bins, so it has one
    more item than y, which has the share in each bin. In the cumulative view, y is the
    share of the weight at or below each x.
  - rows: the constraints, sorted by quantile. Each has a quantile, its current value,
    and the min and max allowed. Any of the last three can be null.

After some helper functions, there's a class for each job:

- Layout: where everything goes, and what's at a given point.
- Drawing: turns the data and the layout into SVG.
- Chart: shows a category, and responds to the mouse, using all of the above.

`render`, at the end, makes a Chart for each category.

Whenever something changes, a Chart makes a new Layout and draws all of its SVG again.
That's fast enough, and means there's only one way to draw things.
*/

const MARGIN = { left: 98, right: 48, top: 10, bottom: 58 };
const ROW_HEIGHT = 60; // For each quantile, below the histogram
const ROW_GAP = 14; // Between the histogram and the first quantile
const AXIS_TITLE_HEIGHT = 26; // How much space the title of the x-axis needs
const BAR_HEIGHT = 12;
const ARROW_LENGTH = 16;
const MIN_WIDTH = 330; // Show fewer charts in each row if they'd be narrower than this.
const GAP = 24; // Between charts
const FONT = "PT Sans, sans-serif";

// How the two ends of a bar differ
const SIDES = {
  min: { edge: "left", outward: -1, anchor: "end" },
  max: { edge: "right", outward: 1, anchor: "start" },
};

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

const canvas = document.createElement("canvas").getContext("2d");
function textWidth(text, size) {
  canvas.font = `${size}px ${FONT}`;
  return canvas.measureText(text).width;
}

/* --------------------------------- Constraints --------------------------------- */

// Each constraint is a row: {quantile, value, min, max}. `value` is the quantile's actual
// value. A limit is null if there isn't one, but there's always at
// least one.

const passes = ({ value, min, max }) =>
  value !== null && (min === null || value >= min) && (max === null || value <= max);

/* ----------------------------------- Layout ----------------------------------- */

/** Where everything goes in a chart, and what's at a given point. */
class Layout {
  constructor(data, { width, isCumulative, isLog }) {
    const { low, high } = data;
    const top = 1.05 * Math.max(...data.y, 0) || 1;
    this.data = data;
    this.width = width;
    this.isCumulative = isCumulative;
    // Keep about the same proportions at any width, but don't fill the whole screen.
    const plotHeight = isCumulative
      ? clamp(0.62 * width, 300, 700)
      : clamp(0.5 * width, 240, 560);
    this.plotBottom = MARGIN.top + plotHeight;
    // The cumulative view shows the constraints on top of the curve instead.
    const hasRowsBelow = !isCumulative && data.rows.length > 0;
    this.bottom =
      this.plotBottom + (hasRowsBelow ? ROW_GAP + ROW_HEIGHT * data.rows.length : 0);
    this.x = makeScale(low, high, MARGIN.left, width - MARGIN.right, isLog);
    const [yLow, yHigh] = isCumulative ? [-0.03, 1.03] : [0, top];
    this.y = makeScale(yLow, yHigh, this.plotBottom, MARGIN.top);
    this.yTicks = isCumulative ? [0, 0.2, 0.4, 0.6, 0.8, 1] : linearTicks(0, top, 6);
  }

  /** The vertical position of a constraint */
  rowY(row) {
    if (this.isCumulative) return this.y.toPixel(row.quantile);
    return this.plotBottom + ROW_GAP + ROW_HEIGHT * (this.data.rows.indexOf(row) + 0.6);
  }

  /** The position of a "min", "max" or "value". Missing limits are at the edges. */
  partX(row, part) {
    return row[part] === null ? this.x[SIDES[part].edge] : this.x.toPixel(row[part]);
  }

  /** Is this limit on the chart? It isn't if it's 0 on a log scale, for example. */
  isLimitVisible(row, side) {
    const position = this.partX(row, side);
    return position >= this.x.left && position <= this.x.right;
  }

  /** Where the actual value of a quantile is, or null if it's not on the chart */
  actualX(row) {
    const position = row.value === null ? -Infinity : this.x.toPixel(row.value);
    return position >= this.x.left && position <= this.x.right ? position : null;
  }

  /** Find the constraint at this height. */
  findRow(py) {
    const reach = this.isCumulative ? 10 : ROW_HEIGHT / 2;
    return this.data.rows.find((row) => Math.abs(py - this.rowY(row)) < reach);
  }
}

/* ----------------------------------- Drawing ----------------------------------- */

/** Draws a chart's SVG. This only reads the chart's state, and never changes it. */
class Drawing {
  /** The options are:
  - highlighted: the row to show everything about, including what's usually hidden
  - xTitle, yTitle: titles for the axes, which are blank if another chart shows them */
  constructor(data, layout, options) {
    Object.assign(this, { data, layout }, options);
    this.lowLabels = []; // Where there are labels just above the x-axis: [left, right]
  }

  draw() {
    const { data, layout } = this;
    // Do this before the axes, which leave space for the lowest labels.
    const rows = data.rows.map((row) => this.drawRow(row));
    return group(
      group(...this.drawAxes()),
      group(...data.rows.map((row) => this.drawBar(row))),
      group(...this.drawDistribution()), // Above the bars, so they don't hide the curve
      group(...rows),
    );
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

  /** Draw the range that one constraint allows. */
  drawBar(row) {
    const { x } = this.layout;
    const [start, end] = ["min", "max"].map((side) =>
      clamp(this.layout.partX(row, side), x.left, x.right),
    );
    const top = this.layout.rowY(row) - BAR_HEIGHT / 2;
    return rect(start, top, end - start, BAR_HEIGHT, "allowed");
  }

  /** Draw a quantile's name, the ends of its bar, and its actual value. */
  drawRow(row) {
    // The cumulative view's y-axis shows quantiles, so only cover its labels on demand.
    const hasName = row === this.highlighted || !this.layout.isCumulative;
    return group(
      ...(hasName ? [this.drawName(row)] : []),
      this.drawEnd(row, "min"),
      this.drawEnd(row, "max"),
      this.drawActual(row),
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
      label(right - textWidth(text, 15) - 6, y + 5, "end", `mark ${status}`, mark),
      label(right, y + 5, "end", "tick", text),
    );
  }

  /** Mark the actual value of a quantile, on its bar and in the histogram. */
  drawActual(row) {
    const { x, plotBottom, isCumulative } = this.layout;
    const actual = this.layout.actualX(row);
    if (actual === null) return group();
    const y = this.layout.rowY(row);
    const status = passes(row) ? "pass" : "fail";
    const mark = svg("g", { class: `actual-handle ${status}` });
    const { top } = MARGIN;
    if (!isCumulative) {
      mark.append(
        line(actual, top, actual, plotBottom, "actual-line"),
        svg("path", { d: `M${actual - 6} ${top - 8}h12l-6 9Z`, class: "actual-grip" }),
      );
    }
    // Use a smaller dot if it would hide a limit.
    const isCrowded = [row.min, row.max].some(
      (limit) => limit !== null && Math.abs(x.toPixel(limit) - actual) < 11,
    );
    mark.append(
      status === "pass"
        ? svg("circle", { cx: actual, cy: y, r: isCrowded ? 5 : 7, class: "actual" })
        : svg("path", {
            d: `M${actual - 6} ${y - 6}l12 12m0 -12l-12 12`,
            class: "actual cross",
          }),
      this.drawActualLabel(row, actual),
    );
    return mark;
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
    const position = layout.partX(row, side);
    const y = layout.rowY(row);
    const end = group(
      limit === null
        ? this.drawArrow(position, y, SIDES[side].outward)
        : rect(position - 3.5, y - 12, 7, 24, "grip", 3),
    );
    // The curve is in the way of these in the cumulative view, so show them on demand.
    if (row === this.highlighted || (limit !== null && !layout.isCumulative)) {
      end.append(this.drawLimitLabel(row, side));
    }
    return end;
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
    const y = this.layout.rowY(row) + 25;
    return isLow
      ? label(x.left - 20, y, "start", "limit", `← ${text}`)
      : label(x.right + 20, y, "end", "limit", `${text} →`);
  }

  /** Label a limit, beside the end of its bar, or below that if something's there. */
  drawLimitLabel(row, side) {
    const { x, width } = this.layout;
    const { outward, anchor } = SIDES[side];
    const limit = row[side];
    const position = this.layout.partX(row, side);
    const y = this.layout.rowY(row);

    const text = limit === null ? "no limit" : formatNumber(limit);
    const length = textWidth(text, 14);
    const inner = position + outward * 14;
    const outer = inner + outward * length;
    const actual = this.layout.actualX(row);
    const isBlocked =
      limit === null ||
      outer < x.left - 14 || // The quantile's name is there.
      outer > width ||
      (actual !== null &&
        actual > Math.min(inner, outer) - 12 &&
        actual < Math.max(inner, outer) + 12);
    if (!isBlocked) return label(inner, y + 5, anchor, "limit", text);
    const middle = clamp(position, x.left + length / 2 - 20, x.right - length / 2 + 20);
    if (limit !== null && row === this.data.rows.at(-1)) {
      this.lowLabels.push([middle - length / 2, middle + length / 2]);
    }
    return label(middle, y + 25, "middle", "limit", text);
  }
}

/* ------------------------------------ Chart ------------------------------------ */

/** One category's chart */
class Chart {
  constructor() {
    this.hovered = null; // The row that the mouse is closest to
    this.makeElements();
    this.listen();
  }

  makeElements() {
    this.name = html("span", "name");
    this.label = html("span", "label");
    this.status = html("span", "status");
    this.note = html("span", "note");
    this.marks = svg("g");
    this.overlay = svg("g", { class: "overlay" }); // What's drawn under the mouse
    this.svg = svg("svg", {}, this.marks, this.overlay);
    this.tooltip = html("div", "tooltip");
    this.tooltip.hidden = true;
    this.host = html(
      "div",
      "chart",
      html("div", "title", this.name, this.label, this.status),
      html("div", "subtitle", this.note),
      this.svg,
      this.tooltip,
    );
  }

  listen() {
    this.svg.addEventListener("pointermove", (event) => this.onPointerMove(event));
    this.svg.addEventListener("pointerleave", () => this.onPointerLeave());
    this.resizes = new ResizeObserver(() => {
      if (this.host.clientWidth !== this.layout?.width) this.draw();
    });
    this.resizes.observe(this.host);
  }

  remove() {
    this.resizes.disconnect();
    this.host.remove();
  }

  /* ---- Showing data ---- */

  /** Show new data from Python. */
  update(data, settings) {
    this.data = data;
    this.settings = settings;
    this.hovered = null;
    this.draw();
  }

  draw() {
    const width = this.host.clientWidth;
    if (!width || !this.data) return;
    const { data, settings, hovered } = this;
    const isCumulative = settings.view === "Cumulative";
    // All charts have the same axis titles, so only show them at the left and bottom.
    const { isLeft, isLast } = findPlace(this.host);
    this.layout = new Layout(data, {
      width,
      isCumulative,
      isLog: settings.log,
    });
    const drawing = new Drawing(data, this.layout, {
      highlighted: hovered,
      xTitle: isLast ? settings.x_title : "",
      yTitle: !isLeft ? "" : isCumulative ? "Share at or below" : "Share in each bin",
    });
    const height =
      this.layout.bottom + MARGIN.bottom - (isLast ? 0 : AXIS_TITLE_HEIGHT);
    this.svg.setAttribute("width", width);
    this.svg.setAttribute("height", height);
    this.marks.replaceChildren(drawing.draw());
    this.drawHeader();
  }

  drawHeader() {
    const { rows, title, label: name, description, records } = this.data;
    const nFailing = rows.filter((row) => !passes(row)).length;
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
  }

  /* ---- Hover ---- */

  getPoint(event) {
    const box = this.svg.getBoundingClientRect();
    return [event.clientX - box.left, event.clientY - box.top];
  }

  onPointerMove(event) {
    const [px, py] = this.getPoint(event);
    this.setHovered(this.layout.findRow(py) ?? null);
    this.showHover(px, py);
  }

  onPointerLeave() {
    this.hideHover();
    this.setHovered(null);
  }

  setHovered(row) {
    if (row === this.hovered) return;
    this.hovered = row;
    this.draw();
  }

  /** Show a line and a description of whatever is under the mouse. */
  showHover(px, py) {
    const { data, layout } = this;
    const { x, y, bottom, isCumulative } = layout;
    const isInside = px >= x.left && px <= x.right && py >= MARGIN.top && py <= bottom;
    if (!isInside) return this.hideHover();
    const row = layout.findRow(py);
    const value = x.toValue(clamp(px, x.left, x.right));
    const bin = data.x.findLastIndex((edge) => edge <= value); // -1 if there isn't one
    const marks = [line(px, MARGIN.top, px, bottom, "crosshair")];
    if (!row && isCumulative && data.x.length) {
      const cy = y.toPixel(data.y[bin] ?? 0);
      marks.push(svg("circle", { cx: px, cy, r: 4, class: "crosshair-dot" }));
    }
    this.overlay.replaceChildren(...marks);

    let text = "";
    if (!row && py < layout.plotBottom && data.x.length) {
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
  const grid = html("div", "quantile-charts");
  el.append(grid);
  let charts = new Map();

  function update() {
    const data = model.get("chart_data");
    if (!data.charts) return;

    styleGrid(grid, data);
    const before = charts;
    charts = new Map(
      data.charts.map(({ key }) => [key, before.get(key) ?? new Chart()]),
    );
    before.forEach((chart, key) => charts.has(key) || chart.remove());
    const hosts = [...charts.values()].map((chart) => chart.host);
    if (hosts.some((host, i) => host !== grid.children[i]))
      grid.replaceChildren(...hosts);
    for (const item of data.charts) charts.get(item.key).update(item, data);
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

export default { render };
