// Tests of the calculations in quantile-charts.js, which don't need a browser. Run them with
// `node --test`, or with pytest, using javascript_test.py. The tests of what it looks like, and
// of the mouse and keyboard, are in chart_widget_test.py.

import assert from "node:assert/strict";
import { test } from "node:test";

// The module measures text as soon as it's imported.
globalThis.document = {
  createElement: () => ({
    getContext: () => ({ measureText: (text) => ({ width: 8 * text.length }) }),
  }),
};
const {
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
} = await import("../quantile-charts.js");

/* ---------------------------------- Numbers ---------------------------------- */

test("numbers have about 4 digits", () => {
  const examples = [
    [0, "0"],
    [28.05, "28.05"],
    [22931.6, "22,932"],
    [0.0123456, "0.01235"],
    [-1.5, "-1.5"],
    [0.00001234, "0.0000123"],
    [1234567890, "1230000000"],
  ];
  for (const [value, text] of examples) assert.equal(formatNumber(value), text);
});

test("tiny shares don't look like zero", () => {
  assert.equal(formatShare(0), "0.0%");
  assert.equal(formatShare(0.0004), "<0.1%");
  assert.equal(formatShare(0.1234), "12.3%");
});

test("numbers can be typed in several ways", () => {
  assert.equal(parseNumber("1,234.5", false), 1234.5);
  assert.equal(parseNumber(" ", false), null);
  assert.equal(parseNumber("5%", true), 0.05);
  assert.equal(parseNumber("0.05", true), 0.05);
  assert.ok(Number.isNaN(parseNumber("5%", false)));
  assert.ok(Number.isNaN(parseNumber("abc", true)));
});

test("rounding doesn't leave extra digits", () => {
  assert.equal(roundTo(0.1 + 0.2, 0.1), 0.3);
  assert.equal(roundTo(17.4, 5), 15);
});

/* ----------------------------------- Scales ----------------------------------- */

test("steps are 1, 2 or 5 times a power of 10", () => {
  const examples = [
    [0.03, 0.05],
    [1, 1],
    [1.1, 2],
    [6, 10],
    [250, 500],
  ];
  for (const [size, step] of examples) {
    assert.ok(Math.abs(niceStep(size) - step) < 1e-9 * step, `${size}`);
  }
});

test("ticks are round numbers inside of the axis", () => {
  assert.deepEqual(linearTicks(16, 29, 6), [20, 25]);
  assert.deepEqual(linearTicks(0, 0.31, 4), [0, 0.1, 0.2, 0.3]);
  assert.deepEqual(logTicks(0.5, 30, 8), [0.5, 1, 2, 5, 10, 20]);
  assert.deepEqual(logTicks(1, 1e6, 4), [1, 100, 1e4, 1e6]);
});

for (const isLog of [false, true]) {
  test(`${isLog ? "log" : "linear"} scales convert in both directions`, () => {
    const scale = makeScale(2, 200, 100, 500, isLog);
    assert.equal(scale.toPixel(2), 100);
    assert.ok(Math.abs(scale.toPixel(200) - 500) < 1e-9);
    for (const value of [2, 7.5, 60, 199]) {
      assert.ok(Math.abs(scale.toValue(scale.toPixel(value)) - value) < 1e-9);
      // Dragging a limit by a few pixels always changes it.
      const step = scale.stepAt(value);
      const pixels = scale.toPixel(value + step) - scale.toPixel(value);
      assert.ok(pixels > 2.5 && pixels < 9, `${value}: ${pixels}`);
    }
  });
}

test("zero is off the left side of a log scale", () => {
  assert.equal(makeScale(1, 10, 0, 100, true).toPixel(0), -Infinity);
  assert.equal(makeScale(1, 10, 0, 100, true).toPixel(-3), -Infinity);
});

/* --------------------------------- Constraints --------------------------------- */

const makeRow = (quantile, value, min, max) => ({ id: quantile, quantile, value, min, max });

/** The value of every quantile q is 100q. */
const makeData = (rows, missing = []) =>
  new ChartData({
    rows,
    missing,
    quantile_values: Array.from({ length: 999 }, (_, i) => (i + 1) / 10),
  });

test("limits include their own value", () => {
  assert.ok(passes(makeRow(0.5, 5, 5, 5)));
  assert.ok(passes(makeRow(0.5, 5, null, 5)));
  assert.ok(!passes(makeRow(0.5, 5.01, null, 5)));
  assert.ok(!passes(makeRow(0.5, 4.99, 5, null)));
  assert.ok(!passes(makeRow(0.5, null, 5, null)), "there's no data");
});

test("ranges are described in words", () => {
  assert.equal(describeRange({ min: 1, max: null }), "at least 1");
  assert.equal(describeRange({ min: null, max: 2 }), "at most 2");
  assert.equal(describeRange({ min: 1, max: 2 }), "1 to 2");
});

test("edits only have what changed, by the names that Python uses", () => {
  const before = makeRow(0.5, 5, 1, 9);
  assert.deepEqual(describeEdit({ ...before, max: null }, before), {
    row: 0.5,
    quantile: 0.5,
    changes: { max_value: null },
  });
  assert.deepEqual(describeEdit({ ...before, quantile: 0.6 }, before), {
    row: 0.5,
    quantile: 0.5, // Python finds the row by its old quantile.
    changes: { quantile: 0.6 },
  });
  assert.deepEqual(describeEdit(before, before).changes, {});
});

test("editing a chart doesn't change the data that it came from", () => {
  const rows = [makeRow(0.5, 5, 1, 9)];
  const data = makeData(rows);
  data.rows[0].min = 3;
  assert.equal(rows[0].min, 1);
});

test("rows keep their names when others are added", () => {
  const data = makeData([makeRow(0.5, 50, 1, null), makeRow(0.5, 50, null, 99)]);
  const names = data.rows.map((row) => row.key);
  assert.equal(new Set(names).size, 2);
  data.add(makeRow(0.05, 5, 1, null));
  assert.deepEqual(data.rows.map((row) => row.quantile), [0.05, 0.5, 0.5]);
  assert.deepEqual(data.rows.slice(1).map((row) => row.key), names);
  const [first] = data.rows;
  assert.deepEqual(data.findPart(`${first.key}-min`), { row: first, part: "min" });
  assert.equal(data.findPart("0.9-1-min"), null);
});

test("new quantiles are in the widest gap", () => {
  assert.equal(makeData([]).findGap(), 0.5);
  assert.equal(makeData([makeRow(0.5, 50, 1, null)]).findGap(), 0.25);
  const data = makeData([0.05, 0.5, 0.95].map((q) => makeRow(q, 100 * q, 1, null)));
  assert.equal(data.findGap(), 0.25);
});

test("changing a quantile finds its value, if we know that", () => {
  const data = makeData([makeRow(0.5, 50, 1, null)]);
  const [row] = data.rows;
  data.setQuantile(row, 0.9);
  assert.deepEqual([row.value, row.isPending], [90, false]);
  data.setQuantile(row, 0.0005);
  assert.deepEqual([row.value, row.isPending], [null, true]);
});

test("problems with typed numbers are explained", () => {
  const data = makeData([makeRow(0.05, 5, 1, null), makeRow(0.5, 50, 40, 60)]);
  const [low, middle] = data.rows;
  assert.equal(data.findProblem(middle, "min", 45), null);
  assert.equal(data.findProblem(middle, "min", null), null);
  assert.match(data.findProblem(middle, "min", 61), /can't be more than 60/);
  assert.match(data.findProblem(middle, "max", 39), /can't be less than 40/);
  assert.match(data.findProblem(middle, "max", Number.NaN), /number/);
  assert.match(data.findProblem(low, "min", null), /At least one/);
  assert.match(data.findProblem(low, "quantile", 0.5), /already/);
  assert.match(data.findProblem(low, "quantile", 1.5), /between 0 and 1/);
});

/* ----------------------------------- Layout ----------------------------------- */

const makeLayout = (data, options = {}) =>
  new Layout(data, [0, 100, 0.2], {
    width: 600,
    isCumulative: false,
    isLog: false,
    ...options,
  });

test("both ends of a bar and its value can be grabbed", () => {
  const data = makeData([makeRow(0.5, 50, 20, 80), makeRow(0.9, 90, null, 95)]);
  const layout = makeLayout(data);
  const [row, other] = data.rows;
  const y = layout.rowY(row);
  for (const part of ["min", "max", "value"]) {
    assert.deepEqual(layout.findHandle(layout.partX(row, part), y), { row, part });
  }
  assert.equal(layout.findHandle(layout.x.toPixel(35), y), null);
  // An open end has an arrow that can be dragged to add a limit.
  const arrow = layout.findHandle(layout.x.left - 8, layout.rowY(other));
  assert.deepEqual(arrow, { row: other, part: "min" });
  // The line in the histogram can be dragged from anywhere.
  assert.equal(layout.findHandle(layout.partX(row, "value"), 40).part, "value");
});

test("dragging a value finds a round quantile nearby", () => {
  const data = makeData([makeRow(0.5, 50, 20, 80), makeRow(0.9, 90, null, 95)]);
  const layout = makeLayout(data);
  const [row] = data.rows;
  assert.equal(layout.findQuantile(layout.x.toPixel(25.1), row), 0.25);
  assert.notEqual(layout.findQuantile(layout.x.toPixel(90), row), 0.9, "it's taken");
  const lowest = layout.findQuantile(-1000, row);
  assert.ok(lowest > 0 && lowest < 0.02);
});

test("limits of zero are hidden on a log scale", () => {
  const data = makeData([makeRow(0.5, 50, 0, 80)]);
  const layout = new Layout(data, [1, 100, 0.2], {
    width: 600,
    isCumulative: false,
    isLog: true,
  });
  assert.ok(!layout.isLimitVisible(data.rows[0], "min"));
  assert.ok(layout.isLimitVisible(data.rows[0], "max"));
});
