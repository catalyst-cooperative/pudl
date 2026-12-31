import marimo

__generated_with = "0.26.1"
app = marimo.App(width="columns")


@app.cell
def _():
    import os
    import subprocess
    from pathlib import Path

    import duckdb
    import jinja2
    import marimo as mo
    import numpy as np
    import plotly.graph_objects as go
    import polars as pl
    import yaml
    from plotly.subplots import make_subplots

    return (
        Path,
        duckdb,
        go,
        jinja2,
        make_subplots,
        mo,
        np,
        os,
        pl,
        subprocess,
        yaml,
    )


@app.cell(hide_code=True)
def intro(mo):
    mo.md(r"""
    # What's wrong with `expect_quantile_constraints`?

    This notebook runs the **actual dbt macro** (`dbt/macros/weighted_quantile.sql`, pinned to
    commit `1d230592c5` so that it still shows the bug after the fix) against the real data in
    `$PUDL_OUTPUT/parquet`, and compares it with a plain weighted quantile.

    | # | Problem | Consequence |
    |---|---------|-------------|
    | 1 | **Tied values** put the curve in the wrong place | Tail quantiles are wrong when one value is common |
    | 2 | A quantile that can't be computed counts as a **pass** | Some tests check nothing at all |
    | 3 | Quantiles 0 and 1 can **never** be computed | Min/max checks never fail |
    | 4 | `group_by` is **ignored** when there's a weight column | None today, because no test uses it |

    **The fix** uses a simpler definition: the smallest reported value that has at least that share of
    the weight at or below it. If there's no data, the test fails. Everything labeled "actual" or
    "correct" below uses that definition.

    The last section covers a separate *data* question: what FERC's zero water-limited capacities mean.
    """)


@app.cell(hide_code=True)
def helpers(Path, duckdb, go, jinja2, mo, np, os, subprocess):
    BLUE, ORANGE = "#4c9be0", "#c8823c"
    GOOD, BAD = "#98c379", "#e06c75"
    INK, MUTED, GRID, SURFACE = "#dfe3ea", "#9da5b4", "#3b414d", "#282c34"

    REPO = Path(mo.notebook_dir()).resolve().parents[1]
    PINNED = "1d230592c5"
    con = duckdb.connect()
    con.execute("SET threads = 4")

    def git_show(path):
        """Contents of a file from before the fix."""
        return subprocess.run(
            ["git", "show", f"{PINNED}:{path}"],
            capture_output=True,
            text=True,
            check=True,
            cwd=REPO,
        ).stdout

    macro_source = git_show("dbt/macros/weighted_quantile.sql")
    weighted_quantile_sql = (
        jinja2.Environment().from_string(macro_source).module.weighted_quantile
    )

    def table(name):
        return f"read_parquet('{os.environ['PUDL_OUTPUT']}/parquet/{name}.parquet')"

    def dbt_quantile(relation, col, weight, q, where=None):
        """Run the real dbt macro. None means the query returned no usable value."""
        row = con.execute(
            weighted_quantile_sql(relation, col, weight, q, where)
        ).fetchone()
        return None if row is None else row[0]

    def load(relation, col, weight="1", where=None):
        """Sorted values and weights, with the null filter the dbt macro uses."""
        cond = f"AND ({where})" if where else ""
        d = con.execute(
            f"SELECT ({col})::DOUBLE AS v, ({weight})::DOUBLE AS w FROM {relation} "
            f"WHERE ({col}) IS NOT NULL AND ({weight}) IS NOT NULL {cond} ORDER BY v"
        ).fetchnumpy()
        return np.asarray(d["v"], float), np.asarray(d["w"], float)

    def plain_quantile(v, w, q):
        """Smallest observed value with at least a fraction q of the weight at or below it."""
        v, w = v[w > 0], w[w > 0]
        if len(v) == 0:
            return None
        c = np.cumsum(w)
        return float(v[min(np.searchsorted(c, q * c[-1], side="left"), len(v) - 1)])

    def dbt_curve(v, w):
        """The (value, probability) points that the dbt macro interpolates between."""
        c = np.cumsum(w)
        p = (c[np.searchsorted(v, v, side="right") - 1] - 0.5 * w) / c[-1]
        order = np.argsort(p, kind="stable")
        return v[order], p[order]

    def style(fig, title, height=420, **layout):
        fig.update_layout(
            title=dict(text=title, font=dict(size=16, color=INK), x=0, xanchor="left"),
            paper_bgcolor=SURFACE,
            plot_bgcolor=SURFACE,
            height=height,
            font=dict(color=MUTED, size=13),
            margin=dict(l=70, r=30, t=90, b=55),
            legend=dict(
                orientation="h", y=1.02, yanchor="bottom", x=0, font=dict(color=INK)
            ),
            hoverlabel=dict(bgcolor="#21252b", font=dict(color=INK)),
            **layout,
        )
        fig.update_xaxes(gridcolor=GRID, zeroline=False)
        fig.update_yaxes(gridcolor=GRID, zeroline=False)
        return fig

    def compare_curves(v, w, title, xtitle, q=None, xrange=None, height=430):
        """Actual cumulative distribution vs the curve dbt reads quantiles from."""
        c = np.cumsum(w) / np.sum(w)
        dv, dp = dbt_curve(v, w)
        fig = go.Figure()
        fig.add_scatter(
            x=np.r_[v[0], v],
            y=np.r_[0, c],
            mode="lines",
            line=dict(color=BLUE, width=2, shape="hv"),
            name="Actual cumulative weight",
            hovertemplate="%{x:.4g}: %{y:.1%} of weight<extra>actual</extra>",
        )
        fig.add_scatter(
            x=dv,
            y=dp,
            mode="lines+markers",
            line=dict(color=ORANGE, width=2),
            marker=dict(size=8),
            name="Curve the dbt macro uses",
            hovertemplate="%{x:.4g} at %{y:.1%}<extra>dbt</extra>",
        )
        if q is not None:
            fig.add_hline(
                y=q,
                line=dict(color=MUTED, dash="dot", width=1),
                annotation_text=f"quantile {q:g}",
                annotation_font_color=INK,
                annotation_position="top right",
            )
        fig.update_yaxes(title="Share of weight", tickformat=".0%", range=[-0.02, 1.04])
        fig.update_xaxes(title=xtitle, range=xrange)
        return style(fig, title, height)

    def one_row(sql):
        """First row of a query, as a dict."""
        cur = con.execute(sql)
        names = [d[0] for d in cur.description]
        return dict(zip(names, cur.fetchone()))

    def fmt(x):
        return "**nothing**" if x is None else f"{x:,.4g}"

    return (
        BLUE,
        GOOD,
        INK,
        ORANGE,
        PINNED,
        REPO,
        SURFACE,
        compare_curves,
        dbt_curve,
        dbt_quantile,
        fmt,
        git_show,
        load,
        one_row,
        plain_quantile,
        style,
        table,
    )


@app.cell(hide_code=True)
def how_it_should_work(
    BLUE,
    GOOD,
    INK,
    SURFACE,
    go,
    load,
    mo,
    np,
    plain_quantile,
    style,
    table,
):
    _v, _w = load(
        table("out_eia923__monthly_boiler_fuel"),
        "fuel_mmbtu_per_unit",
        "fuel_consumed_units",
        "energy_source_code='BIT'",
    )
    _grid = np.linspace(0.0005, 0.9995, 600)
    _c = np.cumsum(_w) / _w.sum()
    _x = _v[np.searchsorted(_c, _grid)]
    _fig = go.Figure()
    _fig.add_scatter(
        x=_x,
        y=_grid,
        mode="lines",
        line=dict(color=BLUE, width=2),
        showlegend=False,
        hovertemplate="%{x:.2f} mmbtu/ton: %{y:.1%} of weight<extra></extra>",
    )
    _lo, _hi = 14, 32
    for _q, _a, _b in [(0.05, 17.0, None), (0.5, 20.5, 26.5), (0.95, None, 30.0)]:
        _val = plain_quantile(_v, _w, _q)
        _fig.add_scatter(
            x=[_a or _lo, _b or _hi],
            y=[_q, _q],
            mode="lines",
            showlegend=False,
            line=dict(color=GOOD, width=8),
            opacity=0.45,
            hoverinfo="skip",
        )
        _fig.add_scatter(
            x=[_val],
            y=[_q],
            mode="markers+text",
            showlegend=False,
            marker=dict(color=INK, size=10, line=dict(color=SURFACE, width=2)),
            text=[f"✓ q{_q:g} = {_val:.1f}"],
            textposition="top left" if _q > 0.1 else "top right",
            textfont=dict(color=INK),
            hovertemplate=f"quantile {_q:g} = {_val:.2f}<extra></extra>",
        )
    _fig.update_xaxes(
        title="Heat content of bituminous coal burned (mmbtu/ton)", range=[_lo, _hi]
    )
    _fig.update_yaxes(
        title="Share of fuel burned", tickformat=".0%", range=[-0.02, 1.08]
    )
    mo.vstack(
        [
            mo.md("""
    ## How the test is supposed to work

    Line up every record from smallest to largest and track the cumulative share of *weight*.
    Each constraint is a horizontal bar at some quantile. The test passes if the curve crosses
    **inside** the bar. Here's one that works: bituminous coal in `out_eia923__monthly_boiler_fuel`.
    """),
            style(
                _fig, "The curve crosses all three allowed ranges, so the test passes"
            ),
        ]
    )


@app.cell(hide_code=True)
def ties_md(mo):
    mo.md(r"""
    ## Tied values put the curve in the wrong place

    The macro places each record on the curve at *cumulative weight − ½ × its own weight*. To get the
    cumulative weight it uses `SUM(w) OVER (ORDER BY value)`. By default SQL treats equal values as one
    step, so **every tied record gets the cumulative weight of the whole tied group**. They all bunch up
    near the *top* of the step rather than spreading along it.

    The macro then draws a straight line from the previous value to that bunch, across what should be a
    vertical step. Any quantile that falls inside the step is read off that made-up line.

    Use the slider to set how much of this toy dataset has the value 10:
    """)


@app.cell(hide_code=True)
def tie_slider(mo):
    tie_share = mo.ui.slider(
        0,
        90,
        step=10,
        value=60,
        label="Share of records tied at 10 (%)",
        show_value=True,
    )
    tie_share
    return (tie_share,)


@app.cell(hide_code=True)
def ties_toy(compare_curves, dbt_curve, mo, np, plain_quantile, tie_share):
    _n = 50
    _k = round(_n * tie_share.value / 100)
    _rest = np.linspace(2, 16, _n - _k)
    _v = np.sort(np.r_[_rest, np.full(_k, 10.0)])
    _w = np.ones(_n)
    _dv, _dp = dbt_curve(_v, _w)
    _q = 0.45
    _mine = plain_quantile(_v, _w, _q)
    _theirs = float(np.interp(_q, _dp, _dv))
    mo.vstack(
        [
            compare_curves(
                _v,
                _w,
                f"With {tie_share.value}% tied, quantile {_q} is {_mine:.2f}, but dbt reads {_theirs:.2f}",
                "Value (toy data)",
                q=_q,
            ),
            mo.md(
                "The orange markers are records. With no ties, the two curves nearly match."
            ),
        ]
    )


@app.cell(hide_code=True, expand_output=True)
def ties_real(compare_curves, dbt_quantile, load, mo, plain_quantile, table):
    _rel, _col, _wt = (
        table("out_eia923__fuel_receipts_costs"),
        "fuel_mmbtu_per_unit",
        "fuel_received_units",
    )
    _v, _w = load(_rel, _col, _wt, "energy_source_code='PG'")
    _d, _p = (
        dbt_quantile(_rel, _col, _wt, 0.05, "energy_source_code='PG'"),
        plain_quantile(_v, _w, 0.05),
    )
    mo.vstack(
        [
            mo.md(f"""
    ### In real data: propane

    Nearly all propane deliveries report about 2.5 mmbtu per unit, and one small delivery reports
    {_v[0]:.2f}. The 5th percentile should be **{_p:.3g}**. The macro returns **{_d:.3g}**, a value no plant
    reported. In April 2025 this test's minimum was lowered from 2.5 to 0.4 so it would pass, so at
    least one expectation was loosened to accommodate the bug.

    The outlier is probably a misplaced decimal point: 2.43 would match the rest, and would bring that
    delivery's cost per unit in line with the plant's other deliveries.
    """),
            compare_curves(
                _v,
                _w,
                "Propane: dbt's line runs through values nobody reported",
                "Heat content (mmbtu per unit)",
                q=0.05,
            ),
        ]
    )


@app.cell(hide_code=True)
def missing_md(mo):
    mo.md(r"""
    ## A quantile that can't be computed counts as a pass

    dbt tests look for **bad rows**, and pass when they find none. This one looks for rows where
    `value >= min AND value <= max` is *false*. If the macro returns nothing, the comparison is neither
    true nor false but `NULL`, so no bad row is found and the test goes green.

    The macro returns nothing in two situations:

    - **No records match the filter.** For example, `energy_source_code='ANT'` (anthracite) in fuel receipts.
    - **The quantile is off the end of the curve.** The curve starts at half the weight of the first
      record and ends just short of 100%. Outside that range there's nothing to interpolate between.
      A large tie at the lowest value makes the gap at the bottom much bigger.
    """)


@app.cell(hide_code=True)
def missing_jf(compare_curves, dbt_curve, dbt_quantile, fmt, load, mo, table):
    _rel, _col, _wt = (
        table("out_eia923__fuel_receipts_costs"),
        "fuel_mmbtu_per_unit",
        "fuel_received_units",
    )
    _v, _w = load(_rel, _col, _wt, "energy_source_code='JF'")
    _dv, _dp = dbt_curve(_v, _w)
    _a, _b = (
        dbt_quantile(_rel, _col, _wt, _q, "energy_source_code='JF'")
        for _q in (0.05, 0.95)
    )
    mo.vstack(
        [
            mo.md(f"""
    ### Jet fuel: both checks fall off the curve

    {_w[_v == _v[0]].sum() / _w.sum():.0%} of jet fuel, by weight, reports exactly {_v[0]:g}. dbt's curve doesn't
    start until **{_dp[0]:.0%}**, so the 5% check returns {fmt(_a)} and the 95% check returns {fmt(_b)}.
    We could set these bounds to anything and the test would pass.
    """),
            compare_curves(
                _v,
                _w,
                f"Jet fuel: dbt's curve only starts at {_dp[0]:.0%}",
                "Heat content (mmbtu per barrel)",
                q=0.05,
            ),
        ]
    )


@app.cell(hide_code=True, expand_output=True)
def missing_hours(
    BLUE,
    INK,
    ORANGE,
    dbt_quantile,
    fmt,
    go,
    load,
    mo,
    np,
    style,
    table,
):
    _rel, _col = (
        table("out_ferc1__yearly_steam_plants_sched402"),
        "plant_hours_connected_while_generating",
    )
    _v, _w = load(_rel, _col, "capacity_mw")
    _over = _v > 8784
    _edge = np.log10(8784.5)  # line a bin edge up with the length of a leap year
    _bins = 10 ** (_edge + 0.1 * np.arange(-40, 26))
    _h, _ = np.histogram(_v, bins=_bins, weights=_w)
    _mid = np.sqrt(_bins[:-1] * _bins[1:])
    _fig = go.Figure()
    for _mask, _color, _name in [
        (_mid <= 8784, BLUE, "Possible"),
        (_mid > 8784, ORANGE, "More hours than a year has"),
    ]:
        _fig.add_bar(
            x=np.log10(_mid[_mask]),
            y=_h[_mask] / _w.sum(),
            width=0.085,
            name=_name,
            customdata=_mid[_mask],
            marker_color=_color,
            hovertemplate="~%{customdata:,.0f} hours: %{y:.2%} of capacity<extra></extra>",
        )
    _fig.add_vline(x=np.log10(8784), line=dict(color=INK, dash="dot", width=1))
    _fig.update_xaxes(
        title="Hours connected to load (log scale)",
        tickvals=list(range(7)),
        ticktext=["1", "10", "100", "1,000", "10,000", "100,000", "1,000,000"],
    )
    _fig.update_yaxes(
        title="Share of capacity (log scale)", type="log", tickformat=".2%"
    )
    _a, _b = (
        dbt_quantile(_rel, _col, "capacity_mw", 0.0),
        dbt_quantile(_rel, _col, "capacity_mw", 1.0),
    )
    mo.vstack(
        [
            mo.md(f"""
    ### Quantiles 0 and 1 are always off the curve

    The macro has special cases for the minimum and maximum, but its last filter
    (`WHERE lower_prob <= q AND upper_prob >= q`) discards every row first, so they never run.

    `plant_hours_connected_while_generating` should be between 0 and 8,760. It actually runs from
    **{_v.min():,.0f}** to **{_v.max():,.0f}** hours. dbt gets {fmt(_a)} for the minimum and {fmt(_b)} for the maximum, and passes.
    """),
            style(
                _fig,
                f"{_w[_over].sum() / _w.sum():.1%} of capacity reports more hours than a leap year has",
            ),
        ]
    )


@app.cell(hide_code=True)
def audit(
    PINNED,
    REPO,
    dbt_quantile,
    git_show,
    load,
    pl,
    plain_quantile,
    subprocess,
    table,
    yaml,
):
    def audit_tests():
        """Re-run every weighted constraint, as configured before the fix."""
        schema_paths = [
            p
            for p in subprocess.run(
                ["git", "ls-tree", "-r", "--name-only", PINNED, "dbt/schema_inputs"],
                capture_output=True,
                text=True,
                check=True,
                cwd=REPO,
            ).stdout.splitlines()
            if p.endswith("schema.human.yml")
        ]
        rows = []
        for path in schema_paths:
            schema = yaml.safe_load(git_show(path))
            for tbl in [t for s in schema.get("sources", []) for t in s["tables"]]:
                for column in tbl.get("columns", []):
                    for test in column.get("data_tests", []):
                        if not (
                            isinstance(test, dict)
                            and "expect_quantile_constraints" in test
                        ):
                            continue
                        args = test["expect_quantile_constraints"]["arguments"]
                        if not args.get("weight_column"):
                            continue
                        rel, where = table(tbl["name"]), args.get("row_condition")
                        v, w = load(rel, column["name"], args["weight_column"], where)
                        for k in args["constraints"]:
                            lo, hi = k.get("min_value"), k.get("max_value")
                            now = dbt_quantile(
                                rel,
                                column["name"],
                                args["weight_column"],
                                k["quantile"],
                                where,
                            )
                            fixed = plain_quantile(v, w, k["quantile"])

                            def verdict(x):
                                if x is None:
                                    return "no value"
                                return (
                                    "pass"
                                    if (lo is None or x >= lo)
                                    and (hi is None or x <= hi)
                                    else "fail"
                                )

                            rows.append(
                                {
                                    "table": tbl["name"],
                                    "column": column["name"],
                                    "filter": where or "",
                                    "quantile": float(k["quantile"]),
                                    "min": lo,
                                    "max": hi,
                                    "records": len(v),
                                    "dbt value": now,
                                    "plain value": fixed,
                                    "dbt result": "pass (no value)"
                                    if now is None
                                    else verdict(now),
                                    "correct result": "no data"
                                    if fixed is None
                                    else verdict(fixed),
                                }
                            )
        return pl.DataFrame(rows, infer_schema_length=None, strict=False)

    audit = audit_tests()
    return (audit,)


@app.cell(hide_code=True, expand_output=True)
def audit_view(audit, mo, pl):
    _s = (
        audit.group_by("dbt result", "correct result")
        .len()
        .sort("len", descending=True)
    )
    _hollow = audit.filter(pl.col("dbt result") == "pass (no value)")
    _flip = audit.filter(
        (pl.col("dbt result") == "pass (no value)")
        & (pl.col("correct result") == "fail")
    )
    _other = audit.filter(
        (pl.col("dbt result") != "pass (no value)")
        & (pl.col("dbt result") != pl.col("correct result"))
    )
    mo.vstack(
        [
            mo.md(f"""
    ## How many checks are affected?

    Of **{len(audit)}** weighted constraints, **{len(_hollow)}** pass without a value to check. Fixing the macro
    turns {len(_flip)} of those into real failures (both on plant hours). Among constraints that do get a value,
    the choice of formula changes **{len(_other)}** results. So a fix won't set off a wave of new failures.
    """),
            _s,
            mo.md("**Constraints that pass without a value:**"),
            mo.ui.table(
                _hollow.drop("dbt value", "dbt result"), page_size=20, selection=None
            ),
        ]
    )


@app.cell(hide_code=True)
def group_by_section(
    BLUE,
    INK,
    ORANGE,
    dbt_quantile,
    go,
    load,
    mo,
    plain_quantile,
    style,
    table,
):
    _rel, _col, _wt = (
        table("out_eia923__monthly_boiler_fuel"),
        "fuel_mmbtu_per_unit",
        "fuel_consumed_units",
    )
    _overall = dbt_quantile(_rel, _col, _wt, 0.5)
    _groups = []
    for _g in ("coal", "oil", "gas"):
        _v, _w = load(_rel, _col, _wt, f"fuel_type_code_pudl='{_g}'")
        _groups.append((_g, plain_quantile(_v, _w, 0.5)))
    _fig = go.Figure()
    _fig.add_scatter(
        x=[_x for _, _x in _groups],
        y=[_g for _g, _ in _groups],
        mode="markers+text",
        name="Actual group median",
        marker=dict(color=BLUE, size=13),
        text=[f"{_x:.2f}" for _, _x in _groups],
        textposition="top center",
        textfont=dict(color=INK),
    )
    _fig.add_scatter(
        x=[_overall] * 3,
        y=[_g for _g, _ in _groups],
        mode="markers",
        name="What dbt would check for each group",
        marker=dict(color=ORANGE, size=13, symbol="x"),
    )
    _fig.update_xaxes(
        title="Median heat content (mmbtu per unit, log scale)",
        type="log",
        tickvals=[1, 2, 5, 10, 20],
        range=[-0.1, 1.4],
    )
    _fig.update_yaxes(range=[-0.5, 2.6])
    mo.vstack(
        [
            mo.md("""
    ## `group_by` is ignored when there's a weight column

    **Our existing per-fuel tests are not affected.** Each one selects a single fuel with
    `row_condition`, which the macro does apply, so there's only one group in the data it sees.

    `group_by` is a second, unused way to do this: one test that covers every fuel at once. The macro
    accepts it but never passes it to the subquery that calculates the quantile, so each group would be
    compared with the quantile of the **whole table**.

    The fix makes `group_by` work: each category is compared with its own quantiles, and has its own
    limits. That lets us combine the per-fuel tests, which [#5930](https://github.com/catalyst-cooperative/pudl/pull/5930) does.
    """),
            style(
                _fig,
                f"Every fuel would be checked against the same number, {_overall:.2f}",
                height=320,
            ),
        ]
    )


@app.cell(hide_code=True)
def water_md(mo):
    mo.md(r"""
    ## Separate question: what do FERC's zero water-limited capacities mean?

    In PUDL's data these zeros only appear from 2021 on, when FERC switched from DBF to XBRL. But the
    **older filings contain zeros too. PUDL's DBF parser deletes them**
    (issue [#5909](https://github.com/catalyst-cooperative/pudl/issues/5909), which is still open).

    `FercFieldParser.parseN()` strips leading zeros from numbers. `007` becomes `7`, but `0` becomes an
    empty string, which is read as `NULL`. Fields with decimals survive, because `0.00` becomes `.00`.
    Below are the raw bytes of the original FERC files for the steam plant table (`F1_89.DBF`).
    """)


@app.cell(hide_code=True)
def water_raw(Path, os, pl):
    def read_raw_dbf(year):
        """Count what the raw bytes say vs. what PUDL's parser returns, for one year of f1_steam."""
        import tempfile
        import zipfile

        from dbfread import DBF, FieldParser

        class FercFieldParser(FieldParser):
            """Copy of pudl.extract.dbf.FercFieldParser from before any fix to it."""

            def parseN(self, field, data):  # noqa: N802
                data = data.strip().strip(b"*\x00").lstrip(b"0")
                if data == b".":
                    data = b"0"
                return super().parseN(field, data)

        class RawParser(FieldParser):
            def parse(self, field, data):
                return bytes(data)

        archive = next(Path(os.environ["PUDL_INPUT"]).glob(f"ferc1/*/ferc1-{year}.zip"))
        fields = {
            "WHEN_LIMIT": "Water-limited capacity",
            "WHEN_NOT_L": "Not water-limited capacity",
            "PEAK_DEMAN": "Peak demand",
            "NET_GENERA": "Net generation",
        }
        out = []
        with tempfile.TemporaryDirectory() as tmp, zipfile.ZipFile(archive) as z:
            member = next(n for n in z.namelist() if n.upper().endswith("/F1_89.DBF"))
            dbf = Path(tmp) / "F1_89.DBF"
            dbf.write_bytes(z.read(member))
            opts = dict(
                ignore_missing_memofile=True,
                encoding="latin1",
                char_decode_errors="replace",
            )
            raw, parsed = (
                DBF(dbf, parserclass=RawParser, **opts),
                DBF(dbf, parserclass=FercFieldParser, **opts),
            )
            for r, p in zip(raw, parsed):
                for f, label in fields.items():
                    s = r[f].strip().strip(bytes([0]) + b"*")
                    kind = (
                        "blank"
                        if not s
                        else "zero"
                        if not s.strip(b"-0.")
                        else "nonzero"
                    )
                    out.append(
                        {
                            "year": year,
                            "field": label,
                            "raw": kind,
                            "pudl_is_null": p[f] is None,
                        }
                    )
        return pl.DataFrame(out)

    raw_dbf = pl.concat([read_raw_dbf(y) for y in (1996, 2005, 2019, 2020)])
    return (raw_dbf,)


@app.cell(hide_code=True)
def water_raw_view(
    BLUE,
    INK,
    ORANGE,
    SURFACE,
    make_subplots,
    pl,
    raw_dbf,
    style,
):
    _nulls = (
        raw_dbf.filter("pudl_is_null")
        .group_by("year", "field")
        .agg(
            zero=(pl.col("raw") == "zero").sum(), blank=(pl.col("raw") == "blank").sum()
        )
        .sort("year")
    )
    _names = [
        "Water-limited capacity",
        "Not water-limited capacity",
        "Peak demand",
        "Net generation",
    ]
    _fig = make_subplots(
        1,
        4,
        shared_yaxes=True,
        subplot_titles=[_n.replace(" capacity", "") for _n in _names],
        horizontal_spacing=0.03,
    )
    for _i, _f in enumerate(_names, 1):
        _d = _nulls.filter(pl.col("field") == _f)
        for _c, _color, _n in [
            ("zero", ORANGE, "Filing says 0"),
            ("blank", BLUE, "Filing is blank"),
        ]:
            _fig.add_bar(
                x=_d["year"].cast(pl.String),
                y=_d[_c],
                marker_color=_color,
                name=_n,
                showlegend=_i == 1,
                marker_line=dict(color=SURFACE, width=2),
                hovertemplate="%{x}: %{y} records<extra>" + _n + "</extra>",
                row=1,
                col=_i,
            )
    _fig.update_layout(barmode="stack")
    _fig.update_xaxes(type="category")
    _fig.update_yaxes(title="Records PUDL reads as NULL", col=1)
    _fig.update_annotations(font=dict(color=INK, size=13))
    _fig = style(
        _fig,
        "In 2005, 2019 and 2020, every one of these NULLs was a zero in the filing",
        height=430,
    )
    _fig.update_layout(margin=dict(t=125), legend=dict(y=1.13))
    _fig


@app.cell(hide_code=True)
def water_xbrl(mo, one_row, table):
    _x = one_row(f"""
        SELECT count(*) AS n,
               count(*) FILTER (net_generation_mwh > 0) AS generating,
               count(*) FILTER (not_water_limited_capacity_mw > 0) AS other_positive,
               count(*) FILTER (not_water_limited_capacity_mw = 0) AS both_zero,
               count(DISTINCT utility_id_ferc1) AS utilities,
               count(*) FILTER (plant_type IN ('wind', 'photovoltaic')) AS wind_solar
        FROM {table("out_ferc1__yearly_steam_plants_sched402")}
        WHERE report_year >= 2021 AND water_limited_capacity_mw = 0
    """)
    _t = one_row(f"""
        WITH s AS (SELECT plant_id_ferc1, report_year, water_limited_capacity_mw AS w
                   FROM {table("out_ferc1__yearly_steam_plants_sched402")}),
        a AS (SELECT plant_id_ferc1, arg_max(coalesce(w, -1), report_year) AS w FROM s WHERE report_year < 2021 GROUP BY 1),
        b AS (SELECT plant_id_ferc1, arg_min(coalesce(w, -1), report_year) AS w FROM s WHERE report_year >= 2021 GROUP BY 1)
        SELECT count(*) AS zeros, count(*) FILTER (a.w = -1) AS was_null
        FROM a JOIN b USING (plant_id_ferc1) WHERE b.w = 0
    """)
    mo.md(f"""
    ### Are the zeros real measurements?

    Mostly not. A real zero would mean the plant can't run at all when cooling water is short. Of the
    **{_x["n"]}** zeros reported since 2021:

    - **{_x["generating"]}** ({_x["generating"] / _x["n"]:.0%}) are plants that generated power that year.
    - **{_x["other_positive"]}** report a positive capacity when *not* water-limited. **{_x["both_zero"]}** report zero for both,
      which can't be true of a working plant.
    - They come from only **{_x["utilities"]}** utilities. Georgia Power, Puget Sound Energy and Nevada Power
      reported no positive values in that period.
    - **{_x["wind_solar"]}** are wind or solar plants, which have no condenser to cool.
    - Of the {_t["zeros"]} plants that start the XBRL era with a zero and also have older data, **{_t["was_null"]}** were NULL
      in their last DBF year, which we now know usually means the filing said 0.

    **What this can't show:** some zeros may be genuine. No filers have been asked.

    **What we did:** the published data is unchanged, and the quantile tests only look at ratios above
    zero. The parser is a separate problem, because it erases zeros from many other FERC fields, where
    0 is often a real value. Fixing it is the subject of [#5909](https://github.com/catalyst-cooperative/pudl/issues/5909).
    """)


@app.cell(hide_code=True)
def water_drift(BLUE, INK, ORANGE, go, load, plain_quantile, style, table):
    _rel = table("out_ferc1__yearly_steam_plants_sched402")
    _ratio = "water_limited_capacity_mw / capacity_mw"
    _years = list(range(2010, 2026))
    _all, _pos = [], []
    for _y in _years:
        _v, _w = load(_rel, _ratio, "1", f"capacity_mw > 0 AND report_year <= {_y}")
        _all.append(plain_quantile(_v, _w, 0.05))
        _v, _w = load(
            _rel,
            _ratio,
            "1",
            f"capacity_mw > 0 AND water_limited_capacity_mw > 0 AND report_year <= {_y}",
        )
        _pos.append(plain_quantile(_v, _w, 0.05))
    _fig = go.Figure()
    _fig.add_scatter(
        x=_years,
        y=_pos,
        mode="lines",
        line=dict(color=BLUE, width=2),
        name="Zeros excluded",
    )
    _fig.add_scatter(
        x=_years,
        y=_all,
        mode="lines",
        line=dict(color=ORANGE, width=2),
        name="As tested before the fix",
    )
    _fig.add_hline(
        y=0.6,
        line=dict(color=INK, dash="dot", width=1),
        annotation_text="test minimum, 0.6",
        annotation_font_color=INK,
        annotation_position="bottom left",
    )
    _fig.update_xaxes(title="Data through year", dtick=2)
    _fig.update_yaxes(title="5th percentile of the ratio", range=[0.4, 0.75])
    style(
        _fig,
        "The warning (#4197) comes from the zeros, not from a change at the plants",
        height=380,
        hovermode="x unified",
    )


if __name__ == "__main__":
    app.run()
