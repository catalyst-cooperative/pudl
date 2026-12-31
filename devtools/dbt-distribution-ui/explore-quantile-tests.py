# /// script
# [tool.marimo.display]
# theme = "dark"
# ///

import marimo

__generated_with = "0.26.1"
app = marimo.App(
    width="columns",
    app_title="Explore quantile tests",
    css_file="../../src/pudl/viz/notebook.css",
)


@app.cell(column=0, hide_code=True)
def imports():
    import functools
    import html

    import duckdb
    import marimo as mo
    import numpy as np
    import polars as pl

    return duckdb, functools, html, mo, np, pl


@app.cell(column=0, hide_code=True)
def import_pudl():
    # These are separate from the other imports, because marimo runs this cell again when our code
    # changes.
    from notebook_helpers import (
        describe_results,
        get_axis_title,
        hide_widgets,
        shorten_test_name,
        show_breadcrumbs,
        show_descriptions,
        step_heading,
    )

    from pudl import PUDL_DBT_PATH
    from pudl.validate import distributions as dist
    from pudl.validate import quantile_tests as qt
    from pudl.validate import quantile_drafts as qd
    from pudl.validate import quantile_generation as qg
    from pudl.validate import distribution_summaries as ds
    from pudl.validate import quantile_checks as qc
    from pudl.validate import quantile_mistakes as qm
    from pudl.validate import table_context as tc
    from pudl.viz import distributions as dc
    from pudl.viz import ridges as rr
    from pudl.viz.theme import COLORS, format_number, format_share

    return (
        COLORS,
        PUDL_DBT_PATH,
        dc,
        describe_results,
        dist,
        ds,
        format_number,
        format_share,
        get_axis_title,
        hide_widgets,
        qc,
        qd,
        qg,
        qm,
        qt,
        rr,
        shorten_test_name,
        show_breadcrumbs,
        show_descriptions,
        step_heading,
        tc,
    )


@app.cell(column=0, hide_code=True)
def intro(mo):
    mo.vstack(
        [
            mo.md(
                """
                # Explore a quantile test

                See what's behind one distribution, and whether its constraints make sense.
                Nothing here changes the test or the data.
                """
            ),
            mo.accordion(
                {
                    "How to use this": mo.md(
                        """
                        A good constraint passes now, keeps passing after a few more normal years, and
                        fails if there's a serious mistake in the data. Each section on the right
                        checks one part of that.

                        - **Quantiles:** quantile 0.05 is the value that 5% of the weight is at or
                          below. Quantile 0.5 is the median.
                        - **Weight:** makes some records count more than others. For example, a price can
                          be weighted by how much was bought.
                        - **Charts:** move the mouse over anything to see its numbers. Drag across a chart
                          to zoom in, and double-click to see everything again.
                        - **Tests:** these are the `expect_quantile_constraints` tests in our dbt schema
                          files, and any unsaved edits from the notebook for editing them.
                        """
                    )
                }
            ),
        ]
    )


@app.cell(column=0, hide_code=True)
def ui_memory(mo):
    # The controls start with these values, so they stay the same when something else changes.
    choices = {}

    from urllib.parse import parse_qsl as _parse_qsl

    _params = mo.query_params()
    _names = ("table", "column", "group_by", "test", "category")
    get_location, set_location = mo.state(
        {name: _params[name] for name in _names if name in _params}
        or {
            "table": "out_eia923__fuel_receipts_costs",
            "column": "fuel_mmbtu_per_unit",
        }
    )
    get_version, set_version = mo.state(0)  # Changes when everything is read again.
    get_seed, set_seed = mo.state(0)  # Changes the random years.
    # These also run the cells that change them again, so that their controls match.
    get_presets, set_presets = mo.state(0, allow_self_loops=True)
    get_order, set_order = mo.state(("share", True), allow_self_loops=True)

    def go_to(location):
        """Show something else, and put it in the page's address so that it can be shared."""
        for name in _names:
            if location.get(name) is None:
                _params.remove(name)
            else:
                _params.set(name, location[name])
        set_location(location)

    def open_link(value):
        """Show what a link asks for, unless we're showing it already."""
        asked = dict(_parse_qsl(value.get("opened", {}).get("search", "").lstrip("?")))
        asked = {name: asked[name] for name in _names if name in asked}
        now = {name: v for name, v in get_location().items() if v is not None}
        if asked and asked != now:
            set_location(asked)

    def remember(name):
        """Get a function that remembers the value of a control."""
        return lambda value: choices.update({name: value})

    return (
        choices,
        get_location,
        get_order,
        get_presets,
        get_seed,
        get_version,
        go_to,
        open_link,
        remember,
        set_order,
        set_presets,
        set_seed,
        set_version,
    )


@app.cell(column=0, hide_code=True)
def make_widgets(hide_widgets, mo):
    # Import these here, instead of using the imports above. notebook_widgets.py explains why.
    from notebook_widgets import ColumnDivider as _ColumnDivider
    from notebook_widgets import PageAddress as _PageAddress

    page_address = mo.ui.anywidget(_PageAddress())
    hide_widgets(
        mo.ui.anywidget(_ColumnDivider()), page_address, stylesheet="explorer.css"
    )
    return (page_address,)


@app.cell(column=0, hide_code=True)
def follow_link(open_link, page_address):
    # This only runs when the page is opened, not when something else is chosen.
    open_link(page_address.value)


@app.cell(column=0, hide_code=True)
def watch_drafts(mo):
    # The notebook for editing tests keeps its unsaved edits here.
    drafts_file = mo.watch.file(mo.notebook_dir() / "drafts.json")
    return (drafts_file,)


@app.cell(column=0, hide_code=True)
def load_tests(PUDL_DBT_PATH, drafts_file, get_version, mo, qd, qt):
    get_version()
    drafts_file.exists()  # Run this again whenever that file changes.

    tests = {}  # Every test that's saved or unsaved, by its location and name
    for _saved_tests in qt.load_quantile_tests(PUDL_DBT_PATH).values():
        for _name, _test in qt.name_quantile_tests(_saved_tests).items():
            tests[(_test.table, _test.column, _test.group_by, _name)] = _test
    unsaved = set()
    for _key, _draft in qd.load_drafts(mo.notebook_dir() / "drafts.json").items():
        if _draft.definition:
            tests[_key] = _draft.to_test()
            unsaved.add(_key)
    return tests, unsaved


@app.cell(column=0, hide_code=True)
def locate_test(get_location, tests):
    """Find what to show: what was asked for, or else the first one that has a test."""
    _location = get_location()

    def _choose(position, name, earlier):
        """Choose a table, column, group or test from the ones that match earlier choices."""
        options = list(
            dict.fromkeys(key[position] for key in tests if key[:position] == earlier)
        )
        wanted = _location.get(name)
        return options, wanted if wanted in options else options[0]

    test_key, location_options = (), {}
    for _i, _name in enumerate(("table", "column", "group_by", "test")):
        location_options[_name], _choice = _choose(_i, _name, test_key)
        test_key = (*test_key, _choice)
    table, column, group_by, test_name = test_key
    test = tests[test_key]
    location_options["category"] = list(test.constraints)
    category = _location.get("category")
    if category not in test.constraints:
        category = next(iter(test.constraints))
    return (
        category,
        column,
        group_by,
        location_options,
        table,
        test,
        test_key,
        test_name,
    )


@app.cell(column=1, hide_code=True)
def choose_test(
    category,
    column,
    go_to,
    group_by,
    location_options,
    mo,
    shorten_test_name,
    show_breadcrumbs,
    step_heading,
    table,
    tc,
    test_key,
    test_name,
    tests,
    unsaved,
):
    _names = ("table", "column", "group_by", "test", "category")
    code_names = tc.get_code_names(table, group_by)

    def _count(position, option):
        """Count the tests with this table, column or group."""
        return sum(
            key[:position] == test_key[:position] and key[position] == option
            for key in tests
        )

    def _make_picker(name, current, label):
        """Choose one part of the location. The parts after it start from the beginning."""
        position = _names.index(name)
        earlier = dict(zip(_names[:position], test_key))
        options = {label(option): option for option in location_options[name]}
        return mo.ui.dropdown(
            options,
            value=label(current),
            allow_select_none=False,
            searchable=True,
            on_change=lambda value: go_to({**earlier, name: value}),
        )

    def _label_category(option):
        if option is None:
            return "all records"
        name = code_names.get(option, {}).get("label")
        return f"{option} · {name}" if name else str(option)

    table_picker = _make_picker("table", table, lambda t: f"{t} ({_count(0, t)})")
    column_picker = _make_picker("column", column, lambda c: f"{c} ({_count(1, c)})")
    group_by_picker = _make_picker("group_by", group_by, lambda g: g or "not grouped")
    category_picker = _make_picker("category", category, _label_category)
    test_picker = mo.ui.radio(
        {
            shorten_test_name(name, table, column): name
            for name in location_options["test"]
        },
        value=shorten_test_name(test_name, table, column),
        inline=True,
        label="**Test:**",
        on_change=lambda name: go_to(
            {"table": table, "column": column, "group_by": group_by, "test": name}
        ),
    )

    _category = f"The value of {group_by} to look at" if group_by else "Category"
    mo.vstack(
        [
            step_heading(1, "Choose a distribution"),
            show_breadcrumbs(
                [
                    ("Table (number of quantile tests)", table_picker),
                    ("Column (number of quantile tests)", column_picker),
                    ("Group by", group_by_picker),
                    (_category, category_picker),
                ]
            ),
            # Most places only have one test.
            *([test_picker] if len(location_options["test"]) > 1 else []),
            *(
                [mo.callout("This test has unsaved edits, which are included here.")]
                if test_key in unsaved
                else []
            ),
        ],
        gap=0.5,
    )
    return (code_names,)


@app.cell(column=1, hide_code=True)
def show_settings(
    category,
    code_names,
    column,
    group_by,
    html,
    mo,
    show_descriptions,
    table,
    test,
    test_name,
):
    _weight = (
        f"Records are weighted by <code>{html.escape(test.weight_column)}</code>."
        if test.weight_column
        else "All records count equally."
    )
    _rows = (
        f" Only includes rows where <code>{html.escape(test.row_condition)}</code>."
        if test.row_condition
        else ""
    )
    _code = code_names.get(category, {})
    _meaning = (
        f"<p><b>{html.escape(category)}</b> means: "
        f"{html.escape(_code['description'])}</p>"
        if _code
        else ""
    )
    mo.Html(
        f"<div class='distribution-facts'>{_meaning}<p>{_weight}{_rows}</p>"
        f"<p>The test is <code>{html.escape(test_name)}</code>.</p></div>"
        f"{show_descriptions(table, column, group_by, test.weight_column)}"
    )


@app.cell(column=0, hide_code=True)
def read_data(PUDL_DBT_PATH, dist, functools, get_version, pl, tc):
    get_version()  # Forget everything, in case the tables have changed.

    @functools.lru_cache(maxsize=16)
    def describe_table_columns(table):
        """Get the type of each column, and how precisely to read the values."""
        relation = dist.dbt_relation(table, PUDL_DBT_PATH)
        return dist.read_column_types(relation), tc.choose_digits(relation)

    @functools.lru_cache(maxsize=6)  # Each one can use hundreds of megabytes.
    def read_parts(
        table, column, weight_column, group_by, category, row_condition, split_by
    ):
        """Read the distribution of one category, split into parts.

        This only reads the category that we're looking at, so it's fast for huge tables too.
        """
        relation = dist.dbt_relation(table, PUDL_DBT_PATH)
        columns, digits = describe_table_columns(table)
        if digits and split_by in columns and split_by != "report_year":
            digits -= 1  # There are far more companies and places than years.
        conditions = [f"({row_condition})"] if row_condition else []
        if group_by:
            value = category.replace("'", "''")
            conditions.append(f"CAST(\"{group_by}\" AS VARCHAR) = '{value}'")
        distribution = dist.weighted_distribution(
            relation,
            column,
            weight_column,
            group_by,
            " AND ".join(conditions) or None,
            split_by=split_by or "'all'",
            significant_digits=digits,
        )
        names = (
            tc.find_names(relation, split_by, columns) if split_by in columns else {}
        )
        return distribution.with_columns(pl.col("part").replace(names))

    return describe_table_columns, read_parts


@app.cell(column=0, hide_code=True)
def read_distribution(
    category,
    column,
    describe_table_columns,
    dist,
    duckdb,
    group_by,
    html,
    mo,
    read_parts,
    table,
    tc,
    test,
):
    def read(split_by, row_condition=test.row_condition):
        """Read what we're looking at, split into parts like years or companies."""
        return read_parts(
            table,
            column,
            test.weight_column,
            group_by,
            category,
            row_condition,
            split_by,
        )

    _error = None
    try:
        column_types, _ = describe_table_columns(table)
        year = tc.choose_year(column_types)
        by_year = read(year)
    except (duckdb.Error, FileNotFoundError) as err:
        _error = err
    mo.stop(
        _error is not None,
        mo.callout(
            mo.Html(f"<b>This can't be read.</b><pre>{html.escape(str(_error))}</pre>"),
            kind="danger",
        ),
    )
    limits = test.constraints[category]
    constraints = {category: limits}
    results = dist.evaluate_quantile_constraints(by_year, constraints)
    mo.stop(
        by_year.is_empty(),
        mo.callout("There's no data here, so its constraints fail.", kind="danger"),
    )
    years = sorted(by_year["part"].drop_nulls().unique()) if year else []
    return (
        by_year,
        column_types,
        constraints,
        limits,
        read,
        results,
        year,
        years,
    )


@app.cell(column=0, hide_code=True)
def show_status(
    COLORS,
    category,
    describe_results,
    format_number,
    html,
    mo,
    qg,
    results,
    test,
):
    _passes, _text = describe_results(results)
    _color = COLORS["pass" if _passes else "fail"]
    _rows = "".join(
        f"<tr><td>{row['quantile']:g}</td>"
        f"<td style='color:{COLORS['pass' if row['passes'] else 'fail']}'>"
        f"{'✓' if row['passes'] else '✗'} {format_number(row['quantile_value'])}</td>"
        f"<td>{format_number(row['min_value'])}</td>"
        f"<td>{format_number(row['max_value'])}</td></tr>"
        for row in results.sort("quantile").iter_rows(named=True)
    )
    _metadata = qg.read_metadata(test).get(category)
    _why = [
        (title, text)
        for title, text in (
            ("About the whole test", test.description),
            (f"About {category}", _metadata and _metadata.description),
        )
        if text
    ]
    _explanations = "".join(
        f"<h4>{html.escape(title)}</h4><p>{html.escape(text)}</p>"
        for title, text in _why
    )
    _provenance = qg.describe_provenance(_metadata and _metadata.provenance)
    mo.Html(
        f"<div class='test-status' style='color:{_color}'>{'✓' if _passes else '✗'} {_text}</div>"
        "<table class='facts'><thead><tr><th>Quantile</th><th>Value now</th><th>Minimum</th>"
        f"<th>Maximum</th></tr></thead><tbody>{_rows}</tbody></table>"
        f"<div class='explanations'>{_explanations or '<p>This has no description.</p>'}"
        f"<p class='muted'>{html.escape(_provenance or 'There is no record of how these constraints were made.')}"
        "</p></div>"
    )


@app.cell(column=0, hide_code=True)
def chart_controls(choices, mo, remember, set_version):
    log_switch = mo.ui.switch(
        value=choices.get("log", False),
        label="Log scale",
        on_change=remember("log"),
    )
    reload_button = mo.ui.button(
        label="🔄 Reload",
        tooltip="Read the tests and data again",
        on_change=lambda _: set_version(lambda version: version + 1),
    )
    return log_switch, reload_button


@app.cell(column=0, hide_code=True)
def show_contents(log_switch, mo, reload_button):
    SECTIONS = {
        "distribution": "The distribution",
        "history": "How it changed over time",
        "parts": "Leave out or repeat part of it",
        "random": "Try some of the years",
        "contributors": "Who is behind a tail or peak",
        "errors": "Pretend there's a mistake",
        "filter": "What the row filter leaves out",
    }

    def section_heading(name, text):
        """Start a section, which the list of contents links to."""
        number = list(SECTIONS).index(name) + 2
        return mo.Html(
            f"<h2 class='step section' id='{name}'><span>{number}</span> {SECTIONS[name]}"
            f"</h2><div class='section-text'><p>{text}</p></div>"
        )

    _links = "".join(
        f"<li><span>{number}</span><a href='#{name}'>{title}</a></li>"
        for number, (name, title) in enumerate(SECTIONS.items(), start=2)
    )
    mo.vstack(
        [
            mo.Html(f"<ul class='section-links'>{_links}</ul>"),
            mo.hstack([log_switch, reload_button], justify="start", gap=2, wrap=True),
        ]
    )
    return (section_heading,)


@app.cell(column=0, hide_code=True)
def show_symbols(COLORS, mo):
    def _dot(style, color, text):
        return f"<li><b><i class='dot' style='{style}:{color}'></i></b>{text}</li>"

    def _box(color, text, height="12px"):
        return (
            f"<li><b><i style='background:{color};height:{height}'></i></b>{text}</li>"
        )

    _items = [
        _dot("background", COLORS["pass"], "Inside limits"),
        f"<li><b style='color:{COLORS['fail']}'>✕</b>Outside limits</li>",
        _dot("border:2px solid; color", COLORS["bright"], "Before a change"),
        _box(COLORS["allowed"], "Allowed range", "7px"),
        _box(COLORS["data"], "All of the data"),
        _box(COLORS["part"], "One year or contributor"),
        _box(COLORS["changed"], "After a change"),
    ]
    # This stays at the bottom of the window. See notebook.css.
    mo.Html(f"<div class='symbols'><ul>{''.join(_items)}</ul></div>")


@app.cell(column=0, hide_code=True)
def chart_helpers(
    COLORS,
    by_year,
    column,
    constraints,
    dc,
    dist,
    format_number,
    get_axis_title,
    html,
    log_switch,
    mo,
    np,
    pl,
    results,
    rr,
    table,
    test,
):
    x_title = get_axis_title(table, column)
    log_scale = log_switch.value
    edges = dist.histogram_bin_edges(
        by_year, *dist.get_x_range(by_year, results, log_scale), log_scale
    )
    shares = dist.weighted_histogram(by_year, edges)

    def show_figure(figure):
        """Show a chart without Plotly's row of buttons."""
        return mo.ui.plotly(figure, config={"displayModeBar": False})

    # Without a weight, every record counts equally, so shares are just shares of records.
    units = "weight" if test.weight_column else "records"

    def describe_failures(changed, is_mistake=False):
        """Say which constraints would fail. If there's a mistake, they should."""
        failing = [
            f"quantile {row['quantile']:g} would be {format_number(row['quantile_value'])}"
            for row in changed.iter_rows(named=True)
            if not row["passes"]
        ]
        if is_mistake:
            return (
                outcome(
                    False,
                    f"The test would fail, so we'd notice this: {', '.join(failing)}.",
                    "above-chart",
                )
                if failing
                else outcome(
                    True,
                    "The test would still pass, so we wouldn't notice.",
                    "above-chart",
                )
            )
        if not failing:
            return outcome(
                True, "All of the constraints would still pass.", "above-chart"
            )
        verb = "constraint" if len(failing) == 1 else "constraints"
        return outcome(
            False,
            f"{len(failing)} {verb} would fail: {', '.join(failing)}.",
            "above-chart",
        )

    def outcome(passes, text, style=""):
        """Show a sentence with the same colors and symbols as the charts."""
        symbol, color = {
            True: ("✓", COLORS["pass"]),
            False: ("✗", COLORS["fail"]),
            None: ("•", COLORS["data"]),
            "warning": ("⚠", COLORS["changed"]),
        }[passes]
        return mo.Html(
            f"<div class='outcome {style}'><span style='color:{color}'>{symbol}</span> "
            f"{html.escape(text)}</div>"
        )

    def share_beyond(data):
        """Find how much of the weight is on each side of what the charts show."""
        total = data["weight"].sum() or 1
        return (
            data.filter(pl.col("value") < edges[0])["weight"].sum() / total,
            data.filter(pl.col("value") > edges[-1])["weight"].sum() / total,
        )

    def compare(changed, name, is_mistake=False):
        """Draw the distribution before and after a change, and say what would fail."""
        if changed.is_empty():
            return outcome(None, "That leaves nothing to look at.")
        changed_results = dist.evaluate_quantile_constraints(changed, constraints)
        figure = dc.draw_distribution(
            edges,
            shares,
            results,
            x_title,
            log_scale,
            changed_shares=dist.weighted_histogram(changed, edges),
            changed_results=changed_results,
            changed_name=name,
            units=units,
            beyond=share_beyond(changed),
            beyond_before=share_beyond(by_year),
            is_adjustable=True,
        )
        return mo.vstack(
            [describe_failures(changed_results, is_mistake), show_figure(figure)]
        )

    # The small ridgelines beside the charts use the same x-axis.
    axis = rr.Axis(float(edges[0]), float(edges[-1]), log_scale)
    fine_edges = (np.geomspace if log_scale else np.linspace)(edges[0], edges[-1], 201)
    small_edges = fine_edges[::2]

    def make_table(rows, headings):
        """Make a small table that's only for reading."""
        head = "".join(f"<th>{html.escape(name)}</th>" for name in headings)
        body = "".join(
            f"<tr>{''.join(f'<td>{html.escape(str(cell))}</td>' for cell in row)}</tr>"
            for row in rows
        )
        return mo.Html(
            f"<table class='facts'><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"
        )

    return (
        axis,
        compare,
        edges,
        fine_edges,
        log_scale,
        make_table,
        outcome,
        share_beyond,
        shares,
        show_figure,
        small_edges,
        units,
        x_title,
    )


@app.cell(column=1, hide_code=True)
def show_distribution(
    PUDL_DBT_PATH,
    by_year,
    category,
    column,
    dc,
    dist,
    ds,
    edges,
    format_number,
    group_by,
    log_scale,
    mo,
    outcome,
    pl,
    results,
    section_heading,
    share_beyond,
    shares,
    show_figure,
    table,
    tc,
    test,
    units,
    x_title,
    years,
):
    _facts = []
    _records = by_year["records"].sum()
    _span = f" from {years[0]} to {years[-1]}" if years else ""
    _facts.append(outcome(None, f"{_records:,} records{_span}."))

    # Peaks are only a hint, so describe them carefully.
    _peaks = ds.find_peaks(by_year)
    if len(_peaks) > 1:
        _list = ", ".join(
            f"{format_number(peak)} ({share:.0%}, in {present} of {n} years)"
            for peak, share, present, n in _peaks.select(
                "peak", "share", "years_present", "years"
            ).rows()
        )
        _facts.append(
            outcome(
                None,
                f"There may be {len(_peaks)} separate peaks, near {_list}. If they're there "
                "in most years, constraining the gap between them could be useful.",
            )
        )
    _common = ds.common_values(by_year)
    if len(_common):
        _list = ", ".join(
            f"{format_number(value)} ({share:.0%})"
            for value, share in _common.select("value", "share").rows()
        )
        _facts.append(
            outcome(
                None,
                f"A few exact values have a lot of the {units}: {_list}. They could be "
                "defaults, or limits that many records are close to.",
            )
        )
    _counts = tc.count_unusual_values(
        dist.dbt_relation(table, PUDL_DBT_PATH), column, test.weight_column, group_by
    ).filter(pl.col("category").eq_missing(pl.lit(category)))
    _labels = {
        "null": "are empty",
        "infinite": "are infinite",
        "negative": "are negative",
        "zero": "are zero",
        "unusable_weight": "have no usable weight",
    }
    if len(_counts):
        _row = _counts.row(0, named=True)
        _list = ", ".join(
            f"{_row[name] / _row['records']:.1%} {label}"
            for name, label in _labels.items()
            if _row[name]
        )
        if _list:
            _facts.append(
                outcome(
                    None,
                    f"Of all {_row['records']:,} records before filtering, {_list}.",
                )
            )
    mo.vstack(
        [
            section_heading(
                "distribution",
                "Each row below the histogram is one constraint. The gray bar is the range that's "
                "allowed, and the dot is where that quantile is now.",
            ),
            show_figure(
                dc.draw_distribution(
                    edges,
                    shares,
                    results,
                    x_title,
                    log_scale,
                    units=units,
                    beyond=share_beyond(by_year),
                )
            ),
            *_facts,
        ]
    )


@app.cell(column=1, hide_code=True)
def show_history(
    by_year,
    category,
    constraints,
    dc,
    ds,
    fine_edges,
    log_scale,
    mo,
    outcome,
    pl,
    qc,
    results,
    section_heading,
    show_figure,
    units,
    x_title,
    years,
):
    _heading = section_heading(
        "history",
        "Look for sudden jumps, steady drift, and years that don't look like the others. It's "
        "fine if some years are outside of the limits, because the test only checks all of the "
        "years together.",
    )
    mo.stop(not years, mo.vstack([_heading, outcome(None, "This table has no dates.")]))
    _quantiles = sorted({limit.quantile for limit in constraints[category]})
    _by_year = by_year.drop_nulls("part")
    _yearly = ds.quantiles_by_part(_by_year, _quantiles)
    ALL_YEARS = "All years"
    # The last year often isn't finished yet.
    _is_partial = _by_year["part"].max() not in qc.recent_full_years(_by_year, 1)
    _labels = {_by_year["part"].max(): f"{_by_year['part'].max()} (partial)"}
    _whole = _by_year.with_columns(part=pl.lit(ALL_YEARS))
    _ridgeline = dc.draw_ridgeline(
        pl.concat([ds.smooth_parts(part, fine_edges) for part in (_by_year, _whole)]),
        pl.concat([_yearly, ds.quantiles_by_part(_whole, _quantiles)]),
        x_title,
        log_scale,
        labels=_labels if _is_partial else None,
        everything=ALL_YEARS,
        units=units,
    )
    mo.vstack(
        [
            _heading,
            mo.Html(
                "<div class='side-by-side'>"
                "<div><h3>Shape of each year</h3><p>The curves are smoothed, so they "
                f"go a little past the data. Move the mouse over one for its quantiles.</p>{show_figure(_ridgeline)}</div>"
                "<div><h3>Is each year inside the limits?</h3><p>Gray areas are allowed. Dashed "
                "lines are all years together. Each chart has its own scale.</p>"
                f"{show_figure(dc.draw_history(_yearly, results, x_title))}</div></div>"
            ),
        ]
    )


@app.cell(column=1, hide_code=True)
def choose_split(
    choices,
    column_types,
    group_by,
    mo,
    remember,
    table,
    tc,
    years,
):
    BY_YEAR = "Year"
    entities = tc.list_entities(column_types, tc.find_metadata(table), group_by)
    _splits = [*([BY_YEAR] if len(years) > 1 else []), *entities]
    _name = ("split", table)
    _chosen = choices.get(_name)
    split_picker = (
        mo.ui.dropdown(
            _splits,
            value=_chosen if _chosen in _splits else _splits[0],
            allow_select_none=False,
            searchable=True,
            on_change=remember(_name),
        )
        if _splits
        else None
    )
    n_largest_slider = mo.ui.slider(
        5,
        30,
        value=choices.get("n largest", 10),
        show_value=True,
        label="How many to list",
        on_change=remember("n largest"),
    )
    return BY_YEAR, entities, n_largest_slider, split_picker


@app.cell(column=1, hide_code=True)
def read_split(
    BY_YEAR,
    by_year,
    mo,
    outcome,
    read,
    section_heading,
    split_picker,
):
    _heading = section_heading(
        "parts",
        "Good limits shouldn't depend on any one year, company or place, and should still work "
        "after a few more normal years. Set something to 0 to leave it out, or to 2 or more to "
        "count it that many times. <b>Only</b> leaves out everything else.",
    )
    mo.stop(
        split_picker is None,
        mo.vstack(
            [
                _heading,
                outcome(
                    None,
                    "This table doesn't have at least two years of data, or a column that says "
                    "who or where it comes from.",
                ),
            ]
        ),
    )
    is_by_year = split_picker.value == BY_YEAR
    by_part = by_year if is_by_year else read(split_picker.value)
    mo.vstack(
        [
            _heading,
            mo.Html(
                "<div class='breadcrumbs group-data'><span>Split the data by</span>"
                "<span data-tooltip='Choose years, or any column that says who or where the data "
                f"comes from'>{split_picker}</span></div>"
            ),
        ]
    )
    return by_part, is_by_year


@app.cell(column=1, hide_code=True)
def list_parts(
    by_part,
    constraints,
    ds,
    is_by_year,
    n_largest_slider,
    pl,
    qc,
    results,
):
    REST = "Everything else"
    _named = by_part.with_columns(pl.col("part").fill_null("Unknown"))
    _sizes = ds.quantiles_by_part(_named, []).sort(
        ["share", "part"], descending=[True, False]
    )
    n_parts = len(_sizes)
    _largest = _sizes["part"].head(n_parts if is_by_year else n_largest_slider.value)
    # Combine the ones that aren't listed, so that they can be changed together.
    listed_data = _named.with_columns(
        part=pl.when(pl.col("part").is_in(_largest.to_list()))
        .then("part")
        .otherwise(pl.lit(REST))
    )
    without_one = qc.leave_one_out(listed_data, constraints).filter(
        pl.col("left_out") != REST
    )
    _failures = (
        without_one.filter(~pl.col("passes"))
        .group_by("left_out")
        .agg(fails=pl.col("quantile").sort().cast(pl.String).str.join(", "))
    )
    unsorted_parts = ds.quantiles_by_part(
        listed_data, sorted({*results["quantile"], 0.5})
    ).join(_failures, left_on="part", right_on="left_out", how="left")
    return REST, listed_data, n_parts, unsorted_parts, without_one


@app.cell(column=1, hide_code=True)
def choose_times(
    REST,
    by_year,
    category,
    choices,
    get_order,
    get_presets,
    is_by_year,
    mo,
    pl,
    qc,
    set_presets,
    split_picker,
    test_key,
    unsorted_parts,
):
    # Make new controls whenever a button changes them, or the order changes. If the old ones moved
    # to other rows, marimo would connect them to each other, and changing one would change both.
    get_presets()
    _order, _descending = ("part", False) if is_by_year else get_order()
    _is_rest = pl.col("part") == REST
    parts = pl.concat(
        [
            unsorted_parts.filter(~_is_rest).sort(
                _order, "part", descending=[_descending, False], nulls_last=True
            ),
            unsorted_parts.filter(_is_rest),
        ]
    )
    _names = parts["part"].to_list()
    _key = ("times", test_key, category, split_picker.value)
    _saved = choices.get(_key, {})

    def _set_times(times):
        choices[_key] = times
        set_presets(lambda n: n + 1)

    times_inputs = mo.ui.array(
        [
            # If more of them get listed, they were part of the rest before.
            mo.ui.number(0, 9, 1, value=_saved.get(name, _saved.get(REST, 1)))
            for name in _names
        ],
        on_change=lambda values: choices.update(
            {_key: choices.get(_key, {}) | dict(zip(_names, values))}
        ),
    )

    def _make_only_button(name):
        return mo.ui.button(
            label="Only",
            tooltip="Leave out everything else",
            on_change=lambda _: _set_times(
                dict.fromkeys([*_names, REST], 0) | {name: 1}
            ),
        )

    only_buttons = mo.ui.array([_make_only_button(name) for name in _names])
    _recent = qc.recent_full_years(by_year) if is_by_year else []
    repeat_button = mo.ui.button(
        label=f"Repeat the last {len(_recent)} full years",
        tooltip="What if the next few years are like these?",
        on_change=lambda _: _set_times(dict.fromkeys(_recent, 2)),
    )
    reset_times_button = mo.ui.button(
        label="Start over", on_change=lambda _: _set_times({})
    )
    return only_buttons, parts, repeat_button, reset_times_button, times_inputs


@app.cell(column=1, hide_code=True)
def choose_order(get_order, mo, set_order):
    _order, _descending = get_order()

    def _make_heading(name, text):
        """Make a heading that sorts the table when it's clicked."""
        arrow = (" ↓" if _descending else " ↑") if name == _order else ""
        return mo.ui.button(
            label=f"{text}{arrow}",
            tooltip="Sort by this",
            # Start with the largest numbers, but the first names.
            on_change=lambda _: set_order(
                (name, not _descending if name == _order else name != "part")
            ),
        )

    order_buttons = mo.ui.dictionary(
        {
            name: _make_heading(name, text)
            for name, text in {
                "part": "Name",
                "share": "Share",
                "q0.5": "Median",
            }.items()
        }
    )
    return (order_buttons,)


@app.cell(column=1, hide_code=True)
def show_parts(
    COLORS,
    REST,
    axis,
    by_year,
    compare,
    dc,
    ds,
    edges,
    format_number,
    format_share,
    html,
    is_by_year,
    listed_data,
    log_scale,
    mo,
    n_largest_slider,
    n_parts,
    only_buttons,
    order_buttons,
    outcome,
    parts,
    pl,
    qc,
    repeat_button,
    reset_times_button,
    results,
    rr,
    share_beyond,
    shares,
    show_figure,
    small_edges,
    times_inputs,
    units,
    without_one,
    x_title,
):
    # A box can be blank while someone is typing.
    _times = {
        name: 1 if n is None else n
        for name, n in zip(parts["part"].to_list(), times_inputs.value)
    }
    _listed = [name for name in _times if name != REST]
    _labels = {name: name for name in _listed} | {
        REST: f"{n_parts - len(_listed):,} others"
    }
    _curves = ds.smooth_parts(listed_data, small_edges, sigma=2)
    _tallest = rr.find_tallest(_curves)
    _ticks = axis.ends()

    def _make_row(row, number, button):
        name, n = row["part"], _times[row["part"]]
        label = html.escape(_labels[name], quote=True)
        quantiles = "".join(
            f"\nQuantile {key[1:]}: {format_number(row[key])}"
            for key in row
            if key.startswith("q")
        )
        ridge = rr.draw_ridge(
            _curves.filter(pl.col("part") == name),
            axis,
            _tallest,
            COLORS["part"],
            # More copies are more intense.
            opacity=min(0.3 + 0.2 * (n - 1), 1) if n else 0,
            tooltip=f"{_labels[name]} now: {format_share(row['share'])} of the {units}, from "
            f"{row['records']:,} records{quantiles}",
            ticks=_ticks,
        )
        failing = (
            f"<td class='fails' data-tooltip='Without this, quantile {row['fails']} would fail'>"
            "✗</td>"
            if row["fails"] and name != REST
            else "<td></td>"
        )
        numbers = (
            ""
            if is_by_year
            else f"<td class='number'>{format_share(row['share'])}</td>"
            f"<td class='number'>{format_number(row['q0.5'])}</td>"
        )
        return (
            f"<tr><th data-tooltip='{label}'>{label}</th><td>{number}</td>"
            f"<td class='only'>{button}</td>{failing}{numbers}<td>{ridge}</td></tr>"
        )

    _rows = "".join(
        _make_row(*row)
        for row in zip(parts.iter_rows(named=True), times_inputs, only_buttons)
    )
    _name_heading = "Year" if is_by_year else order_buttons["part"]
    _number_headings = (
        ""
        if is_by_year
        else f"<th class='number'>{order_buttons['share']}</th>"
        f"<th class='number'>{order_buttons['q0.5']}</th>"
    )
    _table = (
        "<table class='ridge-table parts'>"
        f"<thead><tr><th>{_name_heading}</th><th>Times</th><th></th><th></th>"
        f"{_number_headings}<th>Its shape</th></tr></thead><tbody>{_rows}</tbody>"
        f"<tfoot><tr><td colspan='{4 if is_by_year else 6}'></td>"
        f"<td>{rr.draw_axis(axis, _ticks)}</td></tr></tfoot></table>"
    )

    def _list_names(names, n_most=2, longest=24):
        """Name a few of them, and count the others."""
        short = [
            label if len(label) <= longest else f"{label[: longest - 2].rstrip()}…"
            for label in (_labels[name] for name in names[:n_most])
        ]
        more = len(names) - len(short)
        return ", ".join(short) + (f" and {more} more" if more else "")

    _changes = {name: n for name, n in _times.items() if n != 1}
    _kept = [name for name, n in _times.items() if n]
    if _changes:
        if set(_changes.values()) == {0}:
            _removed = list(_changes)
            _name = (
                f"Only {_list_names(_kept)}"
                if len(_kept) < len(_removed)
                else f"Without {_list_names(_removed)}"
            )
        elif len(_changes) <= 2:
            _name = ", ".join(
                f"{n:g} × {_list_names([name])}" for name, n in _changes.items()
            )
        else:
            _name = f"{len(_changes)} rows changed"
        _chart = compare(qc.reweight_parts(listed_data, _changes), _name)
    else:
        _failing = parts.filter(
            pl.col("fails").is_not_null() & (pl.col("part") != REST)
        )["part"].to_list()
        _one = "single year" if is_by_year else "one of these"
        _chart = mo.vstack(
            [
                outcome(
                    not _failing,
                    f"Some constraints would fail without {_list_names(_failing, 3, 60)}."
                    if _failing
                    else f"All of the constraints would still pass without any {_one}.",
                    "above-chart",
                ),
                show_figure(
                    dc.draw_distribution(
                        edges,
                        shares,
                        results,
                        x_title,
                        log_scale,
                        draws=without_one.with_columns(
                            label="Without " + pl.col("left_out")
                        ),
                        draws_name=f"Without one {'year' if is_by_year else 'of these'}",
                        units=units,
                        beyond=share_beyond(by_year),
                        is_adjustable=True,
                    )
                ),
            ]
        )
    _largest = parts.filter(pl.col("part") != REST)
    _tools = (
        [repeat_button, reset_times_button]
        if is_by_year
        else [
            reset_times_button,
            n_largest_slider,
            outcome(
                None,
                f"The largest {len(_largest)} of {n_parts:,} have "
                f"{format_share(_largest['share'].sum())} of the {units}."
                if len(_largest) < n_parts
                else f"All {n_parts} of them are listed.",
            ),
        ]
    )
    mo.vstack(
        [
            mo.hstack(_tools, justify="start", gap=1, wrap=True),
            mo.Html(
                f"<div class='fits-table'><div class='table-and-chart {'' if is_by_year else 'wide-table'}'>"
                f"{_table}<div class='follow'>{_chart}</div></div></div>"
            ),
        ]
    )


@app.cell(column=1, hide_code=True)
def choose_random_years(choices, mo, remember, set_seed, years):
    _most = max(len(years) - 1, 2)
    n_years_slider = mo.ui.slider(
        1,
        _most,
        value=min(choices.get("n random years", max(len(years) // 2, 1)), _most),
        show_value=True,
        label="Years in each try",
        on_change=remember("n random years"),
    )
    draw_button = mo.ui.button(
        label="🎲 Pick different years",
        on_change=lambda _: set_seed(lambda seed: seed + 1),
    )
    return draw_button, n_years_slider


@app.cell(column=1, hide_code=True)
def show_random_years(
    by_year,
    constraints,
    dc,
    dist,
    draw_button,
    edges,
    get_seed,
    log_scale,
    mo,
    n_years_slider,
    np,
    outcome,
    pl,
    qc,
    results,
    section_heading,
    shares,
    show_figure,
    units,
    x_title,
    years,
):
    N_TRIES = qc.N_DRAWS
    _n = n_years_slider.value
    _heading = section_heading(
        "random",
        "Imagine that we only had some of the years. Would the test still pass? This picks "
        f"{_n} of the {len(years)} years at random, tests only those, and then starts again "
        f"with another {_n}, for a total of {N_TRIES} tries.",
    )
    mo.stop(
        len(years) < 3,
        mo.vstack(
            [_heading, outcome(None, "This needs at least three years of data.")]
        ),
    )
    _by_year = by_year.drop_nulls("part")
    _draws = qc.sample_parts(
        _by_year, constraints, _n, N_TRIES, get_seed()
    ).with_columns(label=pl.col("drawn").list.join(", "))

    # Add up the histograms of the years in each selection, instead of counting everything again.
    _weights = {}
    for (_year,), _data in _by_year.group_by("part"):
        _total = _data["weight"].sum()
        _weights[_year] = dist.weighted_histogram(_data, edges) * _total, _total
    _histograms = np.array(
        [
            sum(_weights[y][0] for y in drawn) / sum(_weights[y][1] for y in drawn)
            for drawn in _draws.unique("draw", maintain_order=True)["drawn"].to_list()
        ]
    )
    _failing = _draws.group_by("draw").agg(pl.col("passes").all())["passes"]
    _n_failing = int((~_failing).sum())
    mo.vstack(
        [
            _heading,
            mo.hstack([n_years_slider, draw_button], justify="start", gap=2, wrap=True),
            outcome(
                _n_failing == 0,
                f"At least one constraint fails in {_n_failing} of the {N_TRIES} tries."
                if _n_failing
                else f"All of the constraints pass in all {N_TRIES} tries.",
            ),
            show_figure(
                dc.draw_distribution(
                    edges,
                    shares,
                    results,
                    x_title,
                    log_scale,
                    draws=_draws,
                    band=tuple(np.quantile(_histograms, [0.05, 0.95], axis=0)),
                    units=units,
                )
            ),
            mo.md(
                f"Each small dot is a quantile in one of the {N_TRIES} tries, and it's red if it "
                "fails. If the dots are spread out, the years are very different from each other, "
                "and narrow limits won't last. With fewer years in each try, they spread out more."
            ),
        ]
    )


@app.cell(column=1, hide_code=True)
def choose_contributors(choices, entities, mo, remember, table):
    _name = ("entity", table)
    _chosen = choices.get(_name)
    entity_picker = (
        mo.ui.dropdown(
            entities,
            value=_chosen if _chosen in entities else entities[0],
            allow_select_none=False,
            searchable=True,
            on_change=remember(_name),
        )
        if entities
        else None
    )
    return (entity_picker,)


@app.cell(column=1, hide_code=True)
def read_contributors(entity_picker, mo, outcome, read, section_heading):
    _heading = section_heading(
        "contributors",
        "Drag the ends of the slider to highlight a tail or a peak, and see who and which years are "
        "behind it. If they're all the way at the edge, outliers that aren't shown are included too.",
    )
    mo.stop(
        entity_picker is None,
        mo.vstack(
            [
                _heading,
                outcome(
                    None, "This table has no column that says who reported the data."
                ),
            ]
        ),
    )
    by_entity = read(entity_picker.value)
    mo.vstack(
        [
            _heading,
            mo.Html(
                "<div class='breadcrumbs group-data'><span>Group the data by</span>"
                "<span data-tooltip='Choose any column that says who or where the data comes "
                f"from'>{entity_picker}</span></div>"
            ),
        ]
    )
    return (by_entity,)


@app.cell(column=1, hide_code=True)
def choose_range(
    by_year,
    category,
    choices,
    dist,
    edges,
    log_scale,
    mo,
    np,
    remember,
    test_key,
):
    _name = ("range", test_key, category, log_scale)
    # Don't round these. The slider always puts its steps at equal distances, so if their values
    # weren't evenly spaced, its handles wouldn't line up with the histogram.
    _steps = (np.geomspace if log_scale else np.linspace)(
        edges[0], edges[-1], 101
    ).tolist()
    # Start with the low tail, because that's often where problems are.
    _tail = dist.distribution_quantile(by_year, 0.05)
    _ends = choices.get(_name, [_steps[0], max(_tail, _steps[1])])
    range_slider = mo.ui.range_slider(
        steps=_steps,
        # The histogram might have changed since we remembered these.
        value=[min(_steps, key=lambda step: abs(step - end)) for end in _ends],
        full_width=True,
        on_change=remember(_name),
    )
    return (range_slider,)


@app.cell(column=1, hide_code=True)
def show_range(
    by_entity,
    by_year,
    category,
    dc,
    ds,
    edges,
    entity_picker,
    format_share,
    log_scale,
    make_table,
    mo,
    outcome,
    pl,
    range_slider,
    rr,
    shares,
    show_figure,
    units,
    years,
):
    # The ends of the slider also include any outliers that aren't on the charts.
    _low, _high = range_slider.value
    _ends = _low == range_slider.steps[0], _high == range_slider.steps[-1]
    _picker = rr.draw_range(edges, shares, _low, _high, log_scale, f"{range_slider}")
    # Round these like the numbers below the slider, and like the data. Otherwise, a peak at exactly
    # 1.03 could be left out when the slider says that it ends at 1.03.
    _low = float("-inf") if _ends[0] else float(f"{_low:.4g}")
    _high = float("inf") if _ends[1] else float(f"{_high:.4g}")
    _parts = ds.describe_range(by_entity, category, _low, _high).with_columns(
        pl.col("part").fill_null("Unknown")
    )
    _table = make_table(
        [
            (
                part,
                f"{records:,}",
                format_share(of_range),
                format_share(of_part),
            )
            for part, records, of_range, of_part in _parts.rows()
        ],
        [
            entity_picker.value,
            "Records",
            "Share of what's highlighted",
            f"Share of its {units} that's highlighted",
        ],
    )
    _example = outcome(None, "There's nothing in this part of the distribution.")
    if len(_parts):
        _name, _, _of_range, _of_part = _parts.row(0)
        _example = outcome(
            None,
            f"For example, {_name} has {format_share(_of_range)} of what's highlighted, "
            f"and that's {format_share(_of_part)} of all its {units}"
            + (
                ", so it's nearly always in this part of the distribution."
                if _of_part > 0.9
                else "."
            ),
        )
    # Include years that have nothing in this range.
    _by_year = (
        by_year.select("part")
        .drop_nulls()
        .unique()
        .join(
            ds.describe_range(by_year, category, _low, _high, n_parts=None),
            on="part",
            how="left",
        )
        .with_columns(pl.col("share_of_part").fill_null(0))
        .sort("part")
    )
    _yearly = (
        "<div><h3>How much of each year is highlighted?</h3>"
        f"{show_figure(dc.draw_yearly_shares(_by_year['part'], _by_year['share_of_part'], f'Share of the year', f'of its {units} is highlighted'))}"
        "</div>"
        if years
        else ""
    )
    mo.vstack(
        [
            mo.Html(_picker),
            mo.Html(
                "<div class='side-by-side'><div><h3>Who has the highlighted part?</h3>"
                f"{_table}{_example}</div>{_yearly}</div>"
            ),
        ]
    )


@app.cell(column=1, hide_code=True)
def small_ridges(
    axis,
    by_year,
    ds,
    format_share,
    mo,
    pl,
    rr,
    small_edges,
    units,
    years,
):
    year_curves = ds.smooth_parts(
        by_year if not years else by_year.drop_nulls("part"), small_edges, sigma=2
    )
    year_shares = dict(ds.quantiles_by_part(by_year, []).select("part", "share").rows())

    year_ticks = axis.ends()

    def show_year_ridges(controls, headings, make_ridge):
        """Put a control and a ridge in each year's row."""
        tallest = rr.find_tallest(year_curves)
        rows = "".join(
            f"<tr><th>{year}</th><td>{control}</td>"
            f"<td>{make_ridge(year, tallest)}</td></tr>"
            for year, control in controls.items()
        )
        head = "".join(f"<th>{name}</th>" for name in headings)
        return mo.Html(
            f"<table class='ridge-table'><thead><tr>{head}</tr></thead>"
            f"<tbody>{rows}</tbody><tfoot><tr><td colspan='2'></td>"
            f"<td>{rr.draw_axis(axis, year_ticks)}</td></tr></tfoot></table>"
        )

    def get_curve(year, curves=year_curves):
        return curves.filter(pl.col("part") == year)

    def describe_year(year):
        return f"{year} has {format_share(year_shares.get(year))} of the {units}"

    return describe_year, get_curve, show_year_ridges, year_shares, year_ticks


@app.cell(column=1, hide_code=True)
def choose_errors(
    by_year,
    category,
    choices,
    dc,
    get_presets,
    mo,
    qc,
    remember,
    set_presets,
    test_key,
    units,
    years,
):
    get_presets()  # Make these again if a button or "All" changes them.
    NO_ERROR = "×1"
    _sizes = (1000, 100, 10, 2, 1.5, 1.1)
    _factors = [*_sizes, *(1 / size for size in reversed(_sizes)), -1]
    _options = {dc.format_factor(factor): factor for factor in _factors}
    _options = {
        **{k: v for k, v in _options.items() if v > 1},
        NO_ERROR: 1,
        **{k: v for k, v in _options.items() if v < 1},
    }
    error_years = years or ["all"]  # Some tables have no dates.
    _name = ("errors", test_key, category)
    # Start with the most likely mistake: something's wrong with the newest data.
    _newest = qc.recent_full_years(by_year, 1) if years else error_years
    _saved = choices.get(_name, dict.fromkeys(_newest, "×1k"))

    def _make_picker(value, on_change=None):
        return mo.ui.dropdown(
            _options, value=value, allow_select_none=value is None, on_change=on_change
        )

    _names = {factor: name for name, factor in _options.items()}
    error_pickers = mo.ui.array(
        [_make_picker(_saved.get(year, NO_ERROR)) for year in error_years],
        on_change=lambda values: choices.update(
            {_name: {y: _names[v] for y, v in zip(error_years, values)}}
        ),
    )

    def _set_all(factor):
        if factor is not None:
            choices[_name] = dict.fromkeys(error_years, _names[factor])
            set_presets(lambda n: n + 1)

    _current = {_saved.get(year, NO_ERROR) for year in error_years}
    all_errors_picker = _make_picker(
        _current.pop() if len(_current) == 1 else None, _set_all
    )
    error_share_slider = mo.ui.slider(
        steps=[1, 2, 5, 10, 20, 50, 100],
        value=choices.get("error share", 100),
        show_value=True,
        label=f"Percent of the {units} in those years that's wrong",
        on_change=remember("error share"),
    )
    return all_errors_picker, error_pickers, error_share_slider, error_years


@app.cell(column=1, hide_code=True)
def show_errors(
    COLORS,
    all_errors_picker,
    axis,
    by_year,
    compare,
    constraints,
    dc,
    describe_year,
    dist,
    ds,
    error_pickers,
    error_share_slider,
    error_years,
    format_number,
    format_share,
    get_curve,
    limits,
    mo,
    np,
    outcome,
    pl,
    qc,
    qm,
    rr,
    section_heading,
    show_figure,
    show_year_ridges,
    small_edges,
    units,
    year_shares,
    year_ticks,
    years,
):
    _factors = {
        year: factor
        for year, factor in zip(error_years, error_pickers.value)
        if factor != 1
    }
    _share = error_share_slider.value / 100
    _wrong = qc.simulate_errors(by_year, _factors, _share)
    _wrong_curves = ds.smooth_parts(_wrong.drop_nulls("part"), small_edges, sigma=2)

    def _make_ridge(year, tallest):
        if year not in _factors:
            return rr.draw_ridge(
                get_curve(year),
                axis,
                tallest,
                COLORS["part"],
                tooltip=describe_year(year),
                ticks=year_ticks,
            )
        curve = get_curve(year, _wrong_curves)
        return rr.draw_ridge(
            curve,
            axis,
            tallest,
            COLORS["changed"],
            tooltip=f"{describe_year(year)}. {dc.describe_factor(_factors[year])}",
            note="off the chart" if curve["share"].sum() < 0.1 else "",
            ticks=year_ticks,
        )

    _controls = dict(zip(error_years, error_pickers))
    if len(error_years) > 1:
        _controls = {"All": all_errors_picker, **_controls}

    def _make_row(year, tallest):
        return "" if year == "All" else _make_ridge(year, tallest)

    _sizes, _affected = qm.summarize_mistakes(by_year, _factors, _share)
    _signs = {year for year, factor in _factors.items() if factor < 0}
    _fails = not dist.evaluate_quantile_constraints(_wrong, constraints)["passes"].all()

    _steps = 10 ** (np.linspace(0, 3**0.5, 121) ** 2)  # More of them are small.
    _passing = pl.concat(
        [
            qm.find_passing_shares(
                by_year,
                limits,
                # Include the exact size of the mistake, so that it's on the right side of the edge.
                sorted({*(_steps**_side).tolist(), _sizes.get(_name, 1.0)}),
                _factors,
                _share,
            ).with_columns(side=_side)
            for _name, _side in (("too small", -1), ("too big", 1))
        ]
    )

    _facts = []
    if _factors:
        _fact = f"This changes {format_share(_affected)} of the {units}."
        if len(_sizes) == 1 and not _signs:
            ((_name, _size),) = _sizes.items()
            _needed = qm.find_first_failure(
                _passing.filter(
                    side=1 if _name == "too big" else -1,
                    factor=_size,
                )
            )
            _fact += (
                " The test wouldn't notice a mistake like this, no matter how common it is."
                if _needed is None
                else " The test only notices mistakes like this in more than "
                f"{format_share(_needed)}."
            )
        _facts.append(outcome(None, _fact))
        _chart = compare(_wrong, "With the mistake", is_mistake=True)
    else:
        _chart = compare(by_year, "No mistakes yet")
        _facts.append(outcome(None, "Choose a mistake for at least one year."))

    _notes = []
    if any(
        len({f for f in _factors.values() if f > 0 and (f > 1) == is_big}) > 1
        for is_big in (True, False)
    ):
        _notes.append(
            "Your mistakes have different sizes, so this shows their average: the geometric mean, "
            f"weighted by each year's share of the {units}."
        )
    if len(_sizes) == 2:
        _notes.append(
            "Some of your mistakes are too big and others are too small, so they're marked on both "
            "sides. Each side changes the size of the mistakes in that direction, and leaves the "
            "others as they are."
        )
    if _signs:
        _notes.append(
            "The wrong sign isn't a size, so it's in the middle."
            if "wrong sign" in _sizes
            else "Your mistakes also include the years with the wrong sign."
        )
    _example = limits[0]
    _is_min = _example.min_value is not None
    _example_value = _example.min_value if _is_min else _example.max_value
    _example = (
        f"<b>{dc.describe_limit(_example.quantile, 'min_value' if _is_min else 'max_value', _example_value)}</b> "
        f"means that the {_example.quantile:g} quantile has to be "
        f"{'at least' if _is_min else 'at most'} {format_number(_example_value)}"
    )
    _problems = qc.find_bad_limits(qc.describe_limits(by_year, constraints))
    mo.vstack(
        [
            section_heading(
                "errors",
                "A good test fails if there's a serious mistake in the data. Wrong units are often "
                "off by a factor of 1,000, and percentages by a factor of 100. Choose what's wrong "
                "with each year.",
            ),
            error_share_slider,
            mo.Html(
                "<div class='table-and-chart'>"
                f"{show_year_ridges(_controls, ('Year', 'Values are', 'Its shape'), _make_row)}"
                f"<div class='follow'>{mo.vstack([_chart, *_facts])}</div></div>"
            ),
            mo.Html(
                "<h3 class='subsection'>How bad does a mistake have to be?</h3>"
                "<p>If a mistake is in the gray area, the test still passes, so we wouldn't notice "
                "it. Bigger mistakes are farther from the middle, and more common ones are higher up. "
                f"Each thin gray line is one limit. For example, {_example}.</p>"
                "<p>The dashed purple line is how much of the data is wrong in the years you chose. "
                "Below it, only some of the data in those years is wrong. Above it, the same mistake "
                "spreads to the other years.</p>"
            ),
            *[outcome("warning", problem) for problem in _problems],
            *[outcome(None, note) for note in _notes],
            show_figure(
                dc.draw_detection(
                    _passing,
                    units,
                    years={y: _share * year_shares.get(y, 0) for y in _factors}
                    if years
                    else {},
                    wrong=_affected,
                    sizes=_sizes,
                    fails=_fails,
                )
            ),
        ]
    )


@app.cell(column=1, hide_code=True)
def show_row_filter(
    PUDL_DBT_PATH,
    by_year,
    category,
    dc,
    dist,
    ds,
    format_share,
    mo,
    outcome,
    read,
    section_heading,
    show_figure,
    table,
    tc,
    test,
    year,
    years,
):
    _heading = section_heading(
        "filter",
        "Records that a test leaves out aren't tested at all. A sudden change in how many there "
        "are could be a problem that the test won't notice.",
    )
    mo.stop(
        not test.row_condition,
        mo.vstack([_heading, outcome(None, "This test includes all rows.")]),
    )
    _everything = read(year, None)
    _excluded = ds.excluded_share(_everything, by_year).drop_nulls("part")
    _total = 1 - by_year["records"].sum() / _everything["records"].sum()
    _warnings = [
        outcome(
            "warning",
            f"If {error}, the filter would include {then:,} records instead of {now:,} "
            f"({then / now - 1:+.1%}). That could hide the mistake.",
        )
        for error, now, then in tc.find_hidden_errors(
            test, dist.dbt_relation(table, PUDL_DBT_PATH), [category]
        ).rows()
    ]
    mo.vstack(
        [
            _heading,
            outcome(
                None,
                f"The filter leaves out {format_share(_total)} of the records that have a value and a "
                "weight.",
            ),
            *_warnings,
            *(
                [
                    show_figure(
                        dc.draw_yearly_shares(
                            _excluded["part"],
                            _excluded["records_excluded"],
                            "Records left out",
                            "of its records are left out",
                        )
                    )
                ]
                if years and _total
                else []
            ),
        ]
    )


if __name__ == "__main__":
    app.run()
