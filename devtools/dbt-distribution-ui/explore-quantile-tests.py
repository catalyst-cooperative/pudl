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

    return duckdb, functools, html, mo, pl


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
    from pudl.validate import quantile_generation as qg
    from pudl.validate import table_context as tc
    from pudl.viz import distributions as dc
    from pudl.viz import ridges as rr
    from pudl.viz.theme import COLORS, format_number, format_share

    return (
        COLORS,
        PUDL_DBT_PATH,
        describe_results,
        dist,
        format_number,
        hide_widgets,
        qg,
        qt,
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
                          files.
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

    return get_location, get_version, go_to, open_link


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
def load_tests(PUDL_DBT_PATH, get_version, qt):
    get_version()

    tests = {}  # Every test, by its location and name
    for _tests in qt.load_quantile_tests(PUDL_DBT_PATH).values():
        for _name, _test in qt.name_quantile_tests(_tests).items():
            tests[(_test.table, _test.column, _test.group_by, _name)] = _test
    return (tests,)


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
    return (results,)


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


if __name__ == "__main__":
    app.run()
