# /// script
# [tool.marimo.display]
# theme = "dark"
# ///

import marimo

__generated_with = "0.26.1"
app = marimo.App(
    width="columns",
    app_title="dbt quantile constraints",
    css_file="../../src/pudl/viz/notebook.css",
)


@app.cell(column=0, hide_code=True)
def imports():
    import difflib
    import html

    import duckdb
    import marimo as mo
    import numpy as np
    import polars as pl
    import yaml
    from pydantic import ValidationError

    return duckdb, html, mo, pl


@app.cell(column=0, hide_code=True)
def import_pudl():
    # These are separate from the other imports, because marimo runs this cell again when our code
    # changes.
    from pudl import PUDL_DBT_PATH
    from pudl.validate import distributions as dist
    from pudl.validate import quantile_tests as qt
    from pudl.validate import quantile_drafts as qd
    from pudl.validate import quantile_generation as qg
    from pudl.viz.theme import COLORS
    from pudl.workspace.setup import PudlPaths

    return PUDL_DBT_PATH, PudlPaths, dist, qd, qt


@app.cell(column=0, hide_code=True)
def import_helpers():
    # These are in files next to this one, because the notebook for exploring tests uses them too.
    from notebook_helpers import (
        describe_results,
        get_axis_title,
        hide_widgets,
        shorten_test_name,
        show_breadcrumbs,
        show_descriptions,
        step_heading,
    )

    return (
        get_axis_title,
        hide_widgets,
        shorten_test_name,
        show_breadcrumbs,
        show_descriptions,
        step_heading,
    )


@app.cell(column=0, hide_code=True)
def intro(PUDL_DBT_PATH, PudlPaths, mo):
    mo.vstack(
        [
            mo.md(
                """
                # Quantile constraints

                Check whether the values in a column are distributed the way we expect. Each
                constraint gives the range where one quantile should fall. For example, the
                median (quantile 0.5) heat content of bituminous coal should be between 20.5 and
                26.5 MMBtu per ton.
                """
            ),
            mo.accordion(
                {
                    "How the tests work": mo.md(
                        """
                        - **Quantiles:** quantile 0.05 is the value that 5% of the data is at or
                          below. Low and high quantiles describe the tails of the distribution
                          without being affected by a few extreme outliers.
                        - **Weight by:** makes some records count more than others. For example,
                          weighting a price by quantity makes large purchases matter more than
                          small ones. Without a weight, all records count equally.
                        - **Group by:** gives each category, like each type of fuel, its own
                          distribution and its own constraints. Weights are only compared within a
                          category, so it's fine if categories use different units.
                        - **Passing:** a quantile passes if it's within its range, including the
                          ends. A category that has constraints but no data fails.
                        - These are the `expect_quantile_constraints` tests that dbt runs on the
                          full ETL outputs, and the values here are calculated in the same way.
                        """
                    ),
                    "Which files this uses": mo.md(
                        f"""
                        Reading data from `{PudlPaths().parquet_path()}`

                        Editing tests in `{PUDL_DBT_PATH}`
                        """
                    ),
                }
            ),
        ]
    )


@app.cell(column=0, hide_code=True)
def explain_disabled(html, mo):
    def explain_disabled(button, reason):
        """Say why a button is disabled, if there's a reason, when the mouse is over it."""
        if not reason:
            return button
        # Disabled buttons ignore the mouse, so the tooltip has to be on something around it.
        return mo.Html(
            f"<div data-tooltip='{html.escape(reason)}' style='cursor:not-allowed'>{button}</div>"
        )

    return


@app.cell(column=0, hide_code=True)
def ui_memory(mo):
    # Plain dicts, because these only need to be remembered, and shouldn't trigger updates.
    # The controls start with these values, so they survive reloading the tests or the page.
    choices = {}  # How things are shown
    drafts = {}  # Unsaved changes to each test
    zooms = {}  # The part of the x-axis to show in each chart that's zoomed in
    outcomes = {}  # Whether each test that we've checked passes

    get_version, set_version = mo.state(0)  # Changes when a test is saved.
    get_rows_version, set_rows_version = mo.state(0)  # Changes when a constraint does.
    get_zoom_version, set_zoom_version = mo.state(0)  # Changes when a chart is zoomed.
    get_table_version, set_table_version = mo.state(
        0
    )  # Changes to make the table again.
    get_page_version, set_page_version = mo.state(
        0
    )  # Changes to make all controls again.
    get_message, set_message = mo.state(None)  # The outcome of the last save.

    # Which test is shown. This can have a table, column, group_by, and test. If any are missing,
    # we choose one that has tests. The default is an example that has many categories.
    get_location, set_location = mo.state(
        {"table": "out_eia923__fuel_receipts_costs", "column": "fuel_mmbtu_per_unit"},
        allow_self_loops=True,
    )
    # Whether to save the current test, and whether to warn that it fails before doing that.
    get_is_saving, set_is_saving = mo.state(False)
    get_is_warning, set_is_warning = mo.state(False, allow_self_loops=True)
    get_edits_version, set_edits_version = mo.state(
        0
    )  # Changes when the list of unsaved tests does.

    def go_to(location):
        """Show another test. Any unsaved edits to this one are kept in `drafts`."""
        set_message(None)
        set_location(location)

    def list_edits(key, summary):
        """Remember what to say about a test in the list of unsaved tests.

        The summary has the test's ``name``, whether it ``passes``, and an ``outcome`` that explains
        why. It's None if the test has no unsaved edits.
        """
        draft = drafts.get(key, {})
        if draft.get("unsaved") != summary:
            draft["unsaved"] = summary
            set_edits_version(lambda version: version + 1)

    def forget_edits(key):
        """Discard the unsaved changes to a test."""
        drafts.pop(key, None)
        set_edits_version(lambda version: version + 1)

    def remember(name):
        """Get a function that remembers the value of a control."""
        return lambda value: choices.update({name: value})

    def remember_draft(key, name):
        """Get a function that remembers an unsaved change to a test."""
        return lambda value: drafts.setdefault(key, {}).update({name: value})

    return (
        choices,
        drafts,
        get_location,
        get_page_version,
        get_version,
        go_to,
        list_edits,
        remember,
        remember_draft,
        set_edits_version,
        set_page_version,
        set_rows_version,
        set_table_version,
    )


@app.cell(column=0, hide_code=True)
def make_widgets(hide_widgets, mo):
    # Import these here, instead of using the imports above. notebook_widgets.py explains why.
    from chart_widget import QuantileCharts as _QuantileCharts
    from notebook_widgets import ColumnDivider as _ColumnDivider
    from notebook_widgets import PageLoad as _PageLoad
    from notebook_widgets import WindowFocus as _WindowFocus

    page_load = mo.ui.anywidget(_PageLoad())
    window_focus = mo.ui.anywidget(_WindowFocus())
    # Another cell fills this, so that dragging a limit updates the charts instead of replacing them.
    chart_widget = mo.ui.anywidget(_QuantileCharts())
    # The cell that shows the charts uses this, so that it doesn't run again after every edit.
    charts_view = mo.Html(chart_widget.text)
    # Likewise, cells that use the widget itself run again after every edit. This is for the ones
    # that shouldn't, because they read data.
    clear_charts = chart_widget.widget.clear
    hide_widgets(
        page_load,
        window_focus,
        mo.ui.anywidget(_ColumnDivider()),
        stylesheet="editor.css",
    )
    return clear_charts, page_load


@app.cell(column=0, hide_code=True)
def refresh_controls(choices, drafts, page_load, set_page_version):
    # Run this cell whenever the page is loaded. The controls are already right the first time, unless
    # this notebook's code has been changed since then.
    if page_load.value["page"]:
        page_load.widget.n_loads += 1
    if page_load.widget.n_loads > 1 or choices or drafts:
        set_page_version(lambda version: version + 1)


@app.cell(column=0, hide_code=True)
def keep_drafts(
    PUDL_DBT_PATH,
    drafts,
    mo,
    qd,
    qt,
    set_edits_version,
    set_page_version,
    set_rows_version,
    set_table_version,
):
    # Unsaved edits are also kept in a file, so that they aren't lost if this notebook stops, and
    # the notebook for exploring tests can show them.
    DRAFTS_PATH = mo.notebook_dir() / "drafts.json"

    def store_draft(key, test, has_edits=True):
        """Update the file after a test changes, or remove the test if it has no more edits."""
        draft = None
        if has_edits and key in drafts:
            draft = qd.QuantileTestDraft.from_notebook(key, drafts[key], test)
        qd.store_draft(DRAFTS_PATH, key, draft)

    _saved = [
        (test.table, test.column, test.group_by, name)
        for tests in qt.load_quantile_tests(PUDL_DBT_PATH).values()
        for name, test in qt.name_quantile_tests(tests).items()
    ]
    _restored = {
        key: draft
        for key, draft in qd.restore_drafts(DRAFTS_PATH, _saved).items()
        if key not in drafts
    }
    if _restored:
        drafts.update(_restored)
        for _update in (
            set_edits_version,
            set_page_version,
            set_rows_version,
            set_table_version,
        ):
            _update(lambda version: version + 1)
    return (store_draft,)


@app.cell(column=0, hide_code=True)
def load_tests(PUDL_DBT_PATH, get_version, qt):
    get_version()
    tests_by_table = {}
    for _tests in qt.load_quantile_tests(PUDL_DBT_PATH).values():
        for _test in _tests:
            tests_by_table.setdefault(_test.table, []).append(_test)
    return (tests_by_table,)


@app.cell(column=1, hide_code=True)
def choose_tables(choices, get_page_version, mo, remember):
    get_page_version()
    show_all_tables = mo.ui.switch(
        value=choices.get("all_tables", False),
        label="List all tables, not just the ones with quantile tests",
        on_change=remember("all_tables"),
    )
    _reason = (
        "The table menu above normally lists only tables that already have quantile tests. "
        "Turn this on to choose any other PUDL table, so you can write its first one."
    )
    show_all_tables_view = mo.Html(
        f"<div data-tooltip='{_reason}'>{show_all_tables}</div>"
    )
    return show_all_tables, show_all_tables_view


@app.cell(column=1, hide_code=True)
def locate_table(get_location):
    # This doesn't use the pickers, because they change before we've asked about unsaved edits.
    location = get_location()
    table = location["table"]
    return location, table


@app.cell(column=1, hide_code=True)
def choose_table(
    PudlPaths,
    get_page_version,
    go_to,
    mo,
    show_all_tables,
    table,
    tests_by_table,
):
    get_page_version()
    _tables = {table, *tests_by_table}
    if show_all_tables.value:
        _tables |= {path.stem for path in PudlPaths().parquet_path().iterdir()}
    _options = {
        f"{name} ({len(tests_by_table[name])})"
        if name in tests_by_table
        else name: name
        for name in sorted(_tables, key=lambda name: name.lstrip("_"))
    }
    _labels = {name: label for label, name in _options.items()}
    table_picker = mo.ui.dropdown(
        _options,
        value=_labels[table],
        allow_select_none=False,
        searchable=True,
        on_change=lambda name: go_to({"table": name}),
    )
    return (table_picker,)


@app.cell(column=1, hide_code=True)
def read_schema(PUDL_DBT_PATH, dist, table):
    relation = dist.dbt_relation(table, PUDL_DBT_PATH)
    column_types = dist.read_column_types(relation)
    numeric_columns = [
        name
        for name, dtype in column_types.items()
        if dtype.startswith(("DOUBLE", "FLOAT", "DECIMAL")) or "INT" in dtype
    ]
    group_by_columns = [
        name
        for name, dtype in column_types.items()
        if dtype.startswith(("VARCHAR", "ENUM", "BOOLEAN")) or "INT" in dtype
    ]
    return group_by_columns, numeric_columns, relation


@app.cell(column=1, hide_code=True)
def locate_test(
    group_by_columns,
    location,
    numeric_columns,
    qt,
    table,
    tests_by_table,
):
    """Find the test to show: the one that was asked for, or else the first one."""
    _tests = qt.name_quantile_tests(tests_by_table.get(table, []))
    # The number of tests of each column. Show the ones that have tests first.
    column_counts = {
        name: sum(test.column == name for test in _tests.values())
        for name in numeric_columns
    }
    column_counts = dict(sorted(column_counts.items(), key=lambda item: -item[1]))
    found_column = location.get("column")
    if found_column not in column_counts:
        found_column = next(iter(column_counts), None)

    # The number of tests with each way of grouping that column, which can be None
    _groups = [test.group_by for test in _tests.values() if test.column == found_column]
    group_by_counts = {
        name: _groups.count(name) for name in [None, *group_by_columns, *_groups]
    }
    group_by_counts = dict(sorted(group_by_counts.items(), key=lambda item: -item[1]))
    group_by = location.get("group_by", _groups[0] if _groups else None)
    if group_by not in group_by_counts:
        group_by = None

    # Several tests can be in the same place, if they use different records.
    NEW_TEST = "New test"
    tests_here = {
        name: test
        for name, test in _tests.items()
        if test.column == found_column and test.group_by == group_by
    }
    test_name = location.get("test")
    if test_name not in (*tests_here, NEW_TEST):
        test_name = next(iter(tests_here), NEW_TEST)
    return (
        NEW_TEST,
        column_counts,
        found_column,
        group_by,
        group_by_counts,
        test_name,
        tests_here,
    )


@app.cell(column=1, hide_code=True)
def choose_column(
    column_counts,
    found_column,
    get_page_version,
    go_to,
    group_by,
    group_by_counts,
    mo,
    table,
):
    get_page_version()

    def _pick(counts, current, none_label, on_change):
        labels = {
            name: f"{name or none_label} ({count})" if count else name or none_label
            for name, count in counts.items()
        }
        return mo.ui.dropdown(
            {label: name for name, label in labels.items()},
            value=labels[current],
            allow_select_none=False,
            searchable=True,
            on_change=on_change,
        )

    column_picker = _pick(
        column_counts or {None: 0},
        found_column,
        "no numeric columns",
        lambda name: go_to({"table": table, "column": name}),
    )
    group_by_picker = _pick(
        group_by_counts,
        group_by,
        "not grouped",
        lambda name: go_to({"table": table, "column": found_column, "group_by": name}),
    )
    return column_picker, group_by_picker


@app.cell(column=1, hide_code=True)
def choose_test(
    NEW_TEST,
    clear_charts,
    found_column,
    get_axis_title,
    get_page_version,
    go_to,
    group_by,
    mo,
    shorten_test_name,
    table,
    test_name,
    tests_here,
):
    get_page_version()
    if found_column is None:
        clear_charts()
    mo.stop(found_column is None)
    column = found_column
    x_title = get_axis_title(table, column)

    # `saved_test` is the test as it's currently defined in the schema file.
    saved_test = tests_here.get(test_name)
    draft_key = (table, column, group_by, test_name)

    def _go_to_test(name):
        go_to({"table": table, "column": column, "group_by": group_by, "test": name})

    # Most places have one test, so only ask which one to show if there's a choice.
    test_picker = mo.ui.radio(
        {
            shorten_test_name(name, table, column, group_by): name
            for name in (*tests_here, NEW_TEST)
        },
        value=shorten_test_name(test_name, table, column, group_by),
        inline=True,
        label="**Test:**",
        on_change=_go_to_test,
    )
    add_test_button = mo.ui.button(
        label="Add a separate test of this column",
        on_change=lambda _: _go_to_test(NEW_TEST),
    )
    _reason = (
        "All of the charts below belong to one test, which has one weight, row filter, and "
        "severity. Add a separate test if some constraints need different ones. To constrain "
        "another category in this test, use the + under its chart instead."
    )
    if not tests_here:
        test_picker_view = mo.md("**There are no quantile tests here yet.**")
    elif len(tests_here) == 1 and test_name != NEW_TEST:
        test_picker_view = mo.Html(
            f"<div data-tooltip='{_reason}'>{add_test_button}</div>"
        )
    else:
        test_picker_view = test_picker
    return column, draft_key, saved_test, test_picker_view


@app.cell(column=1, hide_code=True)
def show_pickers(
    column_picker,
    found_column,
    group_by_picker,
    mo,
    show_all_tables_view,
    show_breadcrumbs,
    step_heading,
    table_picker,
):
    _no_columns = [
        mo.callout(
            "This table has no numeric columns. Choose another one.", kind="warn"
        ),
        show_all_tables_view,  # The next cell shows this, but it doesn't run without a column.
    ]
    mo.vstack(
        [
            step_heading(1, "Choose a test"),
            show_breadcrumbs(
                [
                    ("Table (number of quantile tests)", table_picker),
                    ("Column (number of quantile tests)", column_picker),
                    ("Group by (number of quantile tests)", group_by_picker),
                ]
            ),
            *(_no_columns if found_column is None else []),
        ],
        gap=0.5,
    )


@app.cell(column=1, hide_code=True)
def choose_settings(
    column,
    draft_key,
    drafts,
    get_page_version,
    mo,
    numeric_columns,
    remember_draft,
    saved_test,
):
    get_page_version()
    NO_COLUMN = "(none)"
    _draft = drafts.get(draft_key, {})
    _weight = _draft.get("weight_column", saved_test and saved_test.weight_column)
    _options = [name for name in numeric_columns if name != column]
    weight_picker = mo.ui.dropdown(
        [NO_COLUMN, *_options],
        value=_weight if _weight in _options else NO_COLUMN,
        allow_select_none=False,
        searchable=True,
        full_width=True,
        label="Weight by",
        on_change=remember_draft(draft_key, "weight_column"),
    )
    row_condition_box = mo.ui.text(
        value=_draft.get("row_condition", saved_test and saved_test.row_condition)
        or "",
        placeholder="e.g. report_date >= '2015-01-01'",
        full_width=True,
        label="Only include rows where (SQL)",
        on_change=remember_draft(draft_key, "row_condition"),
    )
    return NO_COLUMN, row_condition_box, weight_picker


@app.cell(column=1, hide_code=True)
def show_settings(
    mo,
    row_condition_box,
    show_all_tables_view,
    test_picker_view,
    weight_picker,
):
    mo.vstack(
        [
            mo.Html(
                f"<div class='test-settings'>{weight_picker}{row_condition_box}</div>"
            ),
            mo.hstack(
                [test_picker_view, show_all_tables_view],
                justify="start",
                gap=2,
                wrap=True,
            ),
        ],
        align="stretch",
        gap=1,
    )


@app.cell(column=1, hide_code=True)
def show_descriptions(
    column,
    group_by,
    mo,
    show_descriptions,
    table,
    weight_column,
):
    mo.Html(
        f"<div>What these are:</div>{show_descriptions(table, column, group_by, weight_column)}"
    )


@app.cell(column=1, hide_code=True)
def read_distribution(
    NO_COLUMN,
    clear_charts,
    column,
    dist,
    draft_key,
    drafts,
    duckdb,
    group_by,
    list_edits,
    mo,
    pl,
    relation,
    row_condition_box,
    store_draft,
    test_name,
    weight_picker,
):
    weight_column = None if weight_picker.value == NO_COLUMN else weight_picker.value
    row_condition = row_condition_box.value.strip() or None

    _error = None
    try:
        distribution = dist.weighted_distribution(
            relation, column, weight_column, group_by, row_condition
        )
    except duckdb.Error as err:
        _error = err
    if _error is not None:
        clear_charts()  # Otherwise it would keep showing the last data that worked.
        _unsaved = drafts.get(draft_key, {}).get("unsaved") or {}
        list_edits(
            draft_key,
            {
                "name": _unsaved.get("name") or test_name,
                "passes": False,
                "outcome": "Its query doesn't work.",
            },
        )
        store_draft(draft_key, None)
    mo.stop(
        _error is not None,
        mo.callout(
            mo.md(f"**That query doesn't work.**\n\n```\n{_error}\n```"), kind="danger"
        ),
    )

    # The number of records in each category, largest first. The total weights of different
    # categories can't be compared, because they can have different units, like tons and Mcf.
    category_records = dict(
        distribution.group_by("category")
        .agg(pl.col("records").sum())
        .sort("records", "category", descending=[True, False])
        .iter_rows()
    )
    return (weight_column,)


if __name__ == "__main__":
    app.run()
