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
    import uuid

    import duckdb
    import marimo as mo
    import numpy as np
    import polars as pl
    import yaml
    from pydantic import ValidationError

    return ValidationError, difflib, duckdb, html, mo, np, pl, uuid, yaml


@app.cell(column=0, hide_code=True)
def import_pudl():
    # These are separate from the other imports, because marimo runs this cell again when our code
    # changes.
    from pudl import PUDL_DBT_PATH
    from pudl.validate import distributions as dist
    from pudl.validate import quantile_tests as qt
    from pudl.validate import quantile_drafts as qd
    from pudl.validate import quantile_generation as qg
    from pudl.validate import quantile_review as qr
    from pudl.validate import table_context as tc
    from pudl.viz.theme import COLORS
    from pudl.workspace.setup import PudlPaths

    return COLORS, PUDL_DBT_PATH, PudlPaths, dist, qd, qg, qr, qt, tc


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
        describe_results,
        get_axis_title,
        hide_widgets,
        shorten_test_name,
        show_breadcrumbs,
        show_descriptions,
        step_heading,
    )


@app.cell(column=0, hide_code=True)
def link_to_explorer():
    # This starts the notebook for exploring tests the first time that it makes a link.
    from explorer_server import get_explorer_link

    return (get_explorer_link,)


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

    return (explain_disabled,)


@app.cell(column=0, hide_code=True)
def ui_memory(mo):
    # Plain dicts, because these only need to be remembered, and shouldn't trigger updates.
    # The controls start with these values, so they survive reloading the tests or the page.
    choices = {}  # How things are shown
    drafts = {}  # Unsaved changes to each test
    zooms = {}  # The part of the x-axis to show in each chart that's zoomed in
    outcomes = {}  # Whether each test that we've checked passes
    requests = {}  # What we've asked agents to do, and what happened

    get_version, set_version = mo.state(0)  # Changes when a test is saved.
    get_rows_version, set_rows_version = mo.state(0)  # Changes when a constraint does.
    get_zoom_version, set_zoom_version = mo.state(0)  # Changes when a chart is zoomed.
    get_table_version, set_table_version = mo.state(
        0
    )  # Changes to make the table again.
    get_page_version, set_page_version = mo.state(
        0
    )  # Changes to make all controls again.
    # Changes when a request does. The cells with buttons that change it have to run again too.
    get_requests_version, set_requests_version = mo.state(0, allow_self_loops=True)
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
        forget_edits,
        get_edits_version,
        get_is_saving,
        get_is_warning,
        get_location,
        get_message,
        get_page_version,
        get_requests_version,
        get_rows_version,
        get_table_version,
        get_version,
        get_zoom_version,
        go_to,
        list_edits,
        outcomes,
        remember,
        remember_draft,
        requests,
        set_edits_version,
        set_is_saving,
        set_is_warning,
        set_location,
        set_message,
        set_page_version,
        set_requests_version,
        set_rows_version,
        set_table_version,
        set_version,
        set_zoom_version,
        zooms,
    )


@app.cell(column=0, hide_code=True)
def make_widgets(hide_widgets, mo):
    # Import these here, instead of using the imports above. notebook_widgets.py explains why.
    from chart_widget import QuantileCharts as _QuantileCharts
    from notebook_widgets import ColumnDivider as _ColumnDivider
    from notebook_widgets import CopyPrompt as _CopyPrompt
    from notebook_widgets import PageLoad as _PageLoad
    from notebook_widgets import WindowFocus as _WindowFocus

    page_load = mo.ui.anywidget(_PageLoad())
    window_focus = mo.ui.anywidget(_WindowFocus())
    # Another cell fills this, so that dragging a limit updates the charts instead of replacing them.
    chart_widget = mo.ui.anywidget(_QuantileCharts())
    copy_widget = mo.ui.anywidget(_CopyPrompt())
    # The cell that shows the charts uses this, so that it doesn't run again after every edit.
    charts_view = mo.Html(chart_widget.text)
    # Likewise, cells that use the widget itself run again after every edit. This is for the ones
    # that shouldn't, because they read data.
    clear_charts = chart_widget.widget.clear
    copy_view = mo.Html(copy_widget.text)
    set_prompt = copy_widget.widget.set_prompt
    hide_widgets(
        page_load,
        window_focus,
        mo.ui.anywidget(_ColumnDivider()),
        stylesheet="editor.css",
    )
    return (
        chart_widget,
        charts_view,
        clear_charts,
        copy_view,
        copy_widget,
        page_load,
        set_prompt,
        window_focus,
    )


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
    return column, draft_key, saved_test, test_picker_view, x_title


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
def warn_about_failures(
    failures,
    get_is_warning,
    html,
    mo,
    set_is_saving,
    set_is_warning,
):
    def _save(_):
        set_is_warning(False)
        set_is_saving(True)

    fix_button = mo.ui.button(
        label="Go back and fix them",
        on_change=lambda _: set_is_warning(False),
        full_width=True,
    )
    save_anyway_button = mo.ui.button(
        label="Save anyway", kind="warn", on_change=_save, full_width=True
    )
    _failures = "".join(f"<li>{html.escape(name)}</li>" for name in failures)
    mo.Html(
        f"""
        <div class="dialog-backdrop">
          <div class="dialog" role="alertdialog" aria-label="This test would fail">
            <h3>This test would fail</h3>
            <p>These constraints don't pass with the current data:</p>
            <ul class="failures">{_failures}</ul>
            <p>Please fix them before saving, unless you want the test to fail, for example
            because it shows a problem with the data.</p>
            <div class="dialog-buttons">{fix_button}{save_anyway_button}</div>
          </div>
        </div>
        """
    ) if get_is_warning() else None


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
    return category_records, distribution, row_condition, weight_column


@app.cell(column=1, hide_code=True)
def suggest(dist, distribution, np):
    def suggest_row(category, quantile, other_limits=()):
        """Get a starting point for a new constraint, based on the current data.

        These always pass. Limits are beyond the current value by at least 10% of the distance
        between quantiles 0.05 and 0.95, so that small changes don't matter.
        If a category already has some limits, new ones are also at least 4% of the distance
        between those away from the current value, so that they're easy to see and to drag.
        """
        data = dist.select_category(distribution, category)
        low, value, high = (
            dist.distribution_quantile(data, q) for q in (0.05, quantile, 0.95)
        )
        extent = [low, high, *other_limits]
        margin = max(0.1 * (high - low), 0.04 * (max(extent) - min(extent)))
        margin = margin or 0.1 * abs(value) or 1
        step = 10.0 ** np.floor(np.log10(margin))

        row = {"category": category, "quantile": quantile}
        if quantile <= 0.9:  # The highest quantiles only need a maximum.
            limit = np.floor((value - margin) / step) * step
            if limit <= 0 <= data["value"].min():
                # No values are negative, so a limit of 0 or less wouldn't do anything.
                row["min_value"] = float(f"{value / 2:.1g}")
            else:
                row["min_value"] = float(f"{limit:.10g}")
        if quantile >= 0.1:  # The lowest only need a minimum.
            limit = np.ceil((value + margin) / step) * step
            row["max_value"] = float(f"{limit:.10g}")
        return row

    def suggest_rows(categories, other_limits=()):
        """Suggest constraints on both tails and the middle of some distributions."""
        return [
            suggest_row(category, quantile, other_limits)
            for category in categories
            if not dist.select_category(distribution, category).is_empty()
            for quantile in (0.05, 0.5, 0.95)
        ]

    def suggest_missing_rows(category, rows):
        """Suggest constraints for the parts of a distribution that don't have any.

        Most only need 3: one for each tail, and one for the middle. The user can add others.
        """

        def get_part(quantile):
            return (
                "low" if quantile < 0.25 else "middle" if quantile <= 0.75 else "high"
            )

        if len(rows) >= 3:
            return []
        parts = {get_part(row["quantile"]) for row in rows}
        limits = [
            row[side]
            for row in rows
            for side in ("min", "max")
            if row[side] is not None
        ]
        return [
            row
            for row in suggest_rows([category], limits)
            if get_part(row["quantile"]) not in parts
        ]

    return suggest_missing_rows, suggest_row, suggest_rows


@app.cell(column=1, hide_code=True)
def name_codes(group_by, table, tc):
    code_names = tc.get_code_names(table, group_by)
    return (code_names,)


@app.cell(column=1, hide_code=True)
def choose_categories(
    category_records,
    choices,
    code_names,
    get_page_version,
    group_by,
    mo,
    remember,
    saved_test,
    table,
):
    get_page_version()
    MAX_CHARTS = 60  # Some columns, like IDs, have thousands of values.

    def _label(category):
        name = f" · {code_names[category]['label']}" if category in code_names else ""
        return f"{category}{name} ({category_records.get(category, 0):,})"

    _configured = list(saved_test.constraints) if saved_test and group_by else []
    category_labels = {
        _label(category): category for category in [*category_records, *_configured]
    }
    # Show all of them, so that it's easy to see which ones don't have any constraints.
    _choice_name = f"categories of {table}.{group_by}"
    _default = choices.get(_choice_name, list(category_records)[:MAX_CHARTS])
    category_filter = mo.ui.multiselect(
        category_labels,
        value=[
            label
            for label, category in category_labels.items()
            if category in _default or category in _configured
        ],
        full_width=True,
        label=f"Show these values of `{group_by}` (number of records)",
        on_change=remember(_choice_name),
    )
    _note = (
        f"There are {len(category_records):,} values, so only the {MAX_CHARTS} with the most "
        "records are shown at first."
        if len(category_records) > MAX_CHARTS
        else ""
    )
    mo.Html(
        f"<div class='test-settings'>{category_filter}</div>{_note}"
    ) if group_by else None
    return (category_filter,)


@app.cell(column=0, hide_code=True)
def store_constraints(
    draft_key,
    drafts,
    pl,
    qg,
    saved_test,
    set_page_version,
    set_rows_version,
    set_table_version,
    tests_by_table,
):
    # Unsaved constraints are kept in `drafts`. The charts and the table both read and change them
    # there. By default, these functions use the test that's being shown.
    ROW_SCHEMA = {
        "category": pl.String,
        "quantile": pl.Float64,
        "min_value": pl.Float64,
        "max_value": pl.Float64,
    }
    MANY_CHARTS = "(many charts)"  # For undoing changes that weren't made in one chart

    def find_saved_test(key):
        """Get a test as it's currently defined in the schema file, if it's there."""
        if key == draft_key:
            return saved_test
        table, column, group_by, name = key
        return next(
            (
                test
                for test in tests_by_table.get(table, [])
                if (test.column, test.group_by, test.name) == (column, group_by, name)
            ),
            None,
        )

    def get_rows(key=draft_key):
        """Get the current constraints on each category."""
        draft = drafts.get(key, {})
        if "rows" in draft:
            return draft["rows"]
        saved = find_saved_test(key)
        if saved is None:
            return []  # Only suggest constraints when the user asks for them.
        return [
            {"category": category, **constraint.model_dump()}
            for category, constraints in saved.constraints.items()
            for constraint in constraints
        ]

    def get_category_metadata(key=draft_key):
        """Get the current description and provenance of each category that has them."""
        saved = qg.read_metadata(find_saved_test(key))
        return drafts.get(key, {}).get("category_metadata", saved)

    def get_undo_steps(key=draft_key):
        """Get what the test was like before each edit, and which category's chart made it."""
        return list(drafts.get(key, {}).get("undo", []))

    def make_undo_step(category, key=draft_key):
        """Remember what the test is like now, before changing it."""
        return {
            "category": category,
            "rows": get_rows(key),
            "category_metadata": get_category_metadata(key),
            "description": drafts.get(key, {}).get("description"),
        }

    def set_rows(
        rows,
        undo_steps=(),
        update_table=True,
        category_metadata=None,
        source=None,
        key=draft_key,
    ):
        """Change the constraints, and update everything that depends on them.

        If there's a source, use it as the provenance of any new constraints.
        """
        if category_metadata is None:
            category_metadata = get_category_metadata(key)
        if source:
            category_metadata = qg.update_provenance(
                get_rows(key), rows, category_metadata, source
            )
        drafts.setdefault(key, {}).update(
            {
                "rows": rows,
                "undo": list(undo_steps)[-100:],
                "category_metadata": category_metadata,
            }
        )
        set_rows_version(lambda version: version + 1)
        if update_table:
            set_table_version(lambda version: version + 1)

    def undo_last(_=None):
        """Undo the last change to the test that's being shown."""
        steps = get_undo_steps()
        if not steps:
            return
        step = steps.pop()
        draft = drafts[draft_key]
        if draft.get("description") != step["description"]:
            draft.pop("description", None)
            if step["description"] is not None:
                draft["description"] = step["description"]
            set_page_version(lambda version: version + 1)
        if "settings" in step:  # An agent chose these.
            draft.update(step["settings"])
            set_page_version(lambda version: version + 1)
        set_rows(step["rows"], steps, category_metadata=step["category_metadata"])

    return (
        MANY_CHARTS,
        ROW_SCHEMA,
        find_saved_test,
        get_category_metadata,
        get_rows,
        get_undo_steps,
        make_undo_step,
        set_rows,
        undo_last,
    )


@app.cell(column=0, hide_code=True)
def read_rows(
    get_category_metadata,
    get_rows,
    get_rows_version,
    get_undo_steps,
):
    get_rows_version()
    constraint_table = get_rows()
    category_metadata = get_category_metadata()
    undo_steps = get_undo_steps()
    return category_metadata, constraint_table, undo_steps


@app.cell(column=0, hide_code=True)
def choose_table_view(choices, get_page_version, mo, remember):
    get_page_version()
    table_switch = mo.ui.switch(
        value=choices.get("show_table", False),
        label="Also show the constraints in a table",
        on_change=remember("show_table"),
    )
    return (table_switch,)


@app.cell(column=0, hide_code=True)
def read_constraints(
    ValidationError,
    constraint_table,
    dist,
    distribution,
    group_by,
    qt,
):
    constraints = {}
    constraint_rows = {}  # The number of the row that each constraint comes from
    problems = []
    for _i, _row in enumerate(constraint_table, start=1):
        _row = dict(_row)
        _category = (_row.pop("category", None) or None) if group_by else None
        _row = {k: v for k, v in _row.items() if v is not None and v != ""}
        if not _row and _category is None:
            continue  # A blank row that hasn't been filled in yet.
        # Mistakes like these can only be made in the table.
        _name = " ".join(
            str(v) for v in (_category, _row.get("quantile")) if v is not None
        )
        _name = (
            f"{_name} (row {_i} in the table)" if _name else f"Row {_i} in the table"
        )
        if group_by and _category is None:
            problems.append(f"{_name} needs a category.")
            continue
        try:
            _constraint = qt.QuantileConstraint(**_row)
        except ValidationError as err:
            problems += [
                f"{_name}: {'.'.join(map(str, e['loc']))} {e['msg'].removeprefix('Value error, ')}"
                for e in err.errors()
            ]
            continue
        constraints.setdefault(_category, []).append(_constraint)
        constraint_rows.setdefault(_category, []).append(_i - 1)

    results = dist.evaluate_quantile_constraints(distribution, constraints)
    return constraint_rows, constraints, problems, results


@app.cell(column=0, hide_code=True)
def chart_controls(choices, get_page_version, mo, remember):
    get_page_version()

    view_picker = mo.ui.radio(
        ["Histogram", "Cumulative"],
        value=choices.get("view", "Histogram"),
        inline=True,
        on_change=remember("view"),
    )
    log_switch = mo.ui.switch(
        value=choices.get("log_scale", False),
        label="Log scale",
        on_change=remember("log_scale"),
    )
    auto_bins_switch = mo.ui.switch(
        value=choices.get("auto_bins", True),
        label="Automatic bins",
        on_change=remember("auto_bins"),
    )
    bins_slider = mo.ui.slider(
        10,
        200,
        step=10,
        value=choices.get("bins", 80),
        label="Bins",
        show_value=True,
        on_change=remember("bins"),
    )
    charts_per_row_picker = mo.ui.radio(
        {str(n): n for n in range(1, 6)},
        value=str(choices.get("charts_per_row", 2)),
        label="Charts per row:",
        inline=True,
        on_change=remember("charts_per_row"),
    )
    return (
        auto_bins_switch,
        bins_slider,
        charts_per_row_picker,
        log_switch,
        view_picker,
    )


@app.cell(column=0, hide_code=True)
def choose_scope(choices, get_page_version, mo, remember):
    get_page_version()
    scope_picker = mo.ui.radio(
        {"Charts without any": False, "All charts shown": True},
        value=choices.get("scope", "Charts without any"),
        inline=True,
        label="Write constraints for:",
        on_change=lambda replace: remember("scope")(
            "All charts shown" if replace else "Charts without any"
        ),
    )
    settings_switch = mo.ui.switch(
        value=choices.get("agent_settings", True),
        label="Let agents choose the weights and row filter if they're blank",
        on_change=remember("agent_settings"),
    )
    return scope_picker, settings_switch


@app.cell(column=0, hide_code=True)
def choose_targets(
    category_filter,
    constraint_table,
    dist,
    distribution,
    group_by,
    qg,
    scope_picker,
):
    # The categories that the buttons below would write constraints for, and why there aren't any
    _shown = category_filter.value if group_by else [None]
    _constrained = qg.group_rows(constraint_table)
    _chosen = [c for c in _shown if scope_picker.value or c not in _constrained]
    targets = [
        c for c in _chosen if not dist.select_category(distribution, c).is_empty()
    ]
    if targets:
        no_targets_reason = None
    elif not _shown:
        no_targets_reason = "No charts are shown. Choose some categories first."
    elif _chosen:
        no_targets_reason = "The charts without any constraints have no data."
    else:
        no_targets_reason = (
            "Every chart already has constraints. To replace them, choose “All charts shown”. "
            "To add one, click a + beside a chart's bars."
        )
    return no_targets_reason, targets


@app.cell(column=0, hide_code=True)
def suggest_button(
    MANY_CHARTS,
    category_metadata,
    constraint_table,
    explain_disabled,
    get_undo_steps,
    make_undo_step,
    mo,
    no_targets_reason,
    qg,
    set_rows,
    suggest_rows,
    targets,
):
    def _suggest(_):
        others = qg.replace_rows(constraint_table, targets, [])
        rows = qg.replace_rows(constraint_table, targets, suggest_rows(targets))
        set_rows(
            rows,
            [*get_undo_steps(), make_undo_step(MANY_CHARTS)],
            category_metadata=qg.update_provenance(
                others, rows, category_metadata, "programmatic"
            ),
        )

    suggest_button = mo.ui.button(
        label="💡 Suggest",
        on_change=_suggest,
        disabled=not targets,
        full_width=True,
    )
    suggest_button_view = (
        mo.Html(
            "<div data-tooltip='Choose limits around the current quantiles. "
            f"This is quick and simple.'>{suggest_button}</div>"
        )
        if targets
        else explain_disabled(suggest_button, no_targets_reason)
    )
    return (suggest_button_view,)


@app.cell(column=0, hide_code=True)
def connect_agents(mo):
    # Keep track of which agents are connected. This part of marimo isn't a public API yet, so if it
    # changes, users can still copy a prompt.
    get_agents, set_agents = mo.state((), allow_self_loops=True)
    agent_messages = None
    try:
        from marimo import _agents as agent_messages

        agent_messages.subscribe_connections(set_agents)
        set_agents(agent_messages.list())
    except ImportError, AttributeError, RuntimeError:
        # It isn't available in a script, or the list isn't ready. Then we'll get it later.
        pass
    return agent_messages, get_agents


@app.cell(column=0, hide_code=True)
def choose_agent(choices, get_agents, get_page_version, mo, remember):
    get_page_version()
    _agents = {f"{agent.name} ({agent.id[:6]})": agent for agent in get_agents()}
    _last = choices.get("agent")
    agent_picker = mo.ui.dropdown(
        {label: agent.id for label, agent in _agents.items()},
        value=next(
            (label for label, agent in _agents.items() if agent.id == _last),
            next(iter(_agents), None),
        ),
        allow_select_none=not _agents,
        label="Agent",
        on_change=remember("agent"),
    )
    agent_names = {agent.id: agent.name for agent in _agents.values()}
    return agent_names, agent_picker


@app.cell(column=0, hide_code=True)
def make_request(
    NEW_TEST,
    PUDL_DBT_PATH,
    PudlPaths,
    column,
    constraint_table,
    group_by,
    mo,
    no_targets_reason,
    qg,
    row_condition,
    scope_picker,
    set_prompt,
    settings_switch,
    table,
    targets,
    test_name,
    uuid,
    weight_column,
):
    # Null lets the agent choose a setting, and false doesn't. Changing one would also affect any
    # constraints that it isn't replacing.
    _keeps_some = not set(qg.group_rows(constraint_table)) <= set(targets)
    _blank = None if settings_switch.value and not _keeps_some else False
    # Everything that an agent needs to know to write the constraints
    request = qg.QuantileTestRequest(
        table=table,
        column=column,
        group_by=group_by or False,
        weight_column=weight_column or _blank,
        row_condition=row_condition or _blank,
        categories=targets if group_by else None,
        test=None if test_name == NEW_TEST else test_name,
        replace=scope_picker.value,
        output="notebook",
        # Starts with a letter, because YAML would read one with only digits as a number.
        request_id=f"r{uuid.uuid4().hex[:7]}",
        notebook=str(mo.notebook_dir() / "dbt-distribution-ui.py"),
        checkout=str(PUDL_DBT_PATH.parent),
        parquet_path=str(PudlPaths().parquet_path()),
    )
    set_prompt("" if no_targets_reason else request.to_prompt())
    return (request,)


@app.cell(column=0, hide_code=True)
def track_requests(
    PUDL_DBT_PATH,
    draft_key,
    get_category_metadata,
    get_rows,
    qg,
    request,
    requests,
    set_requests_version,
):
    def remember_request(agent_name):
        """Remember what we asked for, and what the constraints were like at the time."""
        requests[request.request_id] = {
            "request": request,
            "key": draft_key,
            "agent": agent_name,
            "status": "sent",
            "rows": get_rows(),
            "category_metadata": get_category_metadata(),
            "skill_version": qg.get_skill_version(PUDL_DBT_PATH.parent),
        }
        set_requests_version(lambda version: version + 1)

    def update_request(request_id, **changes):
        """Change what we know about a request."""
        requests[request_id].update(changes)
        set_requests_version(lambda version: version + 1)

    return remember_request, update_request


@app.cell(column=0, hide_code=True)
def generate_button(
    agent_messages,
    agent_names,
    agent_picker,
    draft_key,
    explain_disabled,
    get_requests_version,
    mo,
    no_targets_reason,
    remember_request,
    request,
    requests,
):
    get_requests_version()
    _is_waiting = any(
        r["key"] == draft_key and r["status"] in ("sent", "working")
        for r in requests.values()
    )

    def _generate(_):
        agent_messages.send(
            request.to_prompt(), to=agent_picker.value, sender="quantile constraints"
        )
        remember_request(agent_names[agent_picker.value])

    if no_targets_reason:
        _reason = no_targets_reason
    elif _is_waiting:
        _reason = "An agent is already working on this test."
    elif not agent_names:
        _reason = (
            "No agent is connected to this notebook. Ask one to join it using the "
            "marimo-pair skill, or copy a prompt instead."
        )
    else:
        _reason = None
    generate_button = mo.ui.button(
        label="🤖 Generate",
        on_change=_generate,
        disabled=bool(_reason),
        full_width=True,
    )
    generate_button_view = (
        explain_disabled(generate_button, _reason)
        if _reason
        else mo.Html(
            "<div data-tooltip='Ask your agent to research the data, and to explain the "
            f"limits it chooses. This can take several minutes.'>{generate_button}</div>"
        )
    )
    return (generate_button_view,)


@app.cell(column=0, hide_code=True)
def remember_copied_prompt(copy_widget, remember_request, request, requests):
    # Copying a prompt is also a request, so that the notebook accepts what the agent sends.
    _copied = copy_widget.value["copied"]
    if _copied == request.to_prompt() and request.request_id not in requests:
        remember_request("your agent")


@app.cell(column=0, hide_code=True)
def receive_proposals(
    MANY_CHARTS,
    PUDL_DBT_PATH,
    describe_results,
    dist,
    draft_key,
    drafts,
    find_saved_test,
    get_category_metadata,
    get_failures,
    get_rows,
    get_undo_steps,
    list_edits,
    make_undo_step,
    qg,
    qr,
    qt,
    requests,
    set_page_version,
    set_rows,
    store_draft,
    update_request,
    yaml,
):
    # Agents call these functions. The generate-quantile-constraints skill explains how.
    def _find_request(request_id):
        if request_id not in requests:
            raise ValueError(f"There's no request {request_id}. Check the request_id.")
        if requests[request_id]["status"] == "cancelled":
            raise ValueError("The user cancelled this request, so stop working on it.")
        return requests[request_id]

    def start_request(request_id):
        """Tell the user that you've started working on a request."""
        _find_request(request_id)
        update_request(request_id, status="working")
        return "The user can see that you've started."

    def submit_proposal(contents, overwrite=False):
        """Show the user the constraints that you wrote. They can edit, save or undo them.

        Args:
            contents: The YAML of a QuantileTestProposal.
            overwrite: Replace changes that the user made while you were working. Ask
                them before using this.
        """
        proposal = qg.QuantileTestProposal.model_validate(yaml.safe_load(contents))
        sent = _find_request(proposal.request_id)
        request, key = sent["request"], sent["key"]
        old_rows, saved = get_rows(key), find_saved_test(key)
        draft = drafts.get(key, {})

        # Don't lose any changes that the user made in the meantime.
        before, now = qg.group_rows(sent["rows"]), qg.group_rows(old_rows)
        categories = request.categories if request.group_by else [None]
        changes = [
            f"the constraints on {category or 'the column'}"
            for category in categories
            if before.get(category) != now.get(category)
        ]
        old_settings = {
            "weight_column": draft.get(
                "weight_column", getattr(saved, "weight_column", None)
            ),
            "row_condition": draft.get(
                "row_condition", getattr(saved, "row_condition", None)
            ),
        }
        old_settings = {
            name: None if value in ("", "(none)") else value
            for name, value in old_settings.items()
        }
        changes += [
            f"the {name}"
            for name, value in old_settings.items()
            if value != (getattr(request, name) or None)
        ]
        if changes and not overwrite:
            raise ValueError(
                f"The user changed {', '.join(changes)} since they asked for this. Ask them "
                "whether to replace that. If so, submit this again with overwrite=True."
            )

        request = qg.choose_settings(old_rows, request, proposal)
        settings = {name: getattr(request, name) or None for name in old_settings}
        rows, metadata = qg.apply_proposal(
            old_rows,
            get_category_metadata(key),
            request,
            proposal,
            sent["skill_version"],
        )

        def make_test(constraints, **other):
            return qt.QuantileTest(
                table=request.table,
                column=request.column,
                group_by=request.group_by or None,
                constraints=constraints,
                **settings,
                **other,
            )

        new_constraints, _ = proposal.parse()
        warnings = []
        if new_constraints:
            mistakes, warnings = qr.check_new_test(
                make_test(new_constraints), PUDL_DBT_PATH
            )
            if mistakes:
                raise ValueError("\n".join(mistakes))

        undo_step = make_undo_step(MANY_CHARTS, key)
        if settings != old_settings:
            undo_step["settings"] = old_settings
            drafts.setdefault(key, {}).update(settings)
            set_page_version(lambda version: version + 1)
        undo_steps = [*get_undo_steps(key), undo_step]
        if proposal.description:
            drafts.setdefault(key, {})["description"] = proposal.description
            set_page_version(lambda version: version + 1)
        set_rows(rows, undo_steps, category_metadata=metadata, key=key)

        passes, outcome = True, "There are no constraints."
        failures = []
        constraints = {}
        if rows:
            for row in rows:
                limits = {k: v for k, v in row.items() if k != "category"}
                constraints.setdefault(row.get("category"), []).append(
                    qt.QuantileConstraint(**limits)
                )
            results = dist.check_quantile_test(make_test(constraints), PUDL_DBT_PATH)
            (passes, outcome), failures = (
                describe_results(results),
                get_failures(results),
            )
        if key != draft_key:  # The cells that usually do this only know about one test.
            name = draft.get("name") or getattr(saved, "name", None) or key[-1]
            list_edits(key, {"name": name, "passes": passes, "outcome": outcome})
            _description = drafts[key].get(
                "description", getattr(saved, "description", None)
            )
            test = constraints and make_test(
                constraints,
                name=name,
                description=_description or None,
                category_metadata={
                    c: metadata[c] for c in constraints if metadata.get(c) and c
                },
            )
            store_draft(key, test or None)
        update_request(
            proposal.request_id,
            status="done",
            proposal=proposal,
            warnings=warnings,
            chosen={
                name: value
                for name, value in settings.items()
                if value and value != old_settings[name]
            },
        )
        return " ".join(
            [
                "The user can see this now.",
                f"{outcome}.",
                ", ".join(failures),
                *warnings,
            ]
        )


@app.cell(column=0, hide_code=True)
def chart_legend(COLORS, html, mo):
    def make_legend(view, x_title, weight_column):
        """Explain the symbols that are used in all of the charts."""

        def key(drawing, text):
            return (
                "<div style='display:flex;align-items:center;gap:12px'>"
                "<svg width='48' height='22' style='flex:none' aria-hidden='true'>"
                f"{drawing}</svg><span>{text}</span></div>"
            )

        def bar(start, end):
            return (
                f"<rect x='{start}' y='6' width='{end - start}' height='10' "
                f"fill='{COLORS['allowed']}'/>"
            )

        def grip(x):
            return f"<rect x='{x - 3}' y='1' width='6' height='20' rx='3' fill='{COLORS['text']}'/>"

        weight = (
            f"weighted by <code>{html.escape(weight_column)}</code>"
            if weight_column
            else "with all records counted equally"
        )
        is_cumulative = view == "Cumulative"
        distribution = (
            f"<path d='M0 20H14L22 11L32 4H48' fill='none' stroke='{COLORS['data']}' "
            "stroke-width='2'/>"
            if is_cumulative
            else f"<path d='M1 21V14H12V6H24V2H34V12H47V21Z' fill='{COLORS['data']}' "
            f"fill-opacity='0.3' stroke='{COLORS['data']}' stroke-width='1.5'/>"
        )
        keys = [
            key(
                bar(0, 48) + f"<circle cx='24' cy='11' r='6' fill='{COLORS['pass']}' "
                f"stroke='{COLORS['background']}' stroke-width='1.5'/>",
                "Quantile that passes",
            ),
            key(
                bar(0, 28)
                + f"<path d='M35 7L43 15M43 7L35 15' stroke='{COLORS['fail']}' stroke-width='3'/>",
                "Quantile that fails",
            ),
            key(bar(0, 40) + grip(40), "Limit"),
            key(
                bar(0, 32)
                + f"<path d='M32 0L47 11L32 22Z' fill='{COLORS['allowed']}'/>",
                "No limit on this side",
            ),
            key(
                f"<path d='M24 4V18M17 11H31' stroke='{COLORS['data']}' stroke-width='2.5'/>",
                "Add a constraint",
            ),
        ]
        if not is_cumulative:  # The dots are on the curve in the cumulative view.
            keys.insert(
                4,
                key(
                    f"<path d='M18 0H30L24 8Z' fill='{COLORS['pass']}'/>"
                    f"<path d='M24 8V22' stroke='{COLORS['pass']}' stroke-width='2' "
                    "stroke-dasharray='2 4'/>",
                    "Quantile in the data",
                ),
            )
        return mo.Html(
            f"<div style='background:{COLORS['panel']};border-radius:8px;padding:12px 16px;"
            "font-size:14px;line-height:1.5'>"
            f"{key(distribution, f'Distribution of <code>{html.escape(x_title)}</code>, {weight}')}"
            "<div style='display:grid;gap:6px 16px;margin-top:6px;"
            "grid-template-columns:repeat(auto-fit,minmax(min(200px,100%),1fr))'>"
            f"{''.join(keys)}</div>"
            f"<div style='margin-top:10px;color:{COLORS['muted']}'>"
            "<b>Each chart has its own scales</b>, so compare their shapes, not "
            "their heights. “Off chart” is the share of the data that's beyond the edges. "
            "<b>Drag sideways across a chart to zoom in.</b>"
            "</div></div>"
        )

    return (make_legend,)


@app.cell(column=0, hide_code=True)
def show_status(
    COLORS,
    agent_names,
    agent_picker,
    copy_view,
    describe_results,
    generate_button_view,
    get_failures,
    html,
    mo,
    problems,
    results,
    row_condition,
    scope_picker,
    settings_switch,
    step_heading,
    suggest_button_view,
    weight_column,
):
    _hint = "The problems are listed in step 3." if problems else ""
    _failures = get_failures(results)
    if _failures:
        _symbol, _color, _text = "✗", COLORS["fail"], describe_results(results)[1]
    elif problems:
        _symbol, _color, _text = "✗", COLORS["fail"], "Some constraints aren't valid"
    elif len(results):
        _symbol, _color, _text = "✓", COLORS["pass"], describe_results(results)[1]
    else:
        _symbol, _color, _text = "", COLORS["muted"], "There are no constraints yet"
    mo.vstack(
        [
            step_heading(2, "Edit the constraints"),
            mo.Html(
                f"<div class='test-status' style='color:{_color}'>{_symbol} {_text}</div>"
                f"<div>{html.escape(', '.join(_failures) or _hint)}</div>"
            ),
            scope_picker,
            # There's nothing to choose if they aren't blank.
            *([] if weight_column and row_condition else [settings_switch]),
            mo.hstack([suggest_button_view, generate_button_view], widths="equal"),
            # There's nothing to choose if there's only one agent.
            *([agent_picker] if len(agent_names) > 1 else []),
            copy_view,
        ],
        gap=0.75,
    )


@app.cell(column=0, hide_code=True)
def show_request(
    MANY_CHARTS,
    draft_key,
    get_requests_version,
    html,
    mo,
    requests,
    undo_last,
    undo_steps,
    update_request,
):
    get_requests_version()
    _current = [
        (request_id, r)
        for request_id, r in requests.items()
        if r["key"] == draft_key and r["status"] not in ("cancelled", "dismissed")
    ]
    _items = []
    # Marimo forgets about buttons that aren't global variables.
    request_button = None
    if _current:
        _id, _request = _current[-1]
        _agent = html.escape(_request["agent"])
        _changes = {
            "sent": f"🤖 Waiting for {_agent} to start…",
            "working": f"🤖 {_agent[:1].upper()}{_agent[1:]} is working on this…",
            "done": f"🤖 {_agent[:1].upper()}{_agent[1:]} is done",
        }
        _body = f"<b>{_changes[_request['status']]}</b>"
        if _request["status"] == "done":
            _proposal = _request["proposal"]
            if _proposal.notes:
                _body += f"<p>{html.escape(_proposal.notes)}</p>"
            _labels = {"weight_column": "Weight by", "row_condition": "Only include"}
            for _name, _value in _request["chosen"].items():
                _body += f"<p>{_labels[_name]}: <code>{html.escape(_value)}</code></p>"
            for _warning in _request["warnings"]:
                _body += f"<p>⚠️ {html.escape(_warning)}</p>"
            if _proposal.removed:
                _removed = "".join(
                    f"<li>{html.escape(f'{category}: {reason}')}</li>"
                    for category, reason in _proposal.removed.items()
                )
                _body += f"<p>Removed the constraints on:</p><ul>{_removed}</ul>"
        elif _request["status"] == "sent":
            _body += (
                "<p>If nothing happens, check whether it's asking you something.</p>"
            )
        _is_done = _request["status"] == "done"
        request_button = mo.ui.button(
            label="Dismiss" if _is_done else "Cancel",
            on_change=lambda _: update_request(
                _id, status="dismissed" if _is_done else "cancelled"
            ),
        )
        _items.append(
            mo.Html(
                f"<div class='agent-request'><div>{_body}</div>{request_button}</div>"
            )
        )
    undo_button = mo.ui.button(label="↩ Undo the last change", on_change=undo_last)
    if undo_steps and undo_steps[-1]["category"] == MANY_CHARTS:
        _items.append(undo_button)
    mo.vstack(_items) if _items else None


@app.cell(column=0, hide_code=True)
def show_chart_options(
    auto_bins_switch,
    bins_slider,
    charts_per_row_picker,
    log_switch,
    make_legend,
    mo,
    view_picker,
    weight_column,
    x_title,
):
    _options = [view_picker, log_switch]
    if view_picker.value == "Histogram":
        _options += (
            [auto_bins_switch]
            if auto_bins_switch.value
            else [auto_bins_switch, bins_slider]
        )
    mo.vstack(
        [
            mo.Html(
                f"<div class='chart-options'>{''.join(f'{option}' for option in _options)}"
                "<div data-tooltip='There may be fewer if the window is narrow'>"
                f"{charts_per_row_picker}</div></div>"
            ),
            make_legend(view_picker.value, x_title, weight_column),
        ],
        gap=0.75,
    )


@app.cell(column=0, hide_code=True)
def explain_editing(mo):
    # This has its own cell because marimo closes it whenever the cell runs.
    mo.accordion(
        {
            "How to edit the charts": mo.md(
                """
                - **Change a limit:** drag the end of a bar, which snaps to round numbers. For an exact
                  value, click its number and type. Press Enter when you're done, or Escape to cancel.
                - **Remove a limit:** drag it off the edge of the chart, or delete its number.
                - **Add a limit:** drag an arrow inward, or click "no limit" and type.
                - **Change a quantile:** drag its dotted line, or the dot on its bar, to the value where
                  you want it, which snaps to round quantiles. For an exact quantile, click the number to
                  the left of its bar and type a new one like 0.99 or 99%.
                - **Add a constraint:** click the + beside the bars. It's there if a chart has no
                  constraint on its low, middle or high quantiles. For any other quantile, click
                  **+ Add a quantile** below the chart, and type which one.
                - **Remove a constraint:** click the trash can at the end of its bar.
                - **Explain a chart:** click **Add a description** below it. Say why the distribution
                  looks like that, or why the limits make sense, if it isn't obvious.
                - **Zoom in:** drag sideways across an empty part of a chart. To see everything again,
                  click **Reset zoom** above the chart, or double-click the chart.
                - **Change your mind:** press Escape while you're still dragging or typing. Afterwards,
                  use **Undo last change** above the chart.
                - **Use the keyboard:** click a limit or a dotted line, or select it with Tab.
                  Then move it with the arrow keys (ten times as far with Shift), or type a new number.
                  Press Delete to remove a limit. Enter presses the selected button. Ctrl+Z or ⌘Z undoes the last change.
                """
            ),
            "How constraints are generated": mo.md(
                """
                The **Generate** button asks a coding agent, like Claude Code, to follow the
                `generate-quantile-constraints` skill in `skills/`. It uses the table, column,
                weights and row filter that are chosen here. If the weights or row filter are
                blank, it can choose them, unless you turn that off.

                1. Connect an agent, by asking it to join this notebook with the `marimo-pair`
                   skill. If the button is still gray, use **Copy a prompt instead**.
                2. The agent looks at the data, chooses limits, and checks which errors they'd
                   catch. It explains anything unusual below each chart, and can decide that a
                   category shouldn't be tested.
                3. Its constraints appear in the charts, and you can edit, save or undo them.

                Below each chart, you can see where its constraints came from. That's saved
                in the test too, with the ID of the model. **Check what an agent writes**, especially
                if you're using a small model.
                """
            ),
            "How constraints are suggested": mo.md(
                """
                Suggestions are a starting point based on the current data. You get them from
                the **Suggest** button above, or from a **+** on a chart.

                1. Find quantiles 0.05, 0.5 and 0.95 of each category, using the weights and
                   row filter.
                2. Set limits below 0.05, on both sides of 0.5, and above 0.95. Each is at
                   least 10% of the distance between quantiles 0.05 and 0.95 away from the
                   current value.
                3. Round the limits outward, to tidy numbers.
                4. If no values are negative, but a minimum would be 0 or less, use about half
                   of the current value instead.

                **Suggestions always pass at first**, even if the data is wrong. They also
                don't consider how much the data changes from year to year, so check them
                against what you know, and widen them if necessary.
                """
            ),
        }
    )


@app.cell(column=0, hide_code=True)
def show_table(
    ROW_SCHEMA,
    get_rows,
    get_table_version,
    group_by,
    mo,
    pl,
    set_rows,
    table_switch,
):
    get_table_version()
    table_editor = (
        mo.ui.data_editor(
            pl.DataFrame(get_rows(), schema=ROW_SCHEMA).select(
                [name for name in ROW_SCHEMA if name != "category" or group_by]
            ),
            pagination=False,
            on_change=lambda df: set_rows(
                df.to_dicts(), update_table=False, source="manual"
            ),
        )
        if table_switch.value
        else None
    )
    # Display this in the same cell, because marimo deletes the data that it needs otherwise.
    mo.vstack(
        [
            table_switch,
            # editor.css makes this column wide enough for the table if it finds this.
            mo.Html("<span class='shows-table'></span>"),
            table_editor,
            mo.md(
                """
                Click a cell and type, like in a spreadsheet. Leave `min_value` or `max_value` empty
                (null) if there's no limit on that side. Add a row with **New row**. To delete one,
                click its number, then **Delete row**.
                """
            ),
        ]
    ) if table_switch.value else table_switch


@app.cell(column=0, hide_code=True)
def save_settings(
    column,
    draft_key,
    drafts,
    get_page_version,
    group_by,
    mo,
    remember_draft,
    saved_test,
    step_heading,
    table,
    weight_column,
):
    get_page_version()
    default_name = "__".join(
        filter(None, [table, column, group_by or weight_column, "quantiles"])
    )
    _draft = drafts.get(draft_key, {})
    name_box = mo.ui.text(
        value=_draft.get(
            "name", (saved_test.name if saved_test else None) or default_name
        ),
        full_width=True,
        label="Test name",
        on_change=remember_draft(draft_key, "name"),
    )
    _description = _draft.get(
        "description", saved_test.description if saved_test else None
    )
    description_box = mo.ui.text_area(
        value=_description or "",
        full_width=True,
        placeholder="Where do the limits come from? Are there any known problems?",
        on_change=remember_draft(draft_key, "description"),
    )
    severity_picker = mo.ui.dropdown(
        ["error", "warn"],
        value=_draft.get(
            "severity",
            ((saved_test.config if saved_test else None) or {}).get(
                "severity", "error"
            ),
        ),
        allow_select_none=False,
        label="If the test fails",
        on_change=remember_draft(draft_key, "severity"),
    )
    _section = mo.accordion(
        {
            "Description: why these constraints?": mo.Html(
                f"<div class='plain-text'>{description_box}</div>"
            )
        },
        expanded=bool(_description),  # Many tests don't have one.
    )
    # The page remembers whether the section is open, even if we switch to another test, unless it's
    # in a different kind of element.
    _tag = "section" if _description else "div"
    # If another cell showed these, marimo would show the section again whenever one of them changed.
    mo.vstack(
        [
            step_heading(3, "Save edits"),
            mo.Html(f"<div class='save-location'>in the tests of <b>{table}</b></div>"),
            name_box,
            mo.Html(f"<{_tag}>{_section}</{_tag}>"),
            severity_picker,
        ]
    )
    return default_name, description_box, name_box, severity_picker


@app.cell(column=0, hide_code=True)
def make_edited_test(
    PUDL_DBT_PATH,
    ValidationError,
    category_metadata,
    column,
    constraints,
    default_name,
    describe_results,
    description_box,
    draft_key,
    drafts,
    get_failures,
    group_by,
    list_edits,
    name_box,
    outcome_key,
    outcomes,
    problems,
    qg,
    qt,
    results,
    row_condition,
    saved_test,
    severity_picker,
    store_draft,
    table,
    weight_column,
):
    _config = dict(saved_test.config or {}) if saved_test else {}
    if severity_picker.value != _config.get("severity", "error"):
        _config["severity"] = severity_picker.value
    if _config.get("severity") == "error":
        del _config["severity"]

    if saved_test and category_metadata == qg.read_metadata(saved_test):
        # Don't reorganize metadata that hasn't changed.
        _metadata = {
            category: metadata
            for category, metadata in saved_test.category_metadata.items()
            if category in constraints and metadata != qt.CategoryMetadata()
        }
    else:
        _metadata, _config = qg.write_metadata(
            category_metadata, list(constraints), _config
        )

    schema_path, schema_text = qt.read_human_schema(table, PUDL_DBT_PATH)
    new_schema_text = schema_text
    save_problems = list(problems)
    edited_test = None
    # A new test isn't anything to save, or to warn about, until it has a constraint.
    is_empty = saved_test is None and not constraints
    if not save_problems and not is_empty:
        try:
            edited_test = qt.QuantileTest(
                table=table,
                column=column,
                name=name_box.value.strip() or None,
                description=description_box.value.strip() or None,
                config=_config or None,
                weight_column=weight_column,
                row_condition=row_condition,
                group_by=group_by,
                constraints=constraints,
                category_metadata=_metadata,
            )
            new_schema_text = qt.update_quantile_test_yaml(
                schema_text, edited_test, saved_test
            )
        except ValidationError as err:
            save_problems += [
                e["msg"].removeprefix("Value error, ") for e in err.errors()
            ]
        except (KeyError, ValueError) as err:
            save_problems.append(str(err.args[0]))
    has_changes = new_schema_text != schema_text
    # If there are problems, we can't tell what would change, but there are edits to discard.
    has_edits = draft_key in drafts and (has_changes or bool(save_problems))
    _passes, _outcome = describe_results(results)
    if save_problems:
        _passes, _outcome = False, "It has problems that need to be fixed."
    elif edited_test:
        outcomes[outcome_key(edited_test)] = _passes, _outcome
    failures = get_failures(results)
    list_edits(
        draft_key,
        {
            "name": name_box.value.strip() or default_name,
            "passes": _passes,
            "outcome": _outcome,
        }
        if has_edits
        else None,
    )
    if draft_key in drafts:
        store_draft(draft_key, edited_test, has_edits)
    return (
        edited_test,
        failures,
        has_changes,
        has_edits,
        new_schema_text,
        save_problems,
        schema_path,
        schema_text,
    )


@app.cell(column=0, hide_code=True)
def reset_button(
    draft_key,
    explain_disabled,
    forget_edits,
    has_edits,
    mo,
    set_page_version,
    set_rows_version,
    set_table_version,
    store_draft,
):
    def _reset(_):
        forget_edits(draft_key)
        store_draft(draft_key, None, has_edits=False)
        set_page_version(lambda version: version + 1)
        set_rows_version(lambda version: version + 1)
        set_table_version(lambda version: version + 1)

    reset_button = mo.ui.button(
        kind="danger" if has_edits else "neutral",
        label="🔥 Discard edits",
        on_change=_reset,
        full_width=True,
        disabled=not has_edits,
    )
    reset_button_view = explain_disabled(
        reset_button, None if has_edits else "There are no edits to discard."
    )
    return (reset_button_view,)


@app.cell(column=0, hide_code=True)
def save_button(
    explain_disabled,
    failures,
    has_changes,
    mo,
    save_problems,
    set_is_saving,
    set_is_warning,
):
    _can_save = has_changes and not save_problems
    save_button = mo.ui.button(
        kind="success" if _can_save else "neutral",
        label="🌱 Save edits",
        on_change=lambda _: (set_is_warning if failures else set_is_saving)(True),
        full_width=True,
        disabled=not _can_save,
    )
    if _can_save:
        _reason = None
    elif save_problems:
        _reason = "This can't be saved until the problems listed above are fixed."
    else:
        _reason = "There are no changes to save."
    save_button_view = explain_disabled(save_button, _reason)
    return (save_button_view,)


@app.cell(column=0, hide_code=True)
def save_test(
    PUDL_DBT_PATH,
    draft_key,
    edited_test,
    forget_edits,
    get_is_saving,
    new_schema_text,
    schema_path,
    set_is_saving,
    set_location,
    set_message,
    set_version,
    store_draft,
):
    # The save button sets this, or the warning if some constraints fail.
    if get_is_saving():
        set_is_saving(False)  # First, so that it isn't tried again if this fails.
        # This import takes a while, because it loads all of our Dagster definitions.
        from pudl.scripts.dbt_helper import update_table_schema

        schema_path.parent.mkdir(parents=True, exist_ok=True)
        schema_path.write_text(new_schema_text)
        update_table_schema(schema_path.parent.name, PUDL_DBT_PATH)
        forget_edits(draft_key)
        store_draft(draft_key, None, has_edits=False)
        set_location(
            {
                "table": edited_test.table,
                "column": edited_test.column,
                "group_by": edited_test.group_by,
                "test": edited_test.name,
            }
        )
        set_message(
            f"Saved **{edited_test.name}** and regenerated `schema.yml`. Check it with:\n\n"
            f"```\npixi run dbt_helper validate --select {edited_test.name}\n```"
        )
        set_version(lambda version: version + 1)


@app.cell(column=0, hide_code=True)
def show_save(
    COLORS,
    difflib,
    get_message,
    has_changes,
    has_edits,
    html,
    mo,
    new_schema_text,
    reset_button_view,
    results,
    save_button_view,
    save_problems,
    schema_text,
):
    def _show_diff(old, new):
        """Show only the lines that would change, with a little context, in color."""
        colors = {"+": COLORS["pass"], "-": COLORS["fail"], "@": COLORS["muted"]}
        lines = list(
            difflib.unified_diff(old.splitlines(), new.splitlines(), lineterm="", n=2)
        )[2:]
        body = "\n".join(
            f"<span style='color:{colors.get(line[:1], COLORS['text'])}'>{html.escape(line)}</span>"
            for line in lines
        )
        return mo.Html(
            "<pre style='max-height:360px;overflow:auto;padding:12px;border-radius:6px;"
            f"font-size:12px;line-height:1.45;background:{COLORS['panel']}'>{body}</pre>"
        )

    _failing = int((~results["passes"]).sum())
    if save_problems:
        _status = [
            mo.callout(mo.md("\n".join(f"- {p}" for p in save_problems)), kind="warn")
        ]
    elif has_changes:
        _status = [_show_diff(schema_text, new_schema_text)]
        if _failing:
            _status.insert(
                0,
                mo.md(
                    f"⚠️ {_failing} of these constraints would fail with the current data."
                ),
            )
    else:
        _status = [mo.md("This test has no unsaved edits.")]
    _message = (
        [mo.callout(mo.md(get_message()), kind="success")]
        if get_message() and not has_edits
        else []
    )
    mo.vstack(
        [
            *_status,
            mo.hstack([reset_button_view, save_button_view], widths="equal").style(
                white_space="nowrap"
            ),
            *_message,
        ]
    )


@app.cell(column=0, hide_code=True)
def check_tests(describe_results, duckdb):
    def get_failures(results):
        """Name the constraints that fail."""
        return [
            f"{row['category'] or ''} {row['quantile']:g}".strip()
            for row in results.iter_rows(named=True)
            if not row["passes"]
        ]

    def outcome_key(test):
        """Identify everything about a test that affects whether it passes."""
        return test.model_dump_json(exclude={"name", "description", "config"})

    def check_test(dist, test, dbt_root):
        """Read the data for a test that isn't being shown, and see whether it passes."""
        try:
            return describe_results(dist.check_quantile_test(test, dbt_root))
        except (duckdb.Error, FileNotFoundError) as err:
            return False, f"It couldn't be checked: {err}"

    return check_test, get_failures, outcome_key


@app.cell(column=0, hide_code=True)
def find_uncommitted(
    PUDL_DBT_PATH,
    ValidationError,
    get_version,
    mo,
    qt,
    window_focus,
    yaml,
):
    get_version()
    window_focus
    uncommitted_tests, uncommitted_error = [], None
    try:
        uncommitted_tests = qt.find_uncommitted_quantile_tests(PUDL_DBT_PATH)
    except (ValidationError, yaml.YAMLError) as err:
        # Somebody might be in the middle of editing a file, or merging it.
        uncommitted_error = str(err)
    get_check_version, set_check_version = mo.state(0, allow_self_loops=True)
    return (
        get_check_version,
        set_check_version,
        uncommitted_error,
        uncommitted_tests,
    )


@app.cell(column=0, hide_code=True)
def check_uncommitted(
    PUDL_DBT_PATH,
    check_test,
    dist,
    get_check_version,
    outcome_key,
    outcomes,
    set_check_version,
    uncommitted_tests,
):
    # Reading the data can be slow, so check one test at a time, and let everything else run in
    # between. The first time that this runs, don't check any, so that the charts appear first.
    _unchecked = [t for t in uncommitted_tests if outcome_key(t) not in outcomes]
    if _unchecked:
        if get_check_version() > 0:
            outcomes[outcome_key(_unchecked[0])] = check_test(
                dist, _unchecked[0], PUDL_DBT_PATH
            )
        set_check_version(lambda version: version + 1)


@app.cell(column=0, hide_code=True)
def show_edited_tests(
    COLORS,
    draft_key,
    drafts,
    get_check_version,
    get_edits_version,
    go_to,
    html,
    mo,
    outcome_key,
    outcomes,
    qt,
    tests_by_table,
    uncommitted_error,
    uncommitted_tests,
):
    get_edits_version()
    get_check_version()

    def _find_name(test):
        """Get what `locate_test` calls a test, which might not have a name."""
        tests = qt.name_quantile_tests(tests_by_table.get(test.table, []))
        return next(
            (name for name, other in tests.items() if other == test),
            test.name or "Unnamed test",
        )

    # Each item is the test's location, its name, whether it passes, and why.
    _unsaved = [
        (key, *(draft["unsaved"][k] for k in ("name", "passes", "outcome")))
        for key, draft in drafts.items()
        if draft.get("unsaved")
    ]
    _uncommitted = [
        (
            (test.table, test.column, test.group_by, _find_name(test)),
            _find_name(test),
            *outcomes.get(outcome_key(test), (None, "This is still being checked.")),
        )
        for test in uncommitted_tests
    ]

    def _make_link(key, name):
        location = dict(zip(("table", "column", "group_by", "test"), key))
        # Let long names wrap between their parts. Markdown could change the underscores.
        label = html.escape(name).replace("__", "&#95;&#95;<wbr>")
        return mo.ui.button(label=label, on_change=lambda _: go_to(location))

    edited_test_links = mo.ui.array(
        [_make_link(key, name) for key, name, *_ in _unsaved + _uncommitted]
    )
    _links = iter(edited_test_links)

    def _make_list(title, hint, kind, items):
        symbols = {True: ("✓", "pass"), False: ("✗", "fail"), None: ("…", "muted")}
        rows = "".join(
            f"<li{' class=current' if key == draft_key else ''}>"
            f"<span data-tooltip='{html.escape(outcome, quote=True)}' role='img' "
            f"aria-label='{html.escape(outcome, quote=True)}' "
            f"style='color:{COLORS[symbols[passes][1]]}'>{symbols[passes][0]}</span>"
            f"<div>{next(_links)}</div></li>"
            for key, _, passes, outcome in items
        )
        return (
            f"<section class='edited-tests {kind}'><h4>{title}</h4><p>{hint}</p>"
            f"<ul>{rows}</ul></section>"
        )

    _lists = []
    if _unsaved:
        _all_pass = all(passes for _, _, passes, _ in _unsaved)
        _lists.append(
            _make_list(
                "Unsaved",
                "These edits are only on this computer until you save them.",
                "unsaved" if _all_pass else "failing",
                _unsaved,
            )
        )
    if _uncommitted:
        # Tests that are still being checked don't count as failing.
        _none_fail = all(passes is not False for _, _, passes, _ in _uncommitted)
        _lists.append(
            _make_list(
                "Uncommitted",
                "These are saved, but haven't been committed in git.",
                "uncommitted" if _none_fail else "broken",
                _uncommitted,
            )
        )
    if uncommitted_error:
        _lists.append(
            "<section class='edited-tests broken'><h4>Uncommitted</h4>"
            "<p>A schema file can't be read, so these can't be listed:</p>"
            f"<pre>{html.escape(uncommitted_error)}</pre></section>"
        )
    mo.Html("".join(_lists)) if _lists else None


@app.cell(column=1, hide_code=True)
def prepare_chart(
    category_metadata,
    code_names,
    constraint_rows,
    dist,
    distribution,
    draft_key,
    get_explorer_link,
    group_by,
    mo,
    np,
    pl,
    qg,
    qt,
    results,
    suggest_missing_rows,
    undo_steps,
    zooms,
):
    def prepare_chart(category, view, log_scale, n_bins):
        """Get everything that's needed to draw one category's distribution and constraints.

        Choose bins that suit the data if n_bins is None.
        """
        data = dist.select_category(distribution, category)
        category_results = results.filter(
            pl.col("category").eq_missing(pl.lit(category))
        )
        cumulative = view == "Cumulative"
        # The cumulative view needs extra space for labels beside the curve.
        low, high = dist.get_x_range(
            data, category_results, log_scale, 0.18 if cumulative else 0.06
        )
        zoom = zooms.get((*draft_key, category))
        if zoom and log_scale:  # Zero and negative values aren't on a log scale.
            zoom = [zoom[0] if zoom[0] > 0 else low, zoom[1]]
        is_zoomed = bool(zoom) and zoom[0] < zoom[1]
        if is_zoomed:
            low, high = zoom

        x = y = np.array([])
        if cumulative and not data.is_empty():
            x = data["value"].to_numpy()
            y = data["cumulative_weight"].to_numpy() / data["weight"].sum()
            # Only send what's on the chart, and the points on both sides of it.
            start, end = np.searchsorted(x, [low, high])
            x, y = x[max(start - 1, 0) : end + 1], y[max(start - 1, 0) : end + 1]
            if len(x) > 1000:  # More points than this can't be distinguished.
                keep = np.unique(np.searchsorted(y, np.linspace(y[0], y[-1], 1000)))
                keep = keep[keep < len(x)]
                x, y = x[keep], y[keep]
        elif not data.is_empty():
            # There's one more edge than there are bins.
            if n_bins is None:
                x = dist.histogram_bin_edges(data, low, high, log_scale)
            else:
                x = (np.geomspace if log_scale else np.linspace)(low, high, n_bins + 1)
            y = dist.weighted_histogram(data, x)

        beyond = data.filter(~pl.col("value").is_between(low, high))["weight"].sum()
        rows = [
            {
                "id": row_number,
                "quantile": result["quantile"],
                "value": result["quantile_value"],
                "min": result["min_value"],
                "max": result["max_value"],
            }
            for row_number, result in zip(
                constraint_rows.get(category, []),
                category_results.iter_rows(named=True),
            )
        ]
        missing = [
            {
                "quantile": row["quantile"],
                "value": dist.distribution_quantile(data, row["quantile"]),
                "min": row.get("min_value"),
                "max": row.get("max_value"),
            }
            for row in suggest_missing_rows(category, rows)
        ]
        _metadata = category_metadata.get(category, qt.CategoryMetadata())
        return {
            # If this stays the same, the page updates the chart instead of making a new one.
            "key": repr((draft_key, group_by, category, view, log_scale)),
            "category": category,
            "title": category or "All records",
            **code_names.get(category, {}),  # A label and description
            "records": int(data["records"].sum()),
            "off_chart": float(beyond / data["weight"].sum()) if beyond else 0,
            "is_zoomed": is_zoomed,
            "low": float(low),
            "high": float(high),
            "x": np.asarray(x, dtype=float).tolist(),
            "y": np.asarray(y, dtype=float).tolist(),
            # So that the page can show quantiles 0.001 to 0.999 right away while one is dragged
            "quantile_values": dist.distribution_quantiles(
                data, np.arange(1, 1000) / 1000
            ),
            "rows": sorted(rows, key=lambda row: row["quantile"]),
            "missing": missing,  # Suggestions that can be added with one click
            # If there are no categories, the whole test has a description instead.
            "can_explain": category is not None,
            "explanation": _metadata.description,
            "provenance": qg.describe_provenance(_metadata.provenance)
            or "There's no record of how these were made",
            # The other notebook only shows distributions that have constraints.
            "explore_url": get_explorer_link(
                *draft_key,
                category,
                mode="edit" if mo.app_meta().mode == "edit" else "run",
            )
            if rows
            else None,
            # Only the last chart that was changed shows a button to undo that.
            "can_undo": bool(undo_steps) and undo_steps[-1]["category"] == category,
        }

    return (prepare_chart,)


@app.cell(column=1, hide_code=True, expand_output=True)
def show_charts(charts_view):
    charts_view


@app.cell(column=1, hide_code=True)
def update_charts(
    COLORS,
    auto_bins_switch,
    bins_slider,
    category_filter,
    chart_widget,
    charts_per_row_picker,
    constraints,
    get_page_version,
    get_zoom_version,
    group_by,
    log_switch,
    prepare_chart,
    view_picker,
    x_title,
):
    get_page_version()  # Send the data again if the page is reloaded.
    get_zoom_version()
    _shown = list(category_filter.value) if group_by else [None]
    # Always show categories that are being tested, so that failures can't be hidden.
    _shown += [category for category in constraints if category not in _shown]
    chart_widget.widget.chart_data = {
        "applied": chart_widget.widget.n_applied,
        "version": get_page_version(),
        "view": view_picker.value,
        "log": log_switch.value,
        "charts_per_row": charts_per_row_picker.value,
        "x_title": x_title,
        "colors": COLORS,
        "charts": [
            prepare_chart(
                category,
                view_picker.value,
                log_switch.value,
                None if auto_bins_switch.value else bins_slider.value,
            )
            for category in _shown
        ],
    }


@app.cell(column=1, hide_code=True)
def apply_chart_edits(
    chart_widget,
    draft_key,
    drafts,
    get_category_metadata,
    get_rows,
    get_undo_steps,
    qg,
    qt,
    set_rows,
    set_zoom_version,
    suggest_row,
    zooms,
):
    _edits = [
        edit
        for edit in chart_widget.value["edits"]
        if edit["n"] > chart_widget.widget.n_applied
    ]
    if _edits:
        _rows, _undo_steps = get_rows(), get_undo_steps()
        _metadata = get_category_metadata()
        for _edit in _edits:
            if _edit["action"] == "zoom":  # This isn't a change to the test.
                zooms[(*draft_key, _edit["category"])] = _edit["range"]
            elif _edit["action"] == "undo":
                if _undo_steps:
                    _step = _undo_steps.pop()
                    _rows, _metadata = _step["rows"], _step["category_metadata"]
            else:
                _category = _edit["category"]
                _undo_steps.append(
                    {
                        "category": _category,
                        "rows": _rows,
                        "category_metadata": _metadata,
                        "description": drafts.get(draft_key, {}).get("description"),
                    }
                )
                if _edit["action"] == "describe":
                    _old = _metadata.get(_category, qt.CategoryMetadata())
                    _new = qt.CategoryMetadata(
                        description=_edit["description"], provenance=_old.provenance
                    )
                    _metadata = {**_metadata, _category: _new}
                    continue
                if _edit["action"] == "add" and not _edit["changes"]:
                    # The user only chose a quantile, so choose limits that suit it.
                    _suggestion = suggest_row(_edit["category"], _edit["quantile"])
                    _limits = {
                        name: _suggestion.get(name)
                        for name in ("min_value", "max_value")
                    }
                    _edit = {**_edit, "changes": _limits}
                _old_rows, _rows = _rows, qt.edit_constraint_rows(_rows, _edit)
                # New constraints always start as suggestions, even if they're changed later.
                _metadata = qg.update_provenance(
                    _old_rows, _rows, _metadata, "programmatic"
                )
        chart_widget.widget.n_applied = _edits[-1]["n"]
        if all(edit["action"] == "zoom" for edit in _edits):
            set_zoom_version(lambda version: version + 1)
        else:
            set_rows(_rows, _undo_steps, category_metadata=_metadata)


if __name__ == "__main__":
    app.run()
