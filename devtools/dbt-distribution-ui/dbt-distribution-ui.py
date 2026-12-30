# /// script
# [tool.marimo.display]
# theme = "dark"
# ///

import marimo

__generated_with = "0.26.1"
app = marimo.App(
    width="columns",
    app_title="dbt quantile constraints",
    css_file="one-dark.css",
)


@app.cell(column=0, hide_code=True)
def imports():
    import difflib
    import html

    import duckdb
    import marimo as mo
    import numpy as np
    import polars as pl
    from pydantic import ValidationError

    return ValidationError, difflib, duckdb, html, mo, np, pl


@app.cell(column=0, hide_code=True)
def import_pudl():
    # These are separate from the other imports, because marimo runs this cell again when our code
    # changes.
    from pudl import PUDL_DBT_PATH
    from pudl.metadata.codes import CODE_METADATA
    from pudl.metadata.fields import FIELD_METADATA, FIELD_METADATA_BY_RESOURCE
    from pudl.metadata.resources import FOREIGN_KEYS
    from pudl.validate import quality as pv
    from pudl.workspace.setup import PudlPaths

    return (
        CODE_METADATA,
        FIELD_METADATA,
        FIELD_METADATA_BY_RESOURCE,
        FOREIGN_KEYS,
        PUDL_DBT_PATH,
        PudlPaths,
        pv,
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
def step_headings(mo):
    def step_heading(number, text):
        """Make a heading for one step of the work. See one-dark.css for its style."""
        return mo.md(f'<h2 class="step"><span>{number}</span> {text}</h2>')

    return (step_heading,)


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
    # The default is an example that has many categories.
    DEFAULT_CHOICES = {
        "table": "out_eia923__fuel_receipts_costs",
        "column": "fuel_mmbtu_per_unit",
    }
    choices = dict(DEFAULT_CHOICES)
    drafts = {}  # Unsaved changes to each test.

    get_version, set_version = mo.state(0)  # Changes when a test is saved.
    get_rows_version, set_rows_version = mo.state(0)  # Changes when a constraint does.
    get_table_version, set_table_version = mo.state(
        0
    )  # Changes to make the table again.
    get_page_version, set_page_version = mo.state(
        0
    )  # Changes to make all controls again.
    get_message, set_message = mo.state(None)  # The outcome of the last save.

    def remember(name):
        """Get a function that remembers the value of a control."""
        return lambda value: choices.update({name: value})

    def remember_draft(key, name):
        """Get a function that remembers an unsaved change to a test."""
        return lambda value: drafts.setdefault(key, {}).update({name: value})

    return (
        DEFAULT_CHOICES,
        choices,
        drafts,
        get_message,
        get_page_version,
        get_rows_version,
        get_table_version,
        get_version,
        remember,
        remember_draft,
        set_message,
        set_page_version,
        set_rows_version,
        set_table_version,
        set_version,
    )


@app.cell(column=0, hide_code=True)
def make_widgets():
    # Import what the widgets need here, instead of using the imports above. When a cell that only has
    # imports runs again, marimo disconnects all widgets that depend on it, but doesn't make them
    # again. The next time the page is loaded, it says "Model not found for key".
    import anywidget as _anywidget
    import marimo as _mo
    import traitlets as _traitlets

    class PageLoad(_anywidget.AnyWidget):
        """Report when a browser opens the page.

        When a page is reloaded, marimo shows the first value of each control, even though
        Python still has the current value. Making the controls again fixes this.
        """

        _esm = """
        function render({ model }) {
          if (window.quantilePageLoaded) return;
          window.quantilePageLoaded = true;
          model.set("page", crypto.randomUUID());
          model.save_changes();
        }
        export default { render };
        """
        page = _traitlets.Unicode("").tag(sync=True)
        n_loads = 0

    class QuantileCharts(_anywidget.AnyWidget):
        """Charts with limits that can be dragged. See quantile-charts.js for how it works."""

        _esm = _mo.notebook_dir() / "quantile-charts.js"
        _css = _mo.notebook_dir() / "quantile-charts.css"
        chart_data = _traitlets.Dict().tag(sync=True)
        edits = _traitlets.List().tag(sync=True)
        n_applied = 0  # The number of the last edit that has been applied

        def clear(self):
            self.chart_data = {
                **self.chart_data,
                "applied": self.n_applied,
                "charts": [],
            }

    page_load = _mo.ui.anywidget(PageLoad())
    # Another cell fills this, so that dragging a limit updates the charts instead of replacing them.
    chart_widget = _mo.ui.anywidget(QuantileCharts())
    # The cell that shows the charts uses this, so that it doesn't run again after every edit.
    charts_view = _mo.Html(chart_widget.text)
    page_load
    return chart_widget, charts_view, page_load


@app.cell(column=0, hide_code=True)
def refresh_controls(
    DEFAULT_CHOICES,
    choices,
    drafts,
    page_load,
    set_page_version,
):
    # Run this cell whenever the page is loaded. The controls are already right the first time, unless
    # this notebook's code has been changed since then.
    if page_load.value["page"]:
        page_load.widget.n_loads += 1
    if page_load.widget.n_loads > 1 or choices != DEFAULT_CHOICES or drafts:
        set_page_version(lambda version: version + 1)


@app.cell(column=0, hide_code=True)
def load_tests(PUDL_DBT_PATH, get_version, pv):
    get_version()
    tests_by_table = {}
    for _tests in pv.load_quantile_tests(PUDL_DBT_PATH).values():
        for _test in _tests:
            tests_by_table.setdefault(_test.table, []).append(_test)
    return (tests_by_table,)


@app.cell(column=1, hide_code=True)
def choose_tables(choices, get_page_version, mo, remember):
    get_page_version()
    show_all_tables = mo.ui.switch(
        value=choices.get("all_tables", False),
        label="Include tables with no quantile tests",
        on_change=remember("all_tables"),
    )
    return (show_all_tables,)


@app.cell(column=1, hide_code=True)
def choose_table(
    PudlPaths,
    choices,
    mo,
    remember,
    show_all_tables,
    tests_by_table,
):
    _tables = set(tests_by_table)
    if show_all_tables.value:
        _tables |= {path.stem for path in PudlPaths().parquet_path().iterdir()}
    _options = {
        f"{table} ({len(tests_by_table[table])})"
        if table in tests_by_table
        else table: table
        for table in sorted(_tables, key=lambda name: name.lstrip("_"))
    }
    _labels = {table: label for label, table in _options.items()}
    table_picker = mo.ui.dropdown(
        _options,
        value=_labels.get(choices.get("table"), next(iter(_options))),
        allow_select_none=False,
        searchable=True,
        on_change=remember("table"),
    )
    return (table_picker,)


@app.cell(column=1, hide_code=True)
def read_schema(PUDL_DBT_PATH, duckdb, pv, table_picker):
    table = table_picker.value
    relation = pv.dbt_relation(table, PUDL_DBT_PATH)
    with duckdb.connect() as _con:
        _schema = _con.sql(f"DESCRIBE SELECT * FROM {relation}").fetchall()
    column_types = {row[0]: row[1] for row in _schema}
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
    return group_by_columns, numeric_columns, relation, table


@app.cell(column=1, hide_code=True)
def choose_column(
    choices,
    mo,
    numeric_columns,
    remember,
    table,
    tests_by_table,
):
    _counts = {
        name: sum(test.column == name for test in tests_by_table.get(table, []))
        for name in numeric_columns
    }
    _options = {
        f"{name} ({count})" if count else name: name
        for name, count in sorted(_counts.items(), key=lambda item: -item[1])
    } or {"no numeric columns": None}
    _labels = {name: label for label, name in _options.items()}
    column_picker = mo.ui.dropdown(
        _options,
        value=_labels.get(choices.get("column"), next(iter(_options))),
        allow_select_none=False,
        searchable=True,
        on_change=remember("column"),
    )
    return (column_picker,)


@app.cell(column=1, hide_code=True)
def choose_test(
    FIELD_METADATA,
    FIELD_METADATA_BY_RESOURCE,
    chart_widget,
    choices,
    column_picker,
    mo,
    remember,
    set_page_version,
    table,
    tests_by_table,
):
    column = column_picker.value
    if column is None:
        chart_widget.widget.clear()
    mo.stop(column is None)
    _field = FIELD_METADATA.get(column, {}) | FIELD_METADATA_BY_RESOURCE.get(
        table, {}
    ).get(column, {})
    _unit = _field.get("unit")
    x_title = f"{column} ({_unit})" if _unit else column
    NEW_TEST = "New test"
    _prefix = f"{table}__{column}__"
    _options = {
        (test.name or f"Unnamed test {i}").removeprefix(_prefix): test
        for i, test in enumerate(tests_by_table.get(table, []), start=1)
        if test.column == column
    }
    tests_by_label = {**_options, NEW_TEST: None}
    test_choice = f"test of {table}.{column}"  # Each column remembers its own.
    _chosen = choices.get(test_choice)
    if _chosen not in tests_by_label:
        _chosen = next(iter(tests_by_label))
    test_picker = mo.ui.radio(
        list(tests_by_label),
        value=_chosen,
        inline=True,
        label="**Test:**",
        on_change=remember(test_choice),
    )

    def _add_test(_):
        choices[test_choice] = NEW_TEST
        set_page_version(lambda version: version + 1)

    # Many columns have one test, so only ask which one to show if there's a choice.
    if not _options:
        test_picker_view = mo.md(
            "This column has no quantile tests yet. Saving adds one."
        )
    elif len(_options) == 1 and _chosen != NEW_TEST:
        test_picker_view = mo.ui.button(
            label="Add another test for this column", on_change=_add_test
        )
    else:
        test_picker_view = test_picker
    return (
        column,
        test_choice,
        test_picker,
        test_picker_view,
        tests_by_label,
        x_title,
    )


@app.cell(column=1, hide_code=True)
def show_pickers(
    column_picker,
    mo,
    show_all_tables,
    step_heading,
    table_picker,
):
    _no_columns = [
        mo.callout(
            "This table has no numeric columns. Choose another one.", kind="warn"
        ),
        show_all_tables,  # The next cell shows this, but it doesn't run without a column.
    ]
    mo.vstack(
        [
            step_heading(1, "Choose a test"),
            # one-dark.css makes these look like a title.
            mo.Html(
                f"""
                <div class="breadcrumbs">
                  <span data-tooltip="Table (number of quantile tests)">{table_picker}</span>
                  <span class="separator" aria-hidden="true">›</span>
                  <span data-tooltip="Column (number of quantile tests)">{column_picker}</span>
                </div>
                """
            ),
            *(_no_columns if column_picker.value is None else []),
        ],
        gap=0.5,
    )


@app.cell(column=1, hide_code=True)
def choose_settings(
    column,
    drafts,
    group_by_columns,
    mo,
    numeric_columns,
    remember_draft,
    table,
    test_picker,
    tests_by_label,
):
    # `saved_test` is the test as it's currently defined in the schema file.
    saved_test = tests_by_label[test_picker.value]
    draft_key = (table, column, test_picker.value)
    NO_COLUMN = "(none)"

    def _pick(name, options, label):
        current = getattr(saved_test, name) if saved_test else None
        current = drafts.get(draft_key, {}).get(name, current)
        return mo.ui.dropdown(
            [NO_COLUMN, *options],
            value=current if current in options else NO_COLUMN,
            allow_select_none=False,
            searchable=True,
            full_width=True,
            label=label,
            on_change=remember_draft(draft_key, name),
        )

    weight_picker = _pick(
        "weight_column",
        [name for name in numeric_columns if name != column],
        "Weight by",
    )
    category_picker = _pick("group_by", group_by_columns, "Group by")
    row_condition_box = mo.ui.text(
        value=drafts.get(draft_key, {}).get(
            "row_condition", (saved_test.row_condition or "") if saved_test else ""
        ),
        placeholder="e.g. report_date >= '2015-01-01'",
        full_width=True,
        label="Only include rows where (SQL)",
        on_change=remember_draft(draft_key, "row_condition"),
    )
    return (
        NO_COLUMN,
        category_picker,
        draft_key,
        row_condition_box,
        saved_test,
        weight_picker,
    )


@app.cell(column=1, hide_code=True)
def show_settings(
    category_picker,
    mo,
    row_condition_box,
    show_all_tables,
    test_picker_view,
    weight_picker,
):
    mo.vstack(
        [
            mo.hstack(
                [test_picker_view, show_all_tables], justify="start", gap=2, wrap=True
            ),
            mo.Html(
                f"<div class='test-settings'>{weight_picker}{category_picker}{row_condition_box}</div>"
            ),
        ],
        align="stretch",
        gap=0.75,
    )


@app.cell(column=1, hide_code=True)
def read_distribution(
    NO_COLUMN,
    category_picker,
    chart_widget,
    column,
    duckdb,
    mo,
    pl,
    pv,
    relation,
    row_condition_box,
    weight_picker,
):
    weight_column = None if weight_picker.value == NO_COLUMN else weight_picker.value
    group_by = None if category_picker.value == NO_COLUMN else category_picker.value
    row_condition = row_condition_box.value.strip() or None

    _error = None
    try:
        distribution = pv.weighted_distribution(
            relation, column, weight_column, group_by, row_condition
        )
    except duckdb.Error as err:
        _error = err
    if _error is not None:
        chart_widget.widget.clear()  # Otherwise it would keep showing the last data that worked.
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
    return (
        category_records,
        distribution,
        group_by,
        row_condition,
        weight_column,
    )


@app.cell(column=1, hide_code=True)
def suggest(distribution, np, pv):
    def suggest_rows(categories):
        """Get a starting point for new constraints, based on the current data.

        These always pass. Limits are beyond the current value by at least 10% of the distance
        between quantiles 0.05 and 0.95, so that small changes don't matter.
        """
        rows = []
        for category in categories:
            data = pv.select_category(distribution, category)
            if data.is_empty():
                continue
            low, mid, high = (
                pv.distribution_quantile(data, q) for q in (0.05, 0.5, 0.95)
            )
            margin = 0.1 * (high - low) or 0.1 * abs(mid) or 1
            step = 10.0 ** np.floor(np.log10(margin))

            def below(value):
                limit = np.floor((value - margin) / step) * step
                if limit <= 0 <= data["value"].min():
                    # No values are negative, so a limit of 0 or less wouldn't do anything.
                    return float(f"{value / 2:.1g}")
                return float(f"{limit:.10g}")

            def above(value):
                return float(f"{np.ceil((value + margin) / step) * step:.10g}")

            rows += [
                {"category": category, "quantile": 0.05, "min_value": below(low)},
                {
                    "category": category,
                    "quantile": 0.5,
                    "min_value": below(mid),
                    "max_value": above(mid),
                },
                {"category": category, "quantile": 0.95, "max_value": above(high)},
            ]
        return rows

    return (suggest_rows,)


@app.cell(column=1, hide_code=True)
def name_codes(CODE_METADATA, FOREIGN_KEYS, group_by, table):
    def get_code_names(table, column):
        """Get the label and description of each code, if a column refers to a table of codes."""
        for key in FOREIGN_KEYS.get(table, []):
            codes = CODE_METADATA.get(key["reference"]["resource"])
            if key["fields"] == [column] and codes:
                return {
                    str(row["code"]): {
                        # Some tables of codes only have descriptions.
                        "label": str(row.get("label", row["description"])).replace(
                            "_", " "
                        ),
                        "description": str(row["description"]),
                    }
                    for row in codes["df"].to_dict("records")
                }
        return {}

    code_names = get_code_names(table, group_by)
    return (code_names,)


@app.cell(column=1, hide_code=True)
def choose_categories(
    category_records,
    code_names,
    draft_key,
    drafts,
    group_by,
    mo,
    remember_draft,
    saved_test,
):
    def _label(category):
        name = f" · {code_names[category]['label']}" if category in code_names else ""
        return f"{category}{name} ({category_records.get(category, 0):,})"

    _same_column = saved_test is not None and saved_test.group_by == group_by
    _configured = list(saved_test.constraints) if _same_column else []
    category_labels = {
        _label(category): category
        for category in [
            *category_records,
            *(c for c in _configured if c not in category_records),
        ]
    }
    _draft_name = f"shown_{group_by}"
    _default = drafts.get(draft_key, {}).get(
        _draft_name, _configured or list(category_records)[:4]
    )
    category_filter = mo.ui.multiselect(
        category_labels,
        value=[
            label for label, category in category_labels.items() if category in _default
        ],
        full_width=True,
        label=f"Show these values of `{group_by}` (number of records)",
        on_change=remember_draft(draft_key, _draft_name),
    )
    mo.Html(f"<div class='test-settings'>{category_filter}</div>") if group_by else None
    return (category_filter,)


@app.cell(column=0, hide_code=True)
def store_constraints(
    category_filter,
    draft_key,
    drafts,
    group_by,
    pl,
    saved_test,
    set_rows_version,
    set_table_version,
    suggest_rows,
):
    # Unsaved constraints are kept in `drafts`. The charts and the table both read and change them
    # there. Each way of grouping a test has its own, so that changing the column doesn't leave any
    # constraints behind on categories that don't exist.
    ROW_SCHEMA = {
        "category": pl.String,
        "quantile": pl.Float64,
        "min_value": pl.Float64,
        "max_value": pl.Float64,
    }
    _rows_name = f"rows_{group_by}"
    _undo_name = f"undo_{group_by}"

    def get_rows():
        """Get the current constraints on each category."""
        draft = drafts.get(draft_key, {})
        if _rows_name in draft:
            return draft[_rows_name]
        if saved_test is not None and saved_test.group_by == group_by:
            return [
                {"category": category, **constraint.model_dump()}
                for category, constraints in saved_test.constraints.items()
                for constraint in constraints
            ]
        return suggest_rows(category_filter.value if group_by else [None])

    def get_undo_steps():
        """Get the previous versions of the rows, and which category's chart changed them."""
        return list(drafts.get(draft_key, {}).get(_undo_name, []))

    def set_rows(rows, undo_steps=(), update_table=True):
        """Change the constraints, and update everything that depends on them."""
        drafts.setdefault(draft_key, {}).update(
            {_rows_name: rows, _undo_name: list(undo_steps)}
        )
        set_rows_version(lambda version: version + 1)
        if update_table:
            set_table_version(lambda version: version + 1)

    return ROW_SCHEMA, get_rows, get_undo_steps, set_rows


@app.cell(column=0, hide_code=True)
def read_rows(get_rows, get_rows_version, get_undo_steps):
    get_rows_version()
    constraint_table = get_rows()
    undo_steps = get_undo_steps()
    return constraint_table, undo_steps


@app.cell(column=0, hide_code=True)
def read_constraints(
    ValidationError,
    constraint_table,
    distribution,
    group_by,
    pv,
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
            _constraint = pv.QuantileConstraint(**_row)
        except ValidationError as err:
            problems += [
                f"{_name}: {'.'.join(map(str, e['loc']))} {e['msg'].removeprefix('Value error, ')}"
                for e in err.errors()
            ]
            continue
        constraints.setdefault(_category, []).append(_constraint)
        constraint_rows.setdefault(_category, []).append(_i - 1)

    results = pv.evaluate_quantile_constraints(distribution, constraints)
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
def suggest_button(
    category_filter,
    constraint_table,
    explain_disabled,
    group_by,
    mo,
    set_rows,
    suggest_rows,
):
    _shown = category_filter.value if group_by else [None]
    _constrained = {
        row.get("category") or None
        for row in constraint_table
        if any(value not in (None, "") for value in row.values())
    }
    _unconstrained = [category for category in _shown if category not in _constrained]
    _suggestions = suggest_rows(_unconstrained)

    suggest_button = mo.ui.button(
        label="💡 Suggest constraints for charts without any",
        on_change=lambda _: set_rows([*constraint_table, *_suggestions]),
        disabled=not _suggestions,
    )
    if _suggestions:
        _reason = None
    elif not _shown:
        _reason = "No charts are shown. Choose some categories first."
    elif _unconstrained:
        _reason = (
            "The charts without any constraints have no data to base suggestions on."
        )
    else:
        _reason = "Every chart already has constraints. To add more, use the table."
    suggest_button_view = explain_disabled(suggest_button, _reason)
    return (suggest_button_view,)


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
            "their heights. “Off chart” is the share of the data that's beyond the edges."
            "</div></div>"
        )

    return (make_legend,)


@app.cell(column=0, hide_code=True)
def show_status(
    COLORS,
    html,
    mo,
    pl,
    problems,
    results,
    step_heading,
    suggest_button_view,
):
    _hint = "The problems are listed in step 3." if problems else ""
    _failures = [
        f"{row['category'] or ''} {row['quantile']:g}".strip()
        for row in results.filter(~pl.col("passes")).iter_rows(named=True)
    ]
    if _failures:
        _verb = "fails" if len(_failures) == 1 else "fail"
        _symbol, _color = "✗", COLORS["fail"]
        _text = f"{len(_failures)} of {len(results)} constraints {_verb}"
    elif problems:
        _symbol, _color, _text = "✗", COLORS["fail"], "Some constraints aren't valid"
    elif len(results):
        _symbol, _color = "✓", COLORS["pass"]
        _text = (
            "The constraint passes"
            if len(results) == 1
            else f"All {len(results)} constraints pass"
        )
    else:
        _symbol, _color, _text = "", COLORS["muted"], "There are no constraints yet"
    mo.vstack(
        [
            step_heading(2, "Edit the constraints"),
            mo.Html(
                f"<div class='test-status' style='color:{_color}'><span>{_symbol}</span> {_text}</div>"
                f"<div>{html.escape(', '.join(_failures) or _hint)}</div>"
            ),
            suggest_button_view,
        ],
        gap=0.75,
    )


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
                  value, use the table.
                - **Remove a limit:** drag it off the edge of the chart.
                - **Add a limit:** drag an arrow inward.
                - **Change a quantile:** drag its dotted line, or the dot on its bar, to the value where
                  you want it, which snaps to round quantiles.
                - **Change your mind:** press Escape while you're still dragging. Afterwards,
                  use **Undo last change** above the chart.
                - **Use the keyboard:** click a limit or a dotted line, or select it with Tab.
                  Then move it with the arrow keys (ten times as far with Shift).
                  Press Delete to remove a limit. Ctrl+Z or ⌘Z undoes the last change.
                """
            ),
            "How constraints are suggested": mo.md(
                """
                Suggestions are a starting point based on the current data. You get them from
                the **Suggest constraints** button above, and when you start a new test or choose
                a new column to **Group by**.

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
):
    get_table_version()
    table_editor = mo.ui.data_editor(
        pl.DataFrame(get_rows(), schema=ROW_SCHEMA).select(
            [name for name in ROW_SCHEMA if name != "category" or group_by]
        ),
        pagination=False,
        on_change=lambda df: set_rows(df.to_dicts(), update_table=False),
    )
    # Display this in the same cell, because marimo deletes the data that it needs otherwise.
    mo.vstack(
        [
            # one-dark.css makes this column wide enough for the table if it finds this.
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
    )


@app.cell(column=0, hide_code=True)
def save_settings(
    column,
    draft_key,
    drafts,
    group_by,
    mo,
    remember_draft,
    saved_test,
    step_heading,
    table,
    weight_column,
):
    _default_name = "__".join(
        filter(None, [table, column, group_by or weight_column, "quantiles"])
    )
    _draft = drafts.get(draft_key, {})
    name_box = mo.ui.text(
        value=_draft.get(
            "name", (saved_test.name if saved_test else None) or _default_name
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
        label="If it fails",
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
            step_heading(3, "Save"),
            name_box,
            mo.Html(f"<{_tag}>{_section}</{_tag}>"),
            severity_picker,
        ]
    )
    return description_box, name_box, severity_picker


@app.cell(column=0, hide_code=True)
def make_edited_test(
    PUDL_DBT_PATH,
    ValidationError,
    column,
    constraints,
    description_box,
    group_by,
    name_box,
    problems,
    pv,
    row_condition,
    saved_test,
    severity_picker,
    table,
    weight_column,
):
    _config = dict(saved_test.config or {}) if saved_test else {}
    if severity_picker.value != _config.get("severity", "error"):
        _config["severity"] = severity_picker.value
    if _config.get("severity") == "error":
        del _config["severity"]

    schema_path, schema_text = pv.read_human_schema(table, PUDL_DBT_PATH)
    new_schema_text = schema_text
    save_problems = list(problems)
    _metadata = (
        saved_test.category_metadata
        if saved_test and saved_test.group_by == group_by
        else {}
    )
    if not save_problems:
        try:
            edited_test = pv.QuantileTest(
                table=table,
                column=column,
                name=name_box.value.strip() or None,
                description=description_box.value.strip() or None,
                config=_config or None,
                weight_column=weight_column,
                row_condition=row_condition,
                group_by=group_by,
                constraints=constraints,
                category_metadata={
                    k: v for k, v in _metadata.items() if k in constraints
                },
            )
            new_schema_text = pv.update_quantile_test_yaml(
                schema_text, edited_test, saved_test
            )
        except ValidationError as err:
            save_problems += [
                e["msg"].removeprefix("Value error, ") for e in err.errors()
            ]
        except (KeyError, ValueError) as err:
            save_problems.append(str(err.args[0]))
    has_changes = new_schema_text != schema_text
    return (
        edited_test,
        has_changes,
        new_schema_text,
        save_problems,
        schema_path,
        schema_text,
    )


@app.cell(column=0, hide_code=True)
def reset_button(
    draft_key,
    drafts,
    explain_disabled,
    has_changes,
    mo,
    save_problems,
    set_page_version,
    set_rows_version,
    set_table_version,
):
    def _reset(_):
        drafts.pop(draft_key, None)
        set_page_version(lambda version: version + 1)
        set_rows_version(lambda version: version + 1)
        set_table_version(lambda version: version + 1)

    # If there are problems, we can't tell what would change, but there are edits to discard.
    _has_edits = draft_key in drafts and (has_changes or bool(save_problems))
    reset_button = mo.ui.button(
        kind="danger" if _has_edits else "neutral",
        label="🗑️ Discard all edits",
        on_change=_reset,
        full_width=True,
        disabled=not _has_edits,
    )
    reset_button_view = explain_disabled(
        reset_button, None if _has_edits else "There are no edits to discard."
    )
    return (reset_button_view,)


@app.cell(column=0, hide_code=True)
def save_button(explain_disabled, has_changes, mo, save_problems):
    _can_save = has_changes and not save_problems
    save_button = mo.ui.run_button(
        kind="success" if _can_save else "neutral",
        label="Save to schema.human.yml",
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
    return save_button, save_button_view


@app.cell(column=0, hide_code=True)
def save_test(
    PUDL_DBT_PATH,
    choices,
    column,
    draft_key,
    drafts,
    edited_test,
    new_schema_text,
    save_button,
    schema_path,
    set_message,
    set_version,
    table,
    test_choice,
):
    if save_button.value:
        # This import takes a while, because it loads all of our Dagster definitions.
        from pudl.scripts.dbt_helper import update_table_schema

        schema_path.parent.mkdir(parents=True, exist_ok=True)
        schema_path.write_text(new_schema_text)
        update_table_schema(schema_path.parent.name, PUDL_DBT_PATH)
        drafts.pop(draft_key, None)
        choices[test_choice] = (edited_test.name or "").removeprefix(
            f"{table}__{column}__"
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
        _status = [mo.md("No unsaved changes.")]
    _message = (
        [mo.callout(mo.md(get_message()), kind="success")] if get_message() else []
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


@app.cell(column=1, hide_code=True)
def chart_style():
    COLORS = {  # The darkest One Dark colors, with lighter text. They match one-dark.css.
        "background": "#0e1013",
        "panel": "#181b20",
        "data": "#4fa6ed",
        "allowed": "#6f7888",
        "pass": "#8ebd6b",
        "fail": "#e55561",
        "text": "#c5cbd6",
        "muted": "#8b929f",
        "grid": "#23272e",
        "bright": "#eceff4",
    }
    return (COLORS,)


@app.cell(column=1, hide_code=True)
def chart_helpers(pv):
    def get_x_range(data, category_results, log_scale, padding=0.06):
        """Show nearly all of the data, and all of the bounds, but not extreme outliers."""
        values = [pv.distribution_quantile(data, q) for q in (0.005, 0.995)]
        for name in ("quantile_value", "min_value", "max_value"):
            values += category_results[name].drop_nulls().to_list()
        values = [v for v in values if v is not None and (v > 0 or not log_scale)]
        if not values:
            return (0.1, 1) if log_scale else (0, 1)
        low, high = min(values), max(values)
        if log_scale:
            margin = (high / low) ** padding if high > low else 1.5
            return low / margin, high * margin
        margin = padding * (high - low) or abs(high) * 0.1 or 1
        return low - margin, high + margin

    return (get_x_range,)


@app.cell(column=1, hide_code=True)
def prepare_chart(
    code_names,
    constraint_rows,
    distribution,
    draft_key,
    get_x_range,
    group_by,
    np,
    pl,
    pv,
    results,
    undo_steps,
):
    def prepare_chart(category, view, log_scale, n_bins):
        """Get everything that's needed to draw one category's distribution and constraints.

        Choose bins that suit the data if n_bins is None.
        """
        data = pv.select_category(distribution, category)
        category_results = results.filter(
            pl.col("category").eq_missing(pl.lit(category))
        )
        cumulative = view == "Cumulative"
        # The cumulative view needs extra space for labels beside the curve.
        low, high = get_x_range(
            data, category_results, log_scale, 0.18 if cumulative else 0.06
        )

        x = y = np.array([])
        if cumulative and not data.is_empty():
            x = data["value"].to_numpy()
            y = data["cumulative_weight"].to_numpy() / data["weight"].sum()
            if len(x) > 1000:  # More points than this can't be distinguished.
                keep = np.unique(np.searchsorted(y, np.linspace(0, 1, 1000)))
                keep = keep[keep < len(x)]
                x, y = x[keep], y[keep]
        elif not data.is_empty():
            # There's one more edge than there are bins.
            if n_bins is None:
                x = pv.histogram_bin_edges(data, low, high, log_scale)
            else:
                x = (np.geomspace if log_scale else np.linspace)(low, high, n_bins + 1)
            y = pv.weighted_histogram(data, x)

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
        return {
            # If this stays the same, the page updates the chart instead of making a new one.
            "key": repr((draft_key, group_by, category, view, log_scale)),
            "category": category,
            "title": category or "All records",
            **code_names.get(category, {}),  # A label and description
            "records": int(data["records"].sum()),
            "off_chart": float(beyond / data["weight"].sum()) if beyond else 0,
            "low": float(low),
            "high": float(high),
            "x": np.asarray(x, dtype=float).tolist(),
            "y": np.asarray(y, dtype=float).tolist(),
            # So that the page can show quantiles 0.001 to 0.999 right away while one is dragged
            "quantile_values": pv.distribution_quantiles(
                data, np.arange(1, 1000) / 1000
            ),
            "rows": sorted(rows, key=lambda row: row["quantile"]),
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
    group_by,
    log_switch,
    prepare_chart,
    view_picker,
    x_title,
):
    get_page_version()  # Send the data again if the page is reloaded.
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
def apply_chart_edits(chart_widget, get_rows, get_undo_steps, pv, set_rows):
    _edits = [
        edit
        for edit in chart_widget.value["edits"]
        if edit["n"] > chart_widget.widget.n_applied
    ]
    if _edits:
        _rows, _undo_steps = get_rows(), get_undo_steps()
        for _edit in _edits:
            if _edit["action"] == "undo":
                _rows = _undo_steps.pop()["rows"] if _undo_steps else _rows
            else:
                _undo_steps.append({"category": _edit["category"], "rows": _rows})
                _rows = pv.edit_constraint_rows(_rows, _edit)
        chart_widget.widget.n_applied = _edits[-1]["n"]
        set_rows(_rows, _undo_steps[-100:])


if __name__ == "__main__":
    app.run()
