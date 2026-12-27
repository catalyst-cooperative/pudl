# /// script
# [tool.marimo.display]
# theme = "dark"
# ///

import marimo

__generated_with = "0.26.1"
app = marimo.App(width="columns", app_title="dbt quantile constraints")


@app.cell(column=0, hide_code=True)
def imports():

    import duckdb
    import marimo as mo
    import polars as pl

    return duckdb, mo, pl


@app.cell(column=0, hide_code=True)
def import_pudl():
    # These are separate from the other imports, because marimo runs this cell again when our code
    # changes.
    from pudl import PUDL_DBT_PATH
    from pudl.metadata.codes import CODE_METADATA
    from pudl.metadata.resources import FOREIGN_KEYS
    from pudl.validate import quality as pv
    from pudl.workspace.setup import PudlPaths

    return CODE_METADATA, FOREIGN_KEYS, PUDL_DBT_PATH, PudlPaths, pv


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

                        Reading tests from `{PUDL_DBT_PATH}`
                        """
                    ),
                }
            ),
        ]
    )


@app.cell(column=0, hide_code=True)
def step_headings(mo):
    def step_heading(number, text):
        """Make a heading for one step of the work."""
        return mo.md(f'<h2 class="step"><span>{number}</span> {text}</h2>')

    return (step_heading,)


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
    drafts = {}  # Changes to the settings of each test.

    get_page_version, set_page_version = mo.state(
        0
    )  # Changes to make all controls again.

    def remember(name):
        """Get a function that remembers the value of a control."""
        return lambda value: choices.update({name: value})

    def remember_draft(key, name):
        """Get a function that remembers a change to a test's settings."""
        return lambda value: drafts.setdefault(key, {}).update({name: value})

    return (
        DEFAULT_CHOICES,
        choices,
        drafts,
        get_page_version,
        remember,
        remember_draft,
        set_page_version,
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

    page_load = _mo.ui.anywidget(PageLoad())
    page_load
    return (page_load,)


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
def load_tests(PUDL_DBT_PATH, pv):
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
    category_columns = [
        name
        for name, dtype in column_types.items()
        if dtype.startswith(("VARCHAR", "ENUM", "BOOLEAN")) or "INT" in dtype
    ]
    return category_columns, numeric_columns, relation, table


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
def choose_test(choices, column_picker, mo, remember, table, tests_by_table):
    column = column_picker.value
    mo.stop(column is None)
    _prefix = f"{table}__{column}__"
    _options = {
        (test.name or f"Unnamed test {i}").removeprefix(_prefix): test
        for i, test in enumerate(tests_by_table.get(table, []), start=1)
        if test.column == column
    }
    tests_by_label = _options or {"None": None}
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

    # Many columns have one test, so only ask which one to show if there's a choice.
    if not _options:
        test_picker_view = mo.md("This column has no quantile tests yet.")
    elif len(_options) == 1:
        test_picker_view = mo.md(f"**Test:** {_chosen}")
    else:
        test_picker_view = test_picker
    return column, test_picker, test_picker_view, tests_by_label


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
    category_columns,
    column,
    drafts,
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
    category_picker = _pick("category_column", category_columns, "Group by")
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
    category_column = (
        None if category_picker.value == NO_COLUMN else category_picker.value
    )
    row_condition = row_condition_box.value.strip() or None

    _error = None
    try:
        distribution = pv.weighted_distribution(
            relation, column, weight_column, category_column, row_condition
        )
    except duckdb.Error as err:
        _error = err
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
    return category_column, category_records


@app.cell(column=1, hide_code=True)
def name_codes(CODE_METADATA, FOREIGN_KEYS, category_column, table):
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

    code_names = get_code_names(table, category_column)
    return (code_names,)


@app.cell(column=1, hide_code=True)
def choose_categories(
    category_column,
    category_records,
    code_names,
    draft_key,
    drafts,
    mo,
    remember_draft,
    saved_test,
):
    def _label(category):
        name = f" · {code_names[category]['label']}" if category in code_names else ""
        return f"{category}{name} ({category_records.get(category, 0):,})"

    _same_column = (
        saved_test is not None and saved_test.category_column == category_column
    )
    _configured = list(saved_test.constraints) if _same_column else []
    category_labels = {
        _label(category): category
        for category in [
            *category_records,
            *(c for c in _configured if c not in category_records),
        ]
    }
    _draft_name = f"shown_{category_column}"
    _default = drafts.get(draft_key, {}).get(
        _draft_name, _configured or list(category_records)[:4]
    )
    category_filter = mo.ui.multiselect(
        category_labels,
        value=[
            label for label, category in category_labels.items() if category in _default
        ],
        full_width=True,
        label=f"Show these values of `{category_column}` (number of records)",
        on_change=remember_draft(draft_key, _draft_name),
    )
    mo.Html(
        f"<div class='test-settings'>{category_filter}</div>"
    ) if category_column else None


if __name__ == "__main__":
    app.run()
