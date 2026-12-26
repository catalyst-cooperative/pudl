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
    import plotly.graph_objects as go
    import polars as pl
    from plotly.subplots import make_subplots
    from pydantic import ValidationError

    from pudl import PUDL_DBT_PATH
    from pudl.validate import quality as pv
    from pudl.workspace.setup import PudlPaths

    return (
        PUDL_DBT_PATH,
        PudlPaths,
        ValidationError,
        difflib,
        duckdb,
        html,
        make_subplots,
        mo,
        np,
        pl,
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

                1. **Choose a test.** The charts show the current data and what the test allows.
                2. **Edit the constraints** in the table. The charts update right away.
                3. **Save** when you're happy with them. Nothing is written until then.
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
def ui_memory(mo):
    # Plain dicts, because these only need to be remembered, and shouldn't trigger updates.
    # The current selections, so that they survive reloading the tests. This starts with an
    # example that has many categories.
    choices = {
        "table": "out_eia923__fuel_receipts_costs",
        "column": "fuel_mmbtu_per_unit",
    }
    drafts = {}  # Unsaved edits to the constraints, for each test.

    get_version, set_version = mo.state(0)  # Changes when a test is saved.
    get_editor_version, set_editor_version = mo.state(
        0
    )  # Changes when rows are replaced.
    get_message, set_message = mo.state(None)  # The outcome of the last save.
    return (
        choices,
        drafts,
        get_editor_version,
        get_message,
        get_version,
        set_editor_version,
        set_message,
        set_version,
    )


@app.cell(column=0, hide_code=True)
def load_tests(PUDL_DBT_PATH, get_version, pv):
    get_version()
    tests_by_table = {}
    for _tests in pv.load_quantile_tests(PUDL_DBT_PATH).values():
        for _test in _tests:
            tests_by_table.setdefault(_test.table, []).append(_test)
    return (tests_by_table,)


@app.cell(column=0, hide_code=True)
def choose_tables(choices, mo):
    show_all_tables = mo.ui.switch(
        value=choices.get("all_tables", False),
        label="Include tables with no quantile tests",
        on_change=lambda value: choices.update(all_tables=value),
    )
    return (show_all_tables,)


@app.cell(column=0, hide_code=True)
def choose_table(PudlPaths, choices, mo, show_all_tables, tests_by_table):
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
        full_width=True,
        label="Table (number of tests)",
        on_change=lambda value: choices.update(table=value),
    )
    return (table_picker,)


@app.cell(column=0, hide_code=True)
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


@app.cell(column=0, hide_code=True)
def choose_column(choices, mo, numeric_columns, table, tests_by_table):
    _counts = {
        name: sum(test.column == name for test in tests_by_table.get(table, []))
        for name in numeric_columns
    }
    mo.stop(not _counts, mo.callout(f"{table} has no numeric columns.", kind="warn"))
    _options = {
        f"{name} ({count})" if count else name: name
        for name, count in sorted(_counts.items(), key=lambda item: -item[1])
    }
    _labels = {name: label for label, name in _options.items()}
    column_picker = mo.ui.dropdown(
        _options,
        value=_labels.get(choices.get("column"), next(iter(_options))),
        allow_select_none=False,
        searchable=True,
        full_width=True,
        label="Column (number of tests)",
        on_change=lambda value: choices.update(column=value),
    )
    return (column_picker,)


@app.cell(column=0, hide_code=True)
def choose_test(choices, column_picker, mo, table, tests_by_table):
    column = column_picker.value
    NEW_TEST = "New test"
    _prefix = f"{table}__{column}__"
    _options = {
        (test.name or f"Unnamed test {i}").removeprefix(_prefix): test
        for i, test in enumerate(tests_by_table.get(table, []), start=1)
        if test.column == column
    }
    tests_by_label = {**_options, NEW_TEST: None}
    test_picker = mo.ui.dropdown(
        list(tests_by_label),
        value=(
            choices["test"]
            if choices.get("test") in tests_by_label
            else next(iter(tests_by_label))
        ),
        allow_select_none=False,
        full_width=True,
        label="Test",
        on_change=lambda value: choices.update(test=value),
    )
    return column, test_picker, tests_by_label


@app.cell(column=0, hide_code=True)
def show_pickers(
    column_picker,
    mo,
    show_all_tables,
    table_picker,
    test_picker,
):
    mo.vstack(
        [
            mo.md("## 1. Choose a test"),
            table_picker,
            show_all_tables,
            mo.hstack([column_picker, test_picker], widths="equal", gap=1),
        ],
        gap=0.75,
    )


@app.cell(column=0, hide_code=True)
def choose_settings(
    category_columns,
    column,
    mo,
    numeric_columns,
    table,
    test_picker,
    tests_by_label,
):
    # `saved_test` is the test as it's currently defined in the schema file.
    saved_test = tests_by_label[test_picker.value]
    draft_key = (table, column, test_picker.value)
    NO_COLUMN = "(none)"

    def _pick(options, current, label):
        return mo.ui.dropdown(
            [NO_COLUMN, *options],
            value=current if current in options else NO_COLUMN,
            allow_select_none=False,
            searchable=True,
            full_width=True,
            label=label,
        )

    weight_picker = _pick(
        [name for name in numeric_columns if name != column],
        saved_test.weight_column if saved_test else None,
        "Weight by",
    )
    category_picker = _pick(
        category_columns,
        saved_test.category_column if saved_test else None,
        "Group by",
    )
    row_condition_box = mo.ui.text(
        value=(saved_test.row_condition or "") if saved_test else "",
        placeholder="e.g. report_date >= '2015-01-01'",
        full_width=True,
        label="Only include rows where (SQL)",
    )
    return (
        NO_COLUMN,
        category_picker,
        draft_key,
        row_condition_box,
        saved_test,
        weight_picker,
    )


@app.cell(column=0, hide_code=True)
def show_settings(category_picker, mo, row_condition_box, weight_picker):
    mo.vstack(
        [
            mo.hstack([weight_picker, category_picker], widths="equal", gap=1),
            row_condition_box,
        ],
        gap=0.75,
    )


@app.cell(column=0, hide_code=True)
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
    return (
        category_column,
        category_records,
        distribution,
        row_condition,
        weight_column,
    )


@app.cell(column=0, hide_code=True)
def suggest(distribution, pv):
    def suggest_rows(categories):
        """Get a starting point for new constraints, based on the current data.

        These always pass. Bounds are 10% of the way beyond the current value, relative to
        the distance between quantiles 0.05 and 0.95, so that small changes don't matter.
        """
        rows = []
        for category in categories:
            data = pv.select_category(distribution, category)
            if data.is_empty():
                continue
            low, mid, high = (
                pv.distribution_quantile(data, q) for q in (0.05, 0.5, 0.95)
            )
            margin = 0.1 * ((high - low) or abs(mid) or 1)

            def bound(value):
                return float(f"{value:.3g}")

            def lowest(value):
                # A negative bound wouldn't mean anything if no values are negative.
                return bound(max(value, 0) if data["value"].min() >= 0 else value)

            rows += [
                {
                    "category": category,
                    "quantile": 0.05,
                    "min_value": lowest(low - margin),
                },
                {
                    "category": category,
                    "quantile": 0.5,
                    "min_value": lowest(mid - margin),
                    "max_value": bound(mid + margin),
                },
                {
                    "category": category,
                    "quantile": 0.95,
                    "max_value": bound(high + margin),
                },
            ]
        return rows

    return (suggest_rows,)


@app.cell(column=0, hide_code=True)
def choose_categories(category_column, category_records, mo, saved_test):
    _same_column = (
        saved_test is not None and saved_test.category_column == category_column
    )
    _configured = list(saved_test.constraints) if _same_column else []
    category_labels = {
        f"{category} ({category_records.get(category, 0):,})": category
        for category in [
            *category_records,
            *(c for c in _configured if c not in category_records),
        ]
    }
    _default = _configured or list(category_records)[:4]
    category_filter = mo.ui.multiselect(
        category_labels,
        value=[
            label for label, category in category_labels.items() if category in _default
        ],
        full_width=True,
        label=f"Show these values of `{category_column}` (number of records)",
    )
    category_filter if category_column else None
    return (category_filter,)


@app.cell(column=0, hide_code=True)
def edit_constraints(
    category_column,
    category_filter,
    draft_key,
    drafts,
    get_editor_version,
    mo,
    pl,
    saved_test,
    suggest_rows,
):
    get_editor_version()

    ROW_SCHEMA = {
        "category": pl.String,
        "quantile": pl.Float64,
        "min_value": pl.Float64,
        "max_value": pl.Float64,
        "description": pl.String,
    }

    if draft_key in drafts:
        _rows = drafts[draft_key]
    elif saved_test is not None:
        _rows = [
            {"category": category, **constraint.model_dump()}
            for category, constraints in saved_test.constraints.items()
            for constraint in constraints
        ]
    else:
        _rows = suggest_rows(category_filter.value if category_column else [None])

    _columns = [name for name in ROW_SCHEMA if name != "category" or category_column]
    editor = mo.ui.data_editor(
        pl.DataFrame(_rows, schema=ROW_SCHEMA).select(_columns),
        pagination=False,
        on_change=lambda df: drafts.update({draft_key: df.to_dicts()}),
    )
    # Display this in the same cell, because marimo deletes the data that it needs otherwise.
    mo.vstack(
        [
            mo.md(
                """
                ## 2. Edit the constraints

                **Click a cell and type to change it**, like in a spreadsheet. The bars in the
                charts follow what you enter here.

                - Leave `min_value` or `max_value` empty (null) if there's no limit on that side.
                - Add a row with **New row**. To delete one, click its number, then **Delete row**.
                """
            ),
            editor,
        ]
    )
    return (editor,)


@app.cell(column=0, hide_code=True)
def editor_buttons(
    category_column,
    category_filter,
    draft_key,
    drafts,
    editor,
    mo,
    set_editor_version,
    suggest_rows,
):
    def _reset(_):
        drafts.pop(draft_key, None)
        set_editor_version(lambda version: version + 1)

    def _suggest(_):
        rows = editor.value.to_dicts()
        existing = {row.get("category") for row in rows}
        shown = category_filter.value if category_column else [None]
        drafts[draft_key] = rows + suggest_rows([c for c in shown if c not in existing])
        set_editor_version(lambda version: version + 1)

    reset_button = mo.ui.button(label="Discard edits", on_change=_reset)
    suggest_button = mo.ui.button(
        label="Suggest constraints for categories without any",
        on_change=_suggest,
        disabled=not category_column,
    )
    mo.hstack([suggest_button, reset_button], justify="start")


@app.cell(column=0, hide_code=True)
def read_constraints(
    ValidationError,
    category_column,
    distribution,
    editor,
    pv,
):
    constraints = {}
    problems = []
    for _i, _row in enumerate(editor.value.to_dicts(), start=1):
        _category = (_row.pop("category", None) or None) if category_column else None
        _row = {k: v for k, v in _row.items() if v is not None and v != ""}
        if not _row and _category is None:
            continue  # A blank row that hasn't been filled in yet.
        if category_column and _category is None:
            problems.append(f"Row {_i} needs a category.")
            continue
        try:
            _constraint = pv.QuantileConstraint(**_row)
        except ValidationError as err:
            problems += [
                f"Row {_i}: {'.'.join(map(str, e['loc']))} {e['msg'].removeprefix('Value error, ')}"
                for e in err.errors()
            ]
            continue
        constraints.setdefault(_category, []).append(_constraint)

    results = pv.evaluate_quantile_constraints(distribution, constraints)
    return constraints, problems, results


@app.cell(column=0, hide_code=True)
def save_settings(column, mo, saved_test, table):
    _default_name = f"{table}__{column}__quantiles"
    name_box = mo.ui.text(
        value=(saved_test.name or _default_name) if saved_test else _default_name,
        full_width=True,
        label="Test name",
    )
    description_box = mo.ui.text_area(
        value=(saved_test.description or "") if saved_test else "",
        full_width=True,
        rows=3,
        label="Description (why these constraints?)",
    )
    severity_picker = mo.ui.dropdown(
        ["error", "warn"],
        value=(
            (saved_test.config or {}).get("severity", "error")
            if saved_test
            else "error"
        ),
        allow_select_none=False,
        label="If it fails",
    )
    return description_box, name_box, severity_picker


@app.cell(column=0, hide_code=True)
def make_edited_test(
    PUDL_DBT_PATH,
    ValidationError,
    category_column,
    column,
    constraints,
    description_box,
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
                category_column=category_column,
                constraints=constraints,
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
def save_button(has_changes, mo, save_problems):
    save_button = mo.ui.run_button(
        kind="success",
        label="Save to schema.human.yml",
        disabled=not has_changes or bool(save_problems),
    )
    return (save_button,)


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
):
    if save_button.value:
        # This import takes a while, because it loads all of our Dagster definitions.
        from pudl.scripts.dbt_helper import update_table_schema

        schema_path.parent.mkdir(parents=True, exist_ok=True)
        schema_path.write_text(new_schema_text)
        update_table_schema(schema_path.parent.name, PUDL_DBT_PATH)
        drafts.pop(draft_key, None)
        choices["test"] = (edited_test.name or "").removeprefix(f"{table}__{column}__")
        set_message(
            f"Saved **{edited_test.name}** and regenerated `schema.yml`. Check it with:\n\n"
            f"```\npixi run dbt_helper validate --select {edited_test.name}\n```"
        )
        set_version(lambda version: version + 1)


@app.cell(column=0, hide_code=True)
def show_save(
    COLORS,
    description_box,
    difflib,
    get_message,
    has_changes,
    html,
    mo,
    name_box,
    new_schema_text,
    results,
    save_button,
    save_problems,
    schema_text,
    severity_picker,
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
    if get_message():
        _status.append(mo.callout(mo.md(get_message()), kind="success"))
    mo.vstack(
        [
            mo.md("## 3. Save"),
            name_box,
            description_box,
            mo.hstack(
                [severity_picker, save_button], justify="space-between", align="end"
            ),
            *_status,
        ]
    )


@app.cell(column=1, hide_code=True)
def chart_style():
    COLORS = {  # The "darker" variant of One Dark, with slightly lighter text.
        "background": "#181b20",
        "panel": "#1f2329",
        "data": "#4fa6ed",
        "pass": "#8ebd6b",
        "fail": "#e55561",
        "text": "#b4bbc8",
        "muted": "#8b929f",
        "grid": "#2b3038",
    }
    return (COLORS,)


@app.cell(column=1, hide_code=True)
def chart_helpers(np, pv):
    def format_number(value):
        """Show about 4 significant digits, without scientific notation for most values."""
        if value is None:
            return "no data"
        if value and not 1e-4 <= abs(value) < 1e9:
            return f"{value:.3g}"
        digits = max(0, 3 - int(np.floor(np.log10(abs(value))))) if value else 0
        text = f"{value:,.{digits}f}"
        return text.rstrip("0").rstrip(".") if "." in text else text

    def format_share(share):
        """Distinguish shares that are tiny from zero."""
        return "<0.1%" if 0 < share < 0.001 else f"{share:.1%}"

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

    return format_number, format_share, get_x_range


@app.cell(column=1, hide_code=True)
def plot_category(
    COLORS,
    distribution,
    format_number,
    format_share,
    get_x_range,
    make_subplots,
    np,
    pl,
    pv,
):
    def _label_position(row, low, high, cumulative, log_scale):
        """Put labels where they don't cover the allowed range, the curve, or the edges."""
        if cumulative:
            # The curve goes up and to the right, so there's space below right, or above left.
            return "bottom right" if row["quantile"] >= 0.5 else "top left"
        value = row["quantile_value"]
        if log_scale:
            low, high, value = np.log10(low), np.log10(high), np.log10(value)
        share = (value - low) / (high - low)
        return (
            "top right"
            if share < 0.15
            else "top left"
            if share > 0.85
            else "top center"
        )

    def plot_category(category, category_results, view, log_scale, n_bins, width):
        """Plot a weighted distribution, along with the constraints on its quantiles."""
        data = pv.select_category(distribution, category)
        cumulative = view == "Cumulative"
        # The cumulative view needs extra space for labels beside the curve.
        low, high = get_x_range(
            data, category_results, log_scale, 0.18 if cumulative else 0.06
        )
        rows = list(
            category_results.sort("quantile", descending=True).iter_rows(named=True)
        )
        strip_height = 0 if cumulative else 40 * len(rows) + 10
        # Keep about the same proportions at any width, but don't fill the whole screen.
        plot_height = (
            min(max(0.62 * width, 300), 700)
            if cumulative
            else min(max(0.5 * width, 240), 560)
        )

        if strip_height:
            fig = make_subplots(
                rows=2,
                cols=1,
                shared_xaxes=True,
                vertical_spacing=0.02,
                row_heights=[plot_height, strip_height],
            )
            bounds_axes = {"row": 2, "col": 1}
        else:
            fig = make_subplots(rows=1, cols=1)
            bounds_axes = {"row": 1, "col": 1}

        # The distribution
        beyond = data.filter(~pl.col("value").is_between(low, high))["weight"].sum()
        note = (
            f" · {format_share(beyond / data['weight'].sum())} off chart"
            if beyond
            else ""
        )
        if data.is_empty():
            fig.add_annotation(
                text="No data",
                showarrow=False,
                font={"color": COLORS["fail"], "size": 16},
                x=0.5,
                y=0.7,
                xref="paper",
                yref="paper",
            )
        elif cumulative:
            shares = data["cumulative_weight"].to_numpy() / data["weight"].sum()
            x = data["value"].to_numpy()
            if len(x) > 1000:  # More points than this can't be distinguished.
                keep = np.unique(np.searchsorted(shares, np.linspace(0, 1, 1000)))
                keep = keep[keep < len(x)]
                x, shares = x[keep], shares[keep]
            fig.add_scatter(
                x=x,
                y=shares,
                mode="lines",
                line={"color": COLORS["data"], "width": 2, "shape": "hv"},
                hovertemplate="%{y:.1%} of weight is at or below %{x:,.4~g}<extra></extra>",
                row=1,
                col=1,
            )
        else:
            edges = (np.geomspace if log_scale else np.linspace)(low, high, n_bins + 1)
            shares = pv.weighted_histogram(data, edges)
            labels = [
                f"{format_number(a)} to {format_number(b)}"
                for a, b in zip(edges, edges[1:])
            ]
            fig.add_scatter(
                x=edges,
                y=[*shares, shares[-1]],
                customdata=[*labels, labels[-1]],
                line={"color": COLORS["data"], "width": 1.5, "shape": "hv"},
                fill="tozeroy",
                fillcolor="rgba(79, 166, 237, 0.3)",
                hovertemplate="%{customdata}: %{y:.1%} of weight<extra></extra>",
                row=1,
                col=1,
            )

        # The range allowed by each constraint, and the actual value of the quantile
        ticks = {}
        for i, row in enumerate(rows):
            color = COLORS["pass" if row["passes"] else "fail"]
            y = row["quantile"] if cumulative else i
            ticks[y] = f"{'✓' if row['passes'] else '✗'} {row['quantile']:g}  "
            allowed = (
                f"{format_number(row['min_value'])} to {format_number(row['max_value'])}"
                if None not in (row["min_value"], row["max_value"])
                else f"at least {format_number(row['min_value'])}"
                if row["max_value"] is None
                else f"at most {format_number(row['max_value'])}"
            )
            hover = (
                f"Quantile {row['quantile']:g} is {format_number(row['quantile_value'])}"
                f"<br>Allowed: {allowed}<extra></extra>"
            )
            fig.add_scatter(
                x=[
                    low if row["min_value"] is None else row["min_value"],
                    high if row["max_value"] is None else row["max_value"],
                ],
                y=[y, y],
                mode="lines",
                line={"color": color, "width": 12},
                opacity=0.4,
                hovertemplate=hover,
                **bounds_axes,
            )
            if row["quantile_value"] is None or (
                log_scale and row["quantile_value"] <= 0
            ):
                continue
            fig.add_scatter(
                x=[row["quantile_value"]],
                y=[y],
                mode="markers+text",
                marker={
                    "color": color,
                    "size": 13,
                    "symbol": "circle" if row["passes"] else "x",
                    "line": {"color": COLORS["background"], "width": 2},
                },
                text=format_number(row["quantile_value"]),
                textposition=_label_position(row, low, high, cumulative, log_scale),
                textfont={"color": COLORS["text"], "size": 15},
                hovertemplate=hover,
                **bounds_axes,
            )
            if not cumulative:
                fig.add_vline(
                    x=row["quantile_value"],
                    line={"color": color, "width": 1, "dash": "dot"},
                    row=1,
                    col=1,
                )

        n_passing = sum(row["passes"] for row in rows)
        status = f"{n_passing} of {len(rows)} pass" if rows else "no constraints"
        status_color = COLORS[
            "muted" if not rows else "pass" if n_passing == len(rows) else "fail"
        ]
        fig.update_layout(
            title={
                "text": (
                    f"<b>{category or 'All records'}</b>  "
                    f"<span style='color:{status_color}'>{status}</span><br>"
                    f"<span style='font-size:15px;color:{COLORS['muted']}'>"
                    f"{data['records'].sum():,} records{note}</span>"
                ),
                "x": 0,
                "xref": "container",
                "xanchor": "left",
                "pad": {"l": 8},
                "font": {"size": 19},
            },
            height=plot_height + strip_height + 110,
            margin={"l": 76, "r": 16, "t": 70, "b": 40},
            showlegend=False,
            template="none",
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            font={"color": COLORS["text"], "size": 15},
            hoverlabel={"bgcolor": COLORS["panel"], "font": {"color": COLORS["text"]}},
        )
        x_range = [np.log10(low), np.log10(high)] if log_scale else [low, high]
        fig.update_xaxes(
            type="log" if log_scale else "linear",
            range=x_range,
            gridcolor=COLORS["grid"],
            zeroline=False,
        )
        fig.update_yaxes(gridcolor=COLORS["grid"], zeroline=False, fixedrange=True)
        if cumulative:
            fig.update_yaxes(range=[-0.03, 1.03], tickformat=".0%")
        else:
            fig.update_yaxes(
                tickformat=".0%", rangemode="tozero", nticks=6, row=1, col=1
            )
            if rows:
                fig.update_yaxes(
                    tickvals=list(ticks),
                    ticktext=list(ticks.values()),
                    range=[-0.4, len(rows) - 0.25],
                    showgrid=False,
                    row=2,
                    col=1,
                )
        return fig

    return (plot_category,)


@app.cell(column=1, hide_code=True)
def chart_controls(mo):
    view_picker = mo.ui.radio(
        ["Histogram", "Cumulative"], value="Histogram", inline=True
    )
    log_switch = mo.ui.switch(label="Log scale")
    bins_slider = mo.ui.slider(
        20, 200, step=10, value=80, label="Bins", show_value=True
    )
    width_slider = mo.ui.slider(
        360,
        1800,
        step=40,
        value=720,
        label="Chart width",
        show_value=True,
        debounce=True,
    )
    return bins_slider, log_switch, view_picker, width_slider


@app.cell(column=1, hide_code=True)
def chart_legend(COLORS, html, mo):
    def make_legend(view, weight_column):
        """Explain the symbols that are used in all of the charts."""

        def key(drawing, text):
            return (
                "<div style='display:flex;align-items:center;gap:10px'>"
                "<svg width='40' height='20' style='flex:none' aria-hidden='true'>"
                f"{drawing}</svg><span>{text}</span></div>"
            )

        def bar(color):
            return f"<rect y='5' width='40' height='10' fill='{COLORS[color]}' opacity='0.45'/>"

        weight = (
            f"weighted by <code>{html.escape(weight_column)}</code>"
            if weight_column
            else "with all records counted equally"
        )
        distribution_key = (
            key(
                f"<path d='M0 18H10L18 10L26 3H40' fill='none' stroke='{COLORS['data']}' "
                "stroke-width='2'/>",
                f"Share of the data at or below each value, {weight}",
            )
            if view == "Cumulative"
            else key(
                f"<path d='M1 19V13H10V5H20V2H28V11H39V19Z' fill='{COLORS['data']}' "
                f"fill-opacity='0.3' stroke='{COLORS['data']}' stroke-width='1.5'/>",
                f"Distribution of the data, {weight}",
            )
        )
        keys = [
            distribution_key,
            key(
                bar("pass")
                + f"<circle cx='20' cy='10' r='5.5' fill='{COLORS['pass']}' "
                f"stroke='{COLORS['background']}' stroke-width='1.5'/>",
                "<b>Pass:</b> the quantile's actual value (dot) is in its allowed range (bar)",
            ),
            key(
                f"<rect y='5' width='24' height='10' fill='{COLORS['fail']}' opacity='0.45'/>"
                f"<path d='M29 6L37 14M37 6L29 14' stroke='{COLORS['fail']}' stroke-width='3'/>",
                "<b>Fail:</b> the quantile's actual value (✕) is outside its allowed range",
            ),
        ]
        if view != "Cumulative":
            keys.append(
                key(
                    f"<path d='M20 0V20' stroke='{COLORS['pass']}' stroke-width='1.5' "
                    "stroke-dasharray='3 2'/>",
                    "The same actual value, marked on the distribution",
                )
            )
        return mo.Html(
            f"<div style='background:{COLORS['panel']};border-radius:8px;padding:14px 18px;"
            "font-size:14px;line-height:1.5'>"
            "<div style='display:grid;gap:8px 28px;"
            "grid-template-columns:repeat(auto-fit,minmax(min(440px,100%),1fr))'>"
            f"{''.join(keys)}</div>"
            f"<div style='margin-top:12px;color:{COLORS['muted']}'>"
            "The bars and dots can't be dragged: dots come from the data, and bars come from the "
            "constraints table. A bar that reaches the edge of a chart has no limit on that side. "
            "“Off chart” is the share of a category's data that's beyond the edges. "
            "Drag across a chart to zoom in, and double-click to zoom out."
            "</div></div>"
        )

    return (make_legend,)


@app.cell(column=1, hide_code=True, expand_output=True)
def show_charts(
    bins_slider,
    category_column,
    category_filter,
    column,
    constraints,
    log_switch,
    make_legend,
    mo,
    pl,
    plot_category,
    results,
    view_picker,
    weight_column,
    width_slider,
):
    _shown = list(category_filter.value) if category_column else [None]
    # Always show categories that are being tested, so that failures can't be hidden.
    _shown += [category for category in constraints if category not in _shown]
    _charts = [
        mo.as_html(
            plot_category(
                category,
                results.filter(pl.col("category").eq_missing(pl.lit(category))),
                view_picker.value,
                log_switch.value,
                bins_slider.value,
                width_slider.value,
            )
        )
        for category in _shown
    ]
    _failures = [
        f"{row['category'] or ''} {row['quantile']:g}".strip()
        for row in results.filter(~pl.col("passes")).iter_rows(named=True)
    ]
    _summary = (
        f"✗ **{len(_failures)} of {len(results)} constraints fail:** {', '.join(_failures)}"
        if _failures
        else f"✓ All {len(results)} constraints pass"
        if len(results)
        else "There are no constraints yet"
    )
    mo.vstack(
        [
            mo.md(f"## `{column}`\n\n{_summary}"),
            mo.hstack(
                [view_picker, log_switch, bins_slider, width_slider],
                justify="start",
                gap=2,
                wrap=True,
            ),
            make_legend(view_picker.value, weight_column),
            # Put as many charts of the chosen width in each row as there's space for.
            mo.Html(
                "<div style='display:grid;gap:28px 24px;"
                f"grid-template-columns:repeat(auto-fill,min({width_slider.value}px,100%))'>"
                + "".join(
                    f"<div style='min-width:0'>{chart.text}</div>" for chart in _charts
                )
                + "</div>"
            ),
        ],
        gap=1,
    )


if __name__ == "__main__":
    app.run()
