"""Bespoke data quality checking utilities for PUDL data.

This module contains Python-implemented data quality checks that are either too
complex to express in SQL for dbt, or that need to be called from outside the Dagster
context. Add validation functions here when they are meant to be reused across multiple
asset checks, or when they don't cleanly apply to an individual asset.
"""

import copy
import re
from collections.abc import Sequence
from pathlib import Path
from typing import Annotated, Any, Literal

import duckdb
import jinja2
import numpy as np
import pandas as pd
import polars as pl
import yaml
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

import pudl.logging_helpers
from pudl.dbt_schema import _prettier_yaml_dumps
from pudl.workspace.setup import PudlPaths

logger = pudl.logging_helpers.get_logger(__name__)


class ExcessiveNullRowsError(ValueError):
    """Exception raised when rows have excessive null values."""

    def __init__(self, message: str, null_rows: pd.DataFrame):
        """Initialize the ExcessiveNullRowsError with a message and DataFrame of null rows."""
        super().__init__(message)
        self.null_rows = null_rows


def no_null_rows(
    df: pd.DataFrame,
    cols: list[str] | str = "all",
    df_name: str = "",
    max_null_fraction: float = 0.9,
) -> pd.DataFrame:
    """Check for rows with excessive missing values, usually due to a merge gone wrong.

    Sum up the number of NA values in each row and the columns specified by ``cols``.
    If the NA values make up more than ``max_null_fraction`` of the columns overall, the
    row is considered Null and the check fails.

    Args:
        df: Table to check for null rows.
        cols: Columns to check for excessive null value. If "all" check all columns.
        df_name: Name of the dataframe, to aid in debugging/logging.
        max_null_fraction: The maximum fraction of NA values allowed in any row.

    Returns:
        The input DataFrame, for use with DataFrame.pipe().

    Raises:
        ExcessiveNullRowsError: If the fraction of NA values in any row is greater than
        ``max_null_fraction``.
    """
    if cols == "all":
        cols = list(df.columns)

    null_rows = df[cols].isna().sum(axis="columns") / len(cols) > max_null_fraction
    if null_rows.any():
        raise ExcessiveNullRowsError(
            message=(
                f"Found {null_rows.sum()} excessively null rows in {df_name}.\n"
                f"{df[null_rows]}"
            ),
            null_rows=df[null_rows],
        )

    return df


def weighted_quantile(data: pl.Series, weights: pl.Series, quantile: float) -> float:
    """Calculate the weighted quantile of a Series or DataFrame column.

    This function allows us to take two columns from a :class:`polars.DataFrame` one of
    which contains an observed value (data) like heat content per unit of fuel, and the
    other of which (weights) contains a quantity like quantity of fuel delivered which
    should be used to scale the importance of the observed value in an overall
    distribution, and calculate the values that the scaled distribution will have at
    various quantiles.

    The weighted quantile is the smallest value in the data for which at least a fraction
    ``quantile`` of the total weight is at or below that value. This means the result is
    always a value which appears in the data. Records with null or infinite data or
    weights are ignored, as are records whose weights aren't positive.

    This needs to stay consistent with the ``quantile_constraint_results`` dbt macro,
    which is what our data validation tests use.

    Args:
        data: A series containing numeric data.
        weights: Weights to use in scaling the data. Must have the same length as data.
        quantile: A number between 0 and 1, representing the quantile at which we want
            to find the value of the weighted data.

    Returns:
        The value in the weighted data corresponding to the given quantile. If there are
        no values in the data, return NaN.
    """
    if (quantile < 0) or (quantile > 1):
        raise ValueError("quantile must have a value between 0 and 1.")
    if len(data) != len(weights):
        raise ValueError("data and weights must have the same length")
    df = (
        pl.DataFrame({"data": data, "weights": weights})
        .cast(pl.Float64)
        # Comparisons with nulls are null, so this also drops records with null values.
        .filter(pl.all().is_finite(), pl.col("weights") > 0)
        .sort("data")
        .with_columns(cumulative_weight=pl.col("weights").cum_sum())
    )
    if df.is_empty():
        return float("nan")

    cumulative_weight = df["cumulative_weight"]
    idx = cumulative_weight.search_sorted(quantile * cumulative_weight[-1])
    # Floating point error can put the threshold just beyond the last record.
    return df["data"][min(idx, len(df) - 1)]


################################################################################
# Exploring and editing the expect_quantile_constraints dbt tests
################################################################################
QUANTILE_TEST = "expect_quantile_constraints"
"""The name of the generic dbt test that checks weighted quantiles."""


def _unwrap_description(description: str | None) -> str | None:
    """Undo the line wrapping that's added when a description is saved.

    Blank lines still separate paragraphs.
    """
    paragraphs = re.split(r"\n\s*\n", (description or "").strip())
    return "\n\n".join(" ".join(p.split()) for p in paragraphs) or None


Description = Annotated[str | None, AfterValidator(_unwrap_description)]


class QuantileConstraint(BaseModel):
    """The range of values that we expect one quantile of a distribution to have."""

    model_config = ConfigDict(extra="forbid")

    quantile: float = Field(ge=0, le=1)
    min_value: float | None = None
    max_value: float | None = None

    @model_validator(mode="after")
    def check_bounds(self):
        """There has to be something to check, and it has to be possible to pass."""
        if self.min_value is None and self.max_value is None:
            raise ValueError(
                f"Quantile {self.quantile} needs a min_value, a max_value, or both."
            )
        if (
            self.min_value is not None
            and self.max_value is not None
            and self.min_value > self.max_value
        ):
            raise ValueError(
                f"Quantile {self.quantile} has a min_value ({self.min_value}) that's "
                f"greater than its max_value ({self.max_value})."
            )
        return self


class Provenance(BaseModel):
    """Where some quantile constraints came from, if we know."""

    model_config = ConfigDict(extra="forbid")

    source: Literal["manual", "programmatic", "llm"]
    model: str | None = None
    """ID of the LLM that wrote the constraints."""
    skill_version: str | None = None
    """When the skill that the LLM used was last committed. None if it didn't use it."""
    edited: bool = False
    """Whether someone has changed the constraints since they were generated."""

    @model_validator(mode="after")
    def check_source(self):
        """Only an LLM has a model and a skill, and we always want to know the model."""
        if self.source == "llm" and not self.model:
            raise ValueError("Constraints from an llm need the ID of the model.")
        if self.source != "llm" and (self.model or self.skill_version):
            raise ValueError("Only an llm can have a model or skill_version.")
        if self.source == "manual" and self.edited:
            raise ValueError("Only generated constraints can be marked as edited.")
        return self


class CategoryMetadata(BaseModel):
    """Information about the constraints on one category, for people to read."""

    model_config = ConfigDict(extra="forbid")

    description: Description = None
    provenance: Provenance | None = None


class QuantileTest(BaseModel):
    """One ``expect_quantile_constraints`` test, as defined in ``schema.human.yml``.

    ``constraints`` maps each category to its list of constraints. If there's no
    ``group_by``, the only key is ``None``. In the file, a category can also have
    metadata, which we keep separately in ``category_metadata``.
    """

    model_config = ConfigDict(extra="forbid")

    table: str
    """The table or dbt model whose column is being tested."""
    column: str
    name: str | None = None
    description: Description = None
    config: dict[str, Any] | None = None
    weight_column: str | None = None
    row_condition: str | None = None
    group_by: str | None = None
    constraints: dict[str | None, list[QuantileConstraint]]
    category_metadata: dict[str, CategoryMetadata] = Field(default_factory=dict)

    @model_validator(mode="after")
    def check_categories(self):
        """Categories only make sense if we know which column they're in."""
        if not self.constraints or not all(self.constraints.values()):
            raise ValueError("A quantile test needs at least one constraint.")
        if self.group_by is None and set(self.constraints) != {None}:
            raise ValueError("Constraints have categories but no group_by.")
        if self.group_by is not None and None in self.constraints:
            raise ValueError(f"Every constraint needs a category from {self.group_by}.")
        if unknown := set(self.category_metadata) - set(self.constraints):
            raise ValueError(f"Categories have metadata but no constraints: {unknown}")
        return self

    @model_validator(mode="after")
    def check_provenance(self):
        """The provenance of a whole test is in its dbt config."""
        if provenance := ((self.config or {}).get("meta") or {}).get("provenance"):
            Provenance.model_validate(provenance)
        return self

    @classmethod
    def from_dbt(cls, table: str, column: str, definition: dict) -> QuantileTest:
        """Interpret the contents of a test in a dbt schema file."""
        arguments = dict(definition["arguments"])
        constraints = arguments.pop("constraints")
        if not isinstance(constraints, dict):
            constraints = {None: constraints}
        category_metadata = {}
        for category, contents in constraints.items():
            if isinstance(contents, dict):
                metadata = dict(contents)
                constraints = {**constraints, category: metadata.pop("quantiles", [])}
                category_metadata[category] = metadata
        other = {k: v for k, v in definition.items() if k != "arguments"}
        return cls.model_validate(
            {
                "table": table,
                "column": column,
                "constraints": constraints,
                "category_metadata": category_metadata,
                **other,
                **arguments,
            }
        )

    def to_dbt(self) -> dict[str, Any]:
        """Convert to the contents of a test in a dbt schema file."""
        constraints = {}
        for category, category_constraints in self.constraints.items():
            contents = [c.model_dump(exclude_none=True) for c in category_constraints]
            if category in self.category_metadata:
                metadata = self.category_metadata[category]
                if metadata := metadata.model_dump(exclude_defaults=True):
                    contents = {**metadata, "quantiles": contents}
            constraints[category] = contents
        arguments = {
            "weight_column": self.weight_column,
            "row_condition": self.row_condition,
            "group_by": self.group_by,
            "constraints": constraints if self.group_by else constraints[None],
        }
        definition = {
            "name": self.name,
            "description": self.description,
            "config": self.config,
            "arguments": {k: v for k, v in arguments.items() if v is not None},
        }
        return {k: v for k, v in definition.items() if v is not None}


def _iter_dbt_tables(schema: dict | None):
    """Iterate over all the source tables and models in a dbt schema."""
    for source in (schema or {}).get("sources") or []:
        yield from source.get("tables") or []
    yield from (schema or {}).get("models") or []


def _get_quantile_tests(schema: dict | None) -> list[QuantileTest]:
    return [
        QuantileTest.from_dbt(table["name"], column["name"], data_test[QUANTILE_TEST])
        for table in _iter_dbt_tables(schema)
        for column in table.get("columns") or []
        for data_test in column.get("data_tests") or []
        if isinstance(data_test, dict) and QUANTILE_TEST in data_test
    ]


def load_quantile_tests(dbt_root: Path) -> dict[Path, list[QuantileTest]]:
    """Read all of our quantile tests, organized by the file that defines them."""
    tests = {}
    for path in sorted((dbt_root / "schema_inputs").glob("**/schema.human.yml")):
        text = path.read_text()
        # Parsing YAML is slow, and most tables don't have any quantile tests.
        if QUANTILE_TEST in text:
            tests[path] = _get_quantile_tests(yaml.safe_load(text))
    return tests


def dbt_relation(table: str, dbt_root: Path, parquet_path: Path | None = None) -> str:
    """Get SQL that DuckDB can select from to read a PUDL table or dbt model.

    Some tests are on intermediate dbt models which only exist inside of dbt's own
    database, so we compile their (simple) SQL to read directly from the Parquet files.

    Args:
        table: Name of a PUDL table, or a dbt model like ``validate_ferc1__*``.
        dbt_root: The dbt project directory.
        parquet_path: Directory containing the PUDL Parquet outputs. Uses
            ``$PUDL_OUTPUT/parquet`` by default.
    """
    parquet_path = parquet_path or PudlPaths().parquet_path()
    if (single_file := parquet_path / f"{table}.parquet").exists():
        return f"read_parquet('{single_file}')"
    if (parquet_path / table).is_dir():
        return f"read_parquet('{parquet_path / table}/**/*.parquet')"
    if model_paths := list((dbt_root / "models").glob(f"**/{table}.sql")):

        def relation(*names: str) -> str:
            return dbt_relation(names[-1], dbt_root, parquet_path)

        # This makes SQL from a trusted file in this repository, not HTML.
        template = jinja2.Template(model_paths[0].read_text())  # noqa: S701
        return f"({template.render(source=relation, ref=relation)})"
    raise FileNotFoundError(f"No Parquet file or dbt model found for {table}.")


def weighted_distribution(
    relation: str,
    column: str,
    weight_column: str | None = None,
    group_by: str | None = None,
    row_condition: str | None = None,
) -> pl.DataFrame:
    """Summarize the weighted distribution of the values in a column, by category.

    Adding up the weights of all records with the same value preserves everything
    needed to calculate weighted quantiles, but typically requires far fewer rows. This
    means that the results can be reused to check many different constraints quickly.

    Records are selected in the same way as in the ``quantile_constraint_results`` dbt
    macro.

    Args:
        relation: SQL to select from. See :func:`dbt_relation`.
        column: Name of the numeric column to summarize.
        weight_column: Name of the numeric column to use as weights. If None, all
            records have equal weight.
        group_by: Name of the column containing the categories. If None, all
            records are in one category, which is null.
        row_condition: SQL expression selecting the records to include.

    Returns:
        A dataframe with one row per category and distinct value, sorted by both, and
        columns ``category``, ``value``, ``weight``, ``records``, and
        ``cumulative_weight``.
    """
    weight = f'"{weight_column}"' if weight_column else "1"
    category = f'"{group_by}"' if group_by else "NULL"
    condition = f"AND ({row_condition})" if row_condition else ""
    # The inputs come from our own schema files and the person running the query.
    query = f"""
        SELECT
            CAST({category} AS VARCHAR) AS category,
            CAST("{column}" AS DOUBLE) AS value,
            CAST(SUM({weight}) AS DOUBLE) AS weight,
            COUNT(*) AS records
        FROM {relation}
        WHERE ISFINITE(CAST("{column}" AS DOUBLE))
            AND ISFINITE(CAST({weight} AS DOUBLE))
            AND {weight} > 0
            {condition}
        GROUP BY ALL
    """  # noqa: S608
    with duckdb.connect() as con:
        distribution = con.sql(query).pl()
    if group_by:
        distribution = distribution.filter(pl.col("category").is_not_null())
    return distribution.sort("category", "value").with_columns(
        cumulative_weight=pl.col("weight").cum_sum().over("category")
    )


def select_category(distribution: pl.DataFrame, category: str | None) -> pl.DataFrame:
    """Select one category from the output of :func:`weighted_distribution`."""
    return distribution.filter(pl.col("category").eq_missing(pl.lit(category)))


def distribution_quantile(distribution: pl.DataFrame, quantile: float) -> float | None:
    """Get a quantile of a single category from :func:`weighted_distribution`.

    This uses the same definition as :func:`weighted_quantile`. Returns None if there
    is no data.
    """
    values = distribution_quantiles(distribution, [quantile])
    return values[0] if values else None


def distribution_quantiles(
    distribution: pl.DataFrame, quantiles: Sequence[float] | np.ndarray
) -> list[float]:
    """Get many quantiles at once, like :func:`distribution_quantile`.

    Returns an empty list if there is no data.
    """
    if distribution.is_empty():
        return []
    cumulative_weight = distribution["cumulative_weight"].to_numpy()
    idx = np.searchsorted(
        cumulative_weight, np.asarray(quantiles) * cumulative_weight[-1]
    )
    return distribution["value"].gather(idx.clip(max=len(distribution) - 1)).to_list()


def evaluate_quantile_constraints(
    distribution: pl.DataFrame,
    constraints: dict[str | None, list[QuantileConstraint]],
) -> pl.DataFrame:
    """Check whether a distribution satisfies a set of quantile constraints.

    Like the dbt test, a constraint on a category with no data does not pass.

    Args:
        distribution: The output of :func:`weighted_distribution`.
        constraints: The constraints on each category.

    Returns:
        A dataframe with one row per constraint, containing its ``category``,
        ``quantile``, ``quantile_value``, ``min_value``, ``max_value``, and whether it
        ``passes``.
    """
    results = []
    for category, category_constraints in constraints.items():
        category_distribution = select_category(distribution, category)
        for constraint in category_constraints:
            value = distribution_quantile(category_distribution, constraint.quantile)
            results.append(
                {
                    "category": category,
                    "quantile": constraint.quantile,
                    "quantile_value": value,
                    "min_value": constraint.min_value,
                    "max_value": constraint.max_value,
                    "passes": value is not None
                    and (constraint.min_value is None or value >= constraint.min_value)
                    and (constraint.max_value is None or value <= constraint.max_value),
                }
            )
    return pl.DataFrame(
        results,
        schema={
            "category": pl.String,
            "quantile": pl.Float64,
            "quantile_value": pl.Float64,
            "min_value": pl.Float64,
            "max_value": pl.Float64,
            "passes": pl.Boolean,
        },
    )


def edit_constraint_rows(rows: list[dict], edit: dict) -> list[dict]:
    """Add, change, or remove one row in a table of quantile constraints.

    Args:
        rows: The table, with one dictionary for each constraint. They have the same keys
            as :class:`QuantileConstraint`, and a ``category`` if there are categories.
        edit: What to do, with these keys:

            - ``action``: "add", "change" or "remove".
            - ``category`` and ``quantile``: Which constraint to edit. If the quantile is
              being changed, this is the old one.
            - ``row``: The constraint's position in the table when the user edited it, or
              None if it wasn't known. This is only necessary to tell apart constraints that
              have the same category and quantile, because it may be out of date.
            - ``changes``: The new values, if there are any.

    Returns:
        A new table. Each category's rows stay together, and new rows and rows that have a
        new quantile are placed so that quantiles go from low to high. If the constraint
        doesn't exist anymore, nothing changes.
    """
    rows = [dict(row) for row in rows]
    category = edit.get("category")
    matches = [
        i
        for i, row in enumerate(rows)
        if row.get("category") == category and row["quantile"] == edit["quantile"]
    ]
    changes = edit.get("changes", {})
    position = len(rows)
    if matches:
        position = edit["row"] if edit.get("row") in matches else matches[0]
        if edit["action"] == "remove":
            del rows[position]
            return rows
        rows[position].update(changes)
        if changes.get("quantile", edit["quantile"]) == edit["quantile"]:
            return rows
        new_row = rows.pop(position)
    elif edit["action"] == "add":
        new_row = {"quantile": edit["quantile"], **changes}
        if category is not None:
            new_row["category"] = category
    else:
        return rows

    same_category = [i for i, row in enumerate(rows) if row.get("category") == category]
    lower = [
        i for i in same_category if (rows[i]["quantile"] or 0) <= new_row["quantile"]
    ]
    if lower:
        position = lower[-1] + 1
    elif same_category:
        position = same_category[0]
    # Otherwise, it's the category's only row, so it stays put or goes at the end.
    rows.insert(position, new_row)
    return rows


def _node_lines(node: yaml.Node) -> tuple[int, int]:
    """Find the first line of a YAML node, and the line after its last line.

    PyYAML says that a block collection ends where the next token starts, which may be
    after some blank lines or comments, so look at the last scalar inside of it.
    """
    last = node
    while isinstance(last, yaml.CollectionNode) and last.value and not last.flow_style:
        last = last.value[-1]
        if isinstance(last, tuple):  # The key and value of a mapping
            last = last[1]
    end = last.end_mark
    return node.start_mark.line, end.line + (1 if end.column > 0 else 0)


def _get_yaml_value(node: yaml.Node, key: str) -> yaml.Node | None:
    """Get the node for the value of one key in a YAML mapping."""
    return next((value for name, value in node.value if name.value == key), None)


def _get_yaml_named_item(node: yaml.Node | None, name: str) -> yaml.Node | None:
    """Get the node for the item in a YAML list which has a given ``name``."""
    for item in node.value if node is not None else []:
        if (value := _get_yaml_value(item, "name")) is not None and value.value == name:
            return item
    return None


def _find_yaml_table(root: yaml.Node, table: str) -> yaml.Node:
    """Get the node for a source table or model in a dbt schema file."""
    sources = _get_yaml_value(root, "sources")
    table_lists = [
        _get_yaml_value(source, "tables")
        for source in (sources.value if sources else [])
    ]
    for tables in [*table_lists, _get_yaml_value(root, "models")]:
        if (node := _get_yaml_named_item(tables, table)) is not None:
            return node
    raise KeyError(f"{table} is not in this schema file.")


def _locate_quantile_test(
    schema_yaml: str, test: QuantileTest, position: int | None
) -> tuple[int, int, int, Any]:
    """Figure out where in a schema file to write a quantile test.

    Args:
        schema_yaml: The current contents of the file.
        test: The test to be written.
        position: Which of the column's existing quantile tests to replace. If None, add
            a new test.

    Returns:
        The range of lines to replace, how far to indent the new lines, and a function
        that wraps the test in whichever of its parents don't exist yet.
    """
    root = yaml.compose(schema_yaml, yaml.SafeLoader)
    if root is None:
        raise KeyError(f"{test.table} is not in this schema file, which is empty.")
    table = _find_yaml_table(root, test.table)
    columns = _get_yaml_value(table, "columns")
    column = _get_yaml_named_item(columns, test.column)
    data_tests = _get_yaml_value(column, "data_tests") if column else None

    if position is not None and data_tests is not None:
        quantile_nodes = [
            node
            for node in data_tests.value
            if isinstance(node, yaml.MappingNode)
            and _get_yaml_value(node, QUANTILE_TEST) is not None
        ]
        start, end = _node_lines(quantile_nodes[position])
        return start, end, data_tests.start_mark.column, lambda x: x

    # Append to the innermost element that already exists.
    if data_tests is not None:
        parent, wrap = data_tests, lambda x: x
    elif column is not None:
        parent, wrap = column, lambda x: {"data_tests": x}
    elif columns is not None:
        parent, wrap = columns, lambda x: [{"name": test.column, "data_tests": x}]
    else:
        parent = table
        wrap = lambda x: {"columns": [{"name": test.column, "data_tests": x}]}  # noqa: E731
    end = _node_lines(parent)[1]
    return end, end, parent.start_mark.column, wrap


def update_quantile_test_yaml(
    schema_yaml: str, test: QuantileTest, original: QuantileTest | None = None
) -> str:
    """Add or replace one quantile test in the text of a ``schema.human.yml`` file.

    These files are edited by people and contain comments, so change only the lines that
    define the test, rather than parsing and then rewriting the whole file.

    Args:
        schema_yaml: The current contents of the file.
        test: The new definition of the test.
        original: The existing test to replace. If None, add a new test.

    Returns:
        The new contents of the file.

    Raises:
        KeyError: If the table, or the original test, is not in the file.
        ValueError: If another test in the file already has the same name.
    """
    if test == original:
        return schema_yaml
    old_schema = yaml.safe_load(schema_yaml)
    expected = _get_quantile_tests(old_schema)
    if original is not None and original not in expected:
        raise KeyError(
            f"{original.name} isn't in the file, or was changed since it was read."
        )
    others = [t for t in expected if t != original]
    if test.name is not None and test.name in {t.name for t in others}:
        raise ValueError(f"There's already a quantile test named {test.name}.")

    position = None
    if original is None:
        expected.append(test)
    else:
        if (original.table, original.column) != (test.table, test.column):
            raise ValueError("Can't move a test to a different table or column.")
        position = [
            t for t in expected if (t.table, t.column) == (test.table, test.column)
        ].index(original)
        expected[expected.index(original)] = test

    start, end, indent, wrap = _locate_quantile_test(schema_yaml, test, position)
    new_lines = [
        " " * indent + line if line.strip() else line
        for line in _prettier_yaml_dumps(
            wrap([{QUANTILE_TEST: test.to_dbt()}])
        ).splitlines(keepends=True)
    ]
    lines = schema_yaml.splitlines(keepends=True)
    if not lines[-1].endswith("\n"):
        lines[-1] += "\n"
    new_yaml = "".join([*lines[:start], *new_lines, *lines[end:]])

    # Make sure that we changed this test and nothing else.
    new_schema = yaml.safe_load(new_yaml)
    actual = _get_quantile_tests(new_schema)
    if sorted(map(_describe_test, actual)) != sorted(
        map(_describe_test, expected)
    ) or _drop_quantile_tests(old_schema) != _drop_quantile_tests(new_schema):
        raise AssertionError(f"Failed to update {test.name} without other changes.")
    return new_yaml


def _describe_test(test: QuantileTest) -> str:
    """Get a string for comparing tests, which ignores how descriptions are wrapped."""
    data = test.model_dump()
    data["category_metadata"] = {
        category: metadata.model_dump()
        for category, metadata in sorted(test.category_metadata.items())
        if metadata != CategoryMetadata()
    }
    for item in [data, *data["category_metadata"].values()]:
        item["description"] = " ".join((item["description"] or "").split())
    return repr(data)


def _drop_quantile_tests(schema: dict) -> dict:
    """Remove quantile tests from a schema, and columns that have no other content."""
    schema = copy.deepcopy(schema)
    for table in _iter_dbt_tables(schema):
        columns = table.pop("columns", None) or []
        for column in columns:
            column["data_tests"] = [
                t
                for t in column.get("data_tests") or []
                if not (isinstance(t, dict) and QUANTILE_TEST in t)
            ]
        table["columns"] = [
            c for c in columns if set(c) != {"name", "data_tests"} or c["data_tests"]
        ]
    return schema


def read_human_schema(table: str, dbt_root: Path) -> tuple[Path, str]:
    """Find and read the ``schema.human.yml`` file for a PUDL table or dbt model.

    Returns:
        The path to the file, and its contents. If it doesn't exist yet, the contents
        are a minimal schema that a test can be added to.
    """
    models = dbt_root / "models"
    if not (matches := [*models.glob(f"*/*/{table}"), *models.glob(f"**/{table}.sql")]):
        raise FileNotFoundError(f"No dbt schema found for {table}.")
    table_dir = matches[0] if matches[0].is_dir() else matches[0].parent
    relative_dir = table_dir.relative_to(models)
    path = dbt_root / "schema_inputs" / relative_dir / "schema.human.yml"
    if path.exists() and (text := path.read_text()).strip():
        return path, text
    source = {"name": relative_dir.parts[0], "tables": [{"name": table_dir.name}]}
    return path, _prettier_yaml_dumps({"sources": [source]})


def _rounding_step(distribution: pl.DataFrame, max_step: float) -> float | None:
    """Find the largest power of 10 that most of the values are multiples of.

    Zeros are ignored, because they're a multiple of everything. Returns None if the
    values don't seem to be rounded.
    """
    nonzero = distribution.filter(pl.col("value") != 0)
    if nonzero.is_empty():
        return None
    values = nonzero["value"].to_numpy()
    records = nonzero["records"].to_numpy()
    largest = int(np.floor(np.log10(max_step)))
    for exponent in range(largest, largest - 6, -1):
        multiples = values / 10.0**exponent
        is_rounded = np.isclose(multiples, np.round(multiples), rtol=0, atol=1e-6)
        if records[is_rounded].sum() >= records.sum() / 2:
            return 10.0**exponent
    return None


def histogram_bin_edges(
    distribution: pl.DataFrame, low: float, high: float, log_scale: bool = False
) -> np.ndarray:
    """Choose histogram bins that suit the amount of data and how it was rounded.

    The number of bins across the bulk of the data (quantiles 0.005 to 0.995) comes from
    the Rice rule, and is limited to 10-80, so that small categories don't look noisy.

    If bins are narrower than the precision of rounded data, or not a multiple of it,
    some bins contain more of the possible values than others. This creates gaps and
    spikes that aren't really in the data. To avoid this, bins on a linear scale are a
    multiple of the rounding step wide, with edges halfway between the possible values.

    Args:
        distribution: A single category from :func:`weighted_distribution`.
        low: The lowest value to include. Must be positive if using a log scale.
        high: The highest value to include.
        log_scale: Whether to space the bins evenly on a log scale.

    Returns:
        Increasing bin edges, which cover at least the range from low to high.
    """
    n_records = distribution["records"].to_numpy().sum()
    n_bins = np.clip(2 * np.cbrt(n_records), 10, 80)
    bulk = [
        value
        for value in (distribution_quantile(distribution, q) for q in (0.005, 0.995))
        if value is not None and (value > 0 or not log_scale)
    ]
    if log_scale:
        bulk_width = np.log(bulk[1] / bulk[0]) if len(bulk) == 2 else 0
        width = max(bulk_width / n_bins, np.log(high / low) / 100)
        return np.geomspace(low, high, int(np.ceil(np.log(high / low) / width)) + 1)

    bulk_width = bulk[1] - bulk[0] if len(bulk) == 2 else 0
    width = max(bulk_width / n_bins, (high - low) / 100)
    offset = 0.0
    if step := _rounding_step(distribution, max_step=(high - low) / 20):
        # Allow for floating point error, so that exact multiples aren't rounded up.
        width = step * np.ceil(width / step - 1e-9)
        offset = step / 2
    first = np.floor((low + offset) / width)
    last = np.ceil((high + offset) / width)
    return np.arange(first, last + 1) * width - offset


def weighted_histogram(
    distribution: pl.DataFrame, bin_edges: Sequence[float] | np.ndarray
) -> np.ndarray:
    """Calculate the share of a category's total weight that falls in each bin.

    Values outside of the bins still count towards the total, so the shares only add up
    to 1 if the bins include all of the data.
    """
    counts, _ = np.histogram(
        distribution["value"].to_numpy(),
        bins=np.asarray(bin_edges),
        weights=distribution["weight"].to_numpy(),
    )
    total = distribution["weight"].sum()
    return counts / total if total else counts
