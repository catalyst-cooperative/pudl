"""What we need to know about a table before looking at the values in one of its columns.

This finds the columns that say when and where each record comes from, what our metadata
says about the columns and codes, and which records a quantile test would ignore.
"""

import re
from collections.abc import Collection

import duckdb
import pandas as pd
import polars as pl

from pudl.metadata.classes import Resource, find_resource
from pudl.metadata.codes import CODE_METADATA
from pudl.validate.quantile_tests import QuantileTest

ENTITY_NAME = re.compile(r"(^|_)(id|name|state|county|region|place)(_|$)")
"""Columns that could say which company, facility or place a record comes from."""
NOT_ENTITY_NAME = re.compile(
    r"^(record|report|filing|row)_id|(^|_)(code|date|year|month|hour)(_|$)"
)
HUGE_TABLE = 10_000_000
"""Round the values from tables with more records than this."""


def choose_digits(relation: str) -> int | None:
    """Decide whether a table is so large that we should round its values."""
    with duckdb.connect() as con:
        count = con.sql(f"SELECT COUNT(*) FROM {relation}")  # noqa: S608
        return 4 if count.fetchall()[0][0] > HUGE_TABLE else None


def choose_year(column_types: dict[str, str]) -> str | None:
    """Choose a SQL expression for the year that each record is about.

    Args:
        column_types: The DuckDB type of each column in the table.
    """
    if "report_year" in column_types:
        return "report_year"
    dates = [
        name
        for name, dtype in column_types.items()
        if dtype.startswith(("DATE", "TIMESTAMP"))
    ]
    # Tables can have other dates, like when something opened.
    dates.sort(key=lambda name: name not in ("report_date", "datetime_utc"))
    return f"year({dates[0]})" if dates else None


def list_entities(
    column_types: dict[str, str],
    resource: Resource | None = None,
    group_by: str | None = None,
) -> list[str]:
    """List the columns that say which company, facility or place a record is from.

    The best ones are first. Those are in the table's primary key, followed by references to
    other tables. Codes from the primary key are last, because they aren't IDs or names.

    Args:
        column_types: The DuckDB type of each column in the table.
        resource: The metadata of the table, if it has any.
        group_by: The column with the categories, which has to be a different one.
    """
    keys = list(resource.schema.primary_key) if resource else []
    references = [
        name
        for key in (resource.schema.foreign_keys if resource else [])
        if "__codes_" not in key.reference.resource
        for name in key.fields
    ]
    possible = [
        name
        for name in dict.fromkeys([*keys, *references, *column_types])
        if name != group_by and re.search("CHAR|INT|ENUM", column_types.get(name, ""))
    ]
    named = [
        name
        for name in possible
        if ENTITY_NAME.search(name) and not NOT_ENTITY_NAME.search(name)
    ]
    # A company's ID is more specific than its state.
    named.sort(key=lambda name: "_id" not in name)
    codes = [n for n in possible if n in keys and "INT" not in column_types[n]]
    return list(dict.fromkeys([*named, *codes]))


def choose_entity(
    column_types: dict[str, str],
    resource: Resource | None = None,
    group_by: str | None = None,
) -> str | None:
    """Choose the best column from :func:`list_entities`, if there are any."""
    return next(iter(list_entities(column_types, resource, group_by)), None)


def find_names(relation: str, entity: str, columns: Collection[str]) -> dict[str, str]:
    """Get the usual name of each entity, if there's a column of names like its IDs."""
    name = re.sub(r"(^|_)id(_|$)", r"\1name\2", entity)
    if name == entity or name not in columns:
        return {}
    query = f"""
        SELECT CAST("{entity}" AS VARCHAR), MODE(CAST("{name}" AS VARCHAR))
        FROM {relation} GROUP BY 1
    """  # noqa: S608
    with duckdb.connect() as con:
        return {
            key: f"{key} ({name})" for key, name in con.sql(query).fetchall() if name
        }


def find_metadata(table: str) -> Resource | None:
    """Get the metadata of a table. Returns None if it's a dbt model instead."""
    try:
        return find_resource(table)
    except KeyError, ValueError:
        return None


def describe_columns(
    resource: Resource | None, columns: Collection[str | None]
) -> pl.DataFrame:
    """Get the unit and description of some columns from our metadata."""
    fields = resource.schema.fields if resource else []
    return pl.DataFrame(
        [(f.name, f.unit, f.description) for f in fields if f.name in columns],
        schema={"column": pl.String, "unit": pl.String, "description": pl.String},
        orient="row",
    )


def is_money(resource: Resource | None, column: str) -> bool:
    """Check whether a column is a price, cost or other amount of money."""
    fields = resource.schema.fields if resource else []
    return any(f.name == column and (f.unit or "").startswith("USD") for f in fields)


def _find_codes(resource: Resource | None, column: str | None) -> pd.DataFrame | None:
    """Find the table that explains a column's codes, if it refers to one."""
    for key in resource.schema.foreign_keys if resource else []:
        if key.fields == [column] and key.reference.resource in CODE_METADATA:
            return CODE_METADATA[key.reference.resource]["df"].astype("string")
    return None


def describe_codes(
    resource: Resource | None, column: str | None, codes: Collection[str | None]
) -> pl.DataFrame:
    """Look up some codes, if a column refers to one of our tables of codes.

    Returns:
        Everything in the table of codes, without any columns that are entirely null.
    """
    if (table := _find_codes(resource, column)) is None:
        return pl.DataFrame()
    meanings = pl.from_pandas(table[table["code"].isin(codes)])
    return meanings.select(name for name in meanings.columns if meanings[name].count())


def get_code_names(table: str, column: str | None) -> dict[str, dict[str, str]]:
    """Get the ``label`` and ``description`` of each code that a column can have.

    Returns:
        An empty dictionary if the column doesn't refer to one of our tables of codes.
    """
    if (codes := _find_codes(find_metadata(table), column)) is None:
        return {}
    # Some tables of codes only have descriptions.
    labels = codes.get("label", codes["description"]).fillna(codes["description"])
    return {
        code: {"label": str(label).replace("_", " "), "description": str(description)}
        for code, label, description in zip(
            codes["code"], labels, codes["description"], strict=True
        )
    }


def count_unusual_values(
    relation: str, column: str, weight_column: str | None, group_by: str | None
) -> pl.DataFrame:
    """Count the values that could mean something other than what they say.

    Args:
        relation: SQL to select from. See :func:`~pudl.validate.distributions.dbt_relation`.
        column: The column that's being tested.
        weight_column: The column with the weights.
        group_by: The column with the categories.

    Returns:
        A dataframe with one row per category, containing the number of ``records``, and how
        many are ``null``, ``infinite``, ``negative`` or ``zero``. ``unusable_weight`` is
        how many have a weight that's null, zero or negative. The tests ignore those, and
        values that are null or infinite.
    """
    value = f'CAST("{column}" AS DOUBLE)'
    weight = f'CAST("{weight_column}" AS DOUBLE)' if weight_column else "1.0"
    category = f'"{group_by}"' if group_by else "NULL"
    query = f"""
        SELECT
            CAST({category} AS VARCHAR) AS category,
            COUNT(*) AS records,
            COUNT(*) FILTER ({value} IS NULL OR ISNAN({value})) AS "null",
            COUNT(*) FILTER (ISINF({value})) AS infinite,
            COUNT(*) FILTER (ISFINITE({value}) AND {value} < 0) AS negative,
            COUNT(*) FILTER ({value} = 0) AS zero,
            COUNT(*) FILTER (({weight} > 0 AND ISFINITE({weight})) IS NOT TRUE)
                AS unusable_weight
        FROM {relation}
        GROUP BY ALL
        ORDER BY records DESC, category
    """  # noqa: S608
    with duckdb.connect() as con:
        return con.sql(query).pl()


def find_hidden_errors(
    test: QuantileTest, relation: str, categories: Collection[str | None]
) -> pl.DataFrame:
    """Check whether errors in the data would change which records a test includes.

    A row condition like ``x > 0.05`` leaves out more records if the values of ``x`` are 10x
    too small, so the test might not notice. ``x <> 0`` doesn't have that problem.

    Args:
        test: The test to check.
        relation: SQL to select from. See :func:`~pudl.validate.distributions.dbt_relation`.
        categories: Only count records in these categories.

    Returns:
        A dataframe with one row for each kind of ``error`` that would change what's
        included, and the number of ``records_now`` and ``records_then``.
    """
    category = f'"{test.group_by}"' if test.group_by else "NULL"
    condition = test.row_condition or "TRUE"

    def count(source: str) -> int:
        counts = con.sql(f"""
            SELECT CAST({category} AS VARCHAR) AS category, COUNT(*) AS records
            FROM {source} WHERE {condition} GROUP BY ALL
        """).pl()  # noqa: S608
        shown = pl.col("category").is_in(list(categories), nulls_equal=True)
        return counts.filter(shown)["records"].sum()

    rows = []
    with duckdb.connect() as con:
        for column in (test.column, test.weight_column):
            if not column or not re.search(rf"\b{re.escape(column)}\b", condition):
                continue
            now = count(relation)
            for factor, change in ((10, "10x too big"), (0.1, "10x too small")):
                value = f'CAST("{column}" AS DOUBLE) * {factor} AS "{column}"'
                then = count(f"(SELECT * REPLACE ({value}) FROM {relation})")  # noqa: S608
                if then != now:
                    rows.append((f"{column} is {change}", now, then))
    return pl.DataFrame(
        rows,
        schema={"error": pl.String, "records_now": pl.Int64, "records_then": pl.Int64},
        orient="row",
    )
