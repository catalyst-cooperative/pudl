"""Bespoke data quality checking utilities for PUDL data.

This module contains Python-implemented data quality checks that are either too
complex to express in SQL for dbt, or that need to be called from outside the Dagster
context. Add validation functions here when they are meant to be reused across multiple
asset checks, or when they don't cleanly apply to an individual asset.
"""

import re
from pathlib import Path
from typing import Annotated, Any, Literal

import numpy as np
import pandas as pd
import yaml
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

import pudl.logging_helpers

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


def weighted_quantile(data: pd.Series, weights: pd.Series, quantile: float) -> float:
    """Calculate the weighted quantile of a Series or DataFrame column.

    This function allows us to take two columns from a :class:`pandas.DataFrame` one of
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
        no values in the data, return :mod:`numpy.nan`.
    """
    if (quantile < 0) or (quantile > 1):
        raise ValueError("quantile must have a value between 0 and 1.")
    if len(data) != len(weights):
        raise ValueError("data and weights must have the same length")
    df = (
        pd.DataFrame({"data": data, "weights": weights})
        .replace([np.inf, -np.inf], np.nan)
        .dropna()
        .query("weights > 0")
        .sort_values(by="data")
    )
    if df.empty:
        return np.nan

    cumulative_weight = df["weights"].to_numpy(dtype=float).cumsum()
    idx = np.searchsorted(cumulative_weight, quantile * cumulative_weight[-1])
    # Floating point error can put the threshold just beyond the last record.
    return float(df["data"].iloc[min(idx, len(df) - 1)])


################################################################################
# The expect_quantile_constraints dbt tests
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
