"""Weighted distributions of the values in a column, and statistics that describe them.

This also compares them to the constraints in our ``expect_quantile_constraints`` dbt tests,
which are defined in :mod:`pudl.validate.quantile_tests`.
"""

from collections.abc import Sequence
from pathlib import Path

import duckdb
import jinja2
import numpy as np
import polars as pl

from pudl.validate.quantile_tests import QuantileConstraint, QuantileTest
from pudl.workspace.setup import PudlPaths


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


def read_column_types(relation: str) -> dict[str, str]:
    """Get the DuckDB type of each column.

    Args:
        relation: SQL to select from. See :func:`dbt_relation`.
    """
    with duckdb.connect() as con:
        schema = con.sql(f"DESCRIBE SELECT * FROM {relation}")  # noqa: S608
        return {row[0]: row[1] for row in schema.fetchall()}


def weighted_distribution(
    relation: str,
    column: str,
    weight_column: str | None = None,
    group_by: str | None = None,
    row_condition: str | None = None,
    split_by: str | None = None,
    significant_digits: int | None = None,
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
        split_by: SQL expression that divides each category into parts, like
            ``year(report_date)``, for use with :mod:`pudl.validate.distribution_summaries`.
        significant_digits: Round the values, to get far fewer rows from huge tables.

    Returns:
        A dataframe with one row per category and distinct value, sorted by both, and
        columns ``category``, ``value``, ``weight``, ``records``, and
        ``cumulative_weight``. With ``split_by``, there's one row per category, value
        and ``part``. The cumulative weight is still for the whole category.
    """
    weight = f'"{weight_column}"' if weight_column else "1"
    category = f'"{group_by}"' if group_by else "NULL"
    condition = f"AND ({row_condition})" if row_condition else ""
    part = f"CAST({split_by} AS VARCHAR) AS part," if split_by else ""
    value = f'CAST("{column}" AS DOUBLE)'
    if significant_digits:
        # The number of decimal places depends on the size of the value. LOG10(0) fails.
        places = f"{significant_digits - 1} - CAST(FLOOR(LOG10(ABS({value}))) AS INT)"
        value = f"CASE WHEN {value} = 0 THEN 0 ELSE ROUND({value}, {places}) END"
    # The inputs come from our own schema files and the person running the query.
    query = f"""
        SELECT
            CAST({category} AS VARCHAR) AS category,
            {part}
            {value} AS value,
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
    order = ["category", "value", *(["part"] if split_by else [])]
    return distribution.sort(order).with_columns(
        cumulative_weight=pl.col("weight").cum_sum().over("category")
    )


def select_category(distribution: pl.DataFrame, category: str | None) -> pl.DataFrame:
    """Select one category from the output of :func:`weighted_distribution`."""
    return distribution.filter(pl.col("category").eq_missing(pl.lit(category)))


def distribution_quantile(distribution: pl.DataFrame, quantile: float) -> float | None:
    """Get a quantile of a single category from :func:`weighted_distribution`.

    The quantile is the smallest value for which at least that fraction of the total
    weight is at or below it. Returns None if there is no data.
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


def check_quantile_test(
    test: QuantileTest, dbt_root: Path, parquet_path: Path | None = None
) -> pl.DataFrame:
    """Read the data for a test, and check whether its constraints are satisfied.

    Returns:
        The output of :func:`evaluate_quantile_constraints`.
    """
    distribution = weighted_distribution(
        dbt_relation(test.table, dbt_root, parquet_path),
        test.column,
        test.weight_column,
        test.group_by,
        test.row_condition,
    )
    return evaluate_quantile_constraints(distribution, test.constraints)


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


def get_x_range(
    distribution: pl.DataFrame,
    results: pl.DataFrame,
    log_scale: bool = False,
    padding: float = 0.06,
) -> tuple[float, float]:
    """Show nearly all of the data, and all of the limits, but not extreme outliers.

    Args:
        distribution: A single category from :func:`weighted_distribution`.
        results: The results for that category from :func:`evaluate_quantile_constraints`.
        log_scale: Whether the x-axis has a log scale.
        padding: How much space to add on both sides, as a fraction of the range.
    """
    values = [distribution_quantile(distribution, q) for q in (0.005, 0.995)]
    for name in ("quantile_value", "min_value", "max_value"):
        values += results[name].drop_nulls().to_list()
    values = [v for v in values if v is not None and (v > 0 or not log_scale)]
    if not values:
        return (0.1, 1) if log_scale else (0, 1)
    low, high = min(values), max(values)
    if log_scale:
        margin = (high / low) ** padding if high > low else 1.5
        return low / margin, high * margin
    margin = padding * (high - low) or abs(high) * 0.1 or 1
    return low - margin, high + margin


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
