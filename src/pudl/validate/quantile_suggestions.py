"""Suggest limits for the quantiles of a column, based on how much they normally vary.

The suggestions are only a starting point. They can't tell whether the data is right, or
which quantiles are worth testing.
"""

import math
from collections.abc import Sequence

import polars as pl

from pudl.validate.distributions import evaluate_quantile_constraints
from pudl.validate.quantile_checks import Constraints, sample_parts
from pudl.validate.quantile_tests import QuantileConstraint

DEFAULT_MARGIN = 0.25
"""How far suggested limits are from the values in random halves of the years.

It's a share of the range of those values. To choose it, we suggested limits for about 100
columns using only the data up to some year, and then checked them with three more years.
With this margin 0.6% of the limits failed, compared to 3% without one.
"""
MONEY_MARGIN = 0.5
"""Like :data:`DEFAULT_MARGIN`, for prices and costs, which change more.

0.9% of their limits failed, compared to 1.5% with the default and 5% without one.
"""
MIN_MARGIN = 0.03
"""Leave at least this much room, as a share of the value, even if it hardly varies."""
MIN_YEARS = 4
"""Don't suggest limits if there are fewer years than this."""


def suggest_limit(
    edge: float, spread: float, margin: float, is_max: bool
) -> float | None:
    """Suggest a round number that's a little beyond the normal values of a quantile.

    Args:
        edge: The lowest normal value for a minimum, or the highest one for a maximum.
        spread: The difference between the highest and lowest normal values.
        margin: How much room to leave, as a share of the spread.
        is_max: Whether to suggest a maximum instead of a minimum.

    Returns:
        The limit. None if the edge is 0, because then we can't tell how much is a lot, or
        if values would have to be over 10 times too small to reach the limit.
    """
    if edge == 0:
        return None
    room = margin * spread + MIN_MARGIN * abs(edge)
    if (edge > 0) == is_max:
        limit = edge + math.copysign(room, edge)
    else:
        # Divide instead of subtracting, so that limits never get to zero, and allow the
        # same factor in both directions.
        factor = 1 + room / abs(edge)
        if factor > 10:
            return None
        limit = edge / factor
    # Round to a multiple of 1, 2 or 5 times a power of 10, without using up the room.
    precision = min(abs(limit - edge) / 2, abs(limit))
    power = 10 ** math.floor(math.log10(precision))
    step = max(n * power for n in (1, 2, 5) if n == 1 or n * power <= precision)
    return float(f"{round(limit / step) * step:.10g}")


def sample_halves(
    by_year: pl.DataFrame, constraints: Constraints, margin: float = DEFAULT_MARGIN
) -> pl.DataFrame:
    """Find how much quantiles vary between random halves of the years, and suggest limits.

    The suggestions only depend on the quantiles, not on the limits that they have now.

    Args:
        by_year: A distribution whose parts are years.
        constraints: The constraints on each category. See :func:`any_value` if there are
            only quantiles so far.
        margin: How much room to leave, as a share of the range of values.

    Returns:
        A dataframe with one row per constraint, containing its ``category``,
        ``quantile``, ``min_value``, ``max_value``, and:

        - ``years``: The number of years that the category has. Half are used at a time.
        - ``now``: The value of the quantile with all of the years.
        - ``lowest`` and ``highest``: The range of its values in the random halves.
        - ``passes``: The share of the halves where the constraint passes.
        - ``suggested_min`` and ``suggested_max``: See :func:`suggest_limit`. Null if there
          are fewer than :data:`MIN_YEARS`.
    """
    key = ["category", "quantile", "min_value", "max_value"]
    value = pl.col("quantile_value")
    years = by_year.group_by("category").agg(years=pl.col("part").n_unique())
    halves = (
        sample_parts(by_year, constraints)
        .group_by(key)
        .agg(lowest=value.min(), highest=value.max(), passes=pl.col("passes").mean())
    )
    now = evaluate_quantile_constraints(by_year, constraints).drop("passes")
    result = (
        now.rename({"quantile_value": "now"})
        .join(years, on="category", how="left", nulls_equal=True)
        .join(halves, on=key, how="left", nulls_equal=True)
        .sort("category", "quantile")
    )
    suggestions = []
    for row in result.to_dicts():
        low, high = row["lowest"], row["highest"]
        enough = (row["years"] or 0) >= MIN_YEARS
        suggestions.append(
            {
                f"suggested_{name}": suggest_limit(
                    edge, high - low, margin, is_max=name == "max"
                )
                if enough
                else None
                for name, edge in (("min", low), ("max", high))
            }
        )
    schema = {"suggested_min": pl.Float64, "suggested_max": pl.Float64}
    return pl.concat(
        [
            result.select(*key, "years", "now", "lowest", "highest", "passes"),
            pl.DataFrame(suggestions, schema=schema),
        ],
        how="horizontal",
    )


def any_value(
    categories: Sequence[str | None], quantiles: Sequence[float]
) -> Constraints:
    """Make constraints that always pass, to look at quantiles without any limits."""
    return {
        category: [
            QuantileConstraint(quantile=q, min_value=-math.inf) for q in quantiles
        ]
        for category in categories
    }
