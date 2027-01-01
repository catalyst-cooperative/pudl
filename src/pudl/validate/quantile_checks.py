"""Checks of whether some limits on the quantiles of a column would work well.

Our ``expect_quantile_constraints`` dbt tests check the whole history of a column at
once. Good limits allow for normal variation, but fail if there are serious errors. To
find out whether they do, these functions change a distribution, and then check the
limits again with
:func:`pudl.validate.distributions.evaluate_quantile_constraints`.

Nearly everything here uses the distributions from
:func:`pudl.validate.distributions.weighted_distribution`, split into parts by year, or by
the company or place that they come from. Functions that change a distribution return
another one, so they can be combined.
"""

from collections.abc import Mapping
from functools import partial
from typing import Any

import numpy as np
import polars as pl

from pudl.validate.distribution_summaries import quantiles_by_part, share_of_weight
from pudl.validate.distributions import (
    evaluate_quantile_constraints,
    select_category,
)
from pudl.validate.quantile_tests import QuantileConstraint

Constraints = dict[str | None, list[QuantileConstraint]]

SCALE_FACTORS = (1.05, 1.1, 1.25, 1.5, 2, 3, 5, 10, 100, 1000)
"""How much too big or too small to make all of the values."""
ERROR_SHARES = (0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1)
"""How much of the data to make 10 times too big or too small."""
N_DRAWS = 100
"""How many random selections of years to try."""


def _accumulate(distribution: pl.DataFrame) -> pl.DataFrame:
    """Add up the weights again, after changing them. The values have to be in order."""
    return distribution.filter(pl.col("weight") > 0).with_columns(
        cumulative_weight=pl.col("weight").cum_sum().over("category")
    )


def _look_up_part(numbers: Mapping[str | None, float]) -> pl.Expr:
    """Get the number for each part, or null for the parts that don't have one."""
    return pl.col("part").replace_strict(
        list(numbers), pl.Series(numbers.values(), dtype=pl.Float64), default=None
    )


def reweight_parts(
    distribution: pl.DataFrame, multiples: Mapping[str | None, float]
) -> pl.DataFrame:
    """Make some parts of a distribution count more or less, like years.

    Args:
        distribution: A distribution that's split into parts.
        multiples: How many times to count each part. 0 leaves it out, and 2 is like having
            another part that's just like it. The others aren't changed.
    """
    multiple = _look_up_part(multiples).fill_null(1)
    return _accumulate(distribution.with_columns(weight=pl.col("weight") * multiple))


def simulate_errors(
    distribution: pl.DataFrame,
    factors: float | Mapping[str | None, float],
    share: float = 1,
) -> pl.DataFrame:
    """Make some values too big or too small.

    Args:
        distribution: The output of :func:`~pudl.validate.distributions.weighted_distribution`.
        factors: What to multiply all of the values by, or the values in each part, like
            one year. Parts that aren't included don't change.
        share: How much of the weight at every value to change, in the parts that do.
    """
    is_split = isinstance(factors, Mapping)
    factor = _look_up_part(factors) if is_split else pl.lit(factors, pl.Float64)
    weight, is_wrong = pl.col("weight"), pl.col("factor").is_not_null()
    data = distribution.with_columns(factor=factor)
    wrong = data.filter(is_wrong).with_columns(
        value=pl.col("value") * pl.col("factor"), weight=weight * share
    )
    right = data.with_columns(
        weight=pl.when(is_wrong).then(weight * (1 - share)).otherwise(weight)
    )
    both = pl.concat([right, wrong]).drop("factor")
    return _accumulate(both.sort("category", "value"))


def sample_parts(
    distribution: pl.DataFrame,
    constraints: Constraints,
    n_parts: int | None = None,
    n_draws: int = N_DRAWS,
    seed: int = 0,
) -> pl.DataFrame:
    """Check the constraints on random selections of the parts of a distribution.

    This shows how much the quantiles depend on which years, for example, are included. If
    they vary a lot, narrow limits won't last.

    Args:
        distribution: A distribution that's split into parts.
        constraints: The constraints on each category.
        n_parts: How many different parts to include in each selection. By default, it's
            half of the parts that the category has, because some categories have a much
            shorter history than the rest of the table.
        n_draws: How many selections to make.
        seed: Always make the same selections for the same seed.

    Returns:
        The output of :func:`~pudl.validate.distributions.evaluate_quantile_constraints` for each
        ``draw``, and a list of the parts that were ``drawn``.
    """
    rng = np.random.default_rng(seed)
    results = [
        evaluate_quantile_constraints(distribution, {}).with_columns(
            draw=pl.lit(None, pl.Int64), drawn=pl.lit(None, pl.List(pl.String))
        )
    ]
    for category, limits in constraints.items():
        data = select_category(distribution, category)
        parts = data["part"].unique().sort().to_list()
        n_drawn = min(n_parts or max(len(parts) // 2, 1), len(parts))
        for draw in range(n_draws if parts else 0):
            chosen = rng.choice(len(parts), n_drawn, replace=False)
            drawn = [parts[i] for i in sorted(chosen)]
            is_drawn = pl.col("part").is_in(drawn, nulls_equal=True)
            results.append(
                evaluate_quantile_constraints(
                    _accumulate(data.filter(is_drawn)), {category: limits}
                ).with_columns(
                    draw=pl.lit(draw, pl.Int64),
                    drawn=pl.lit(drawn, pl.List(pl.String)),
                )
            )
    return pl.concat(results)


def leave_one_out(
    distribution: pl.DataFrame, constraints: Constraints, n_parts: int | None = None
) -> pl.DataFrame:
    """Check whether the constraints still pass if any one part of the data is missing.

    Args:
        distribution: A distribution that's split into parts.
        constraints: The constraints on each category.
        n_parts: Only leave out this many of the parts, the ones with the most weight.

    Returns:
        The output of :func:`~pudl.validate.distributions.evaluate_quantile_constraints` for each
        part that's ``left_out``, and its ``share`` of the category's weight.
    """
    shares = quantiles_by_part(distribution, []).sort("share", descending=True)
    results = []
    for category, category_constraints in constraints.items():
        data = select_category(distribution, category)
        parts = select_category(shares, category).filter(pl.col("share") < 1)
        for part, share in parts.head(n_parts or len(parts))["part", "share"].rows():
            others = reweight_parts(data, {part: 0})
            results.append(
                evaluate_quantile_constraints(
                    others, {category: category_constraints}
                ).with_columns(
                    left_out=pl.lit(part, pl.String), share=pl.lit(share, pl.Float64)
                )
            )
    if results:
        return pl.concat(results)
    return evaluate_quantile_constraints(distribution, {}).with_columns(
        left_out=pl.lit(None, pl.String), share=pl.lit(None, pl.Float64)
    )


def recent_full_years(by_year: pl.DataFrame, n_years: int = 3) -> list[str]:
    """Find the most recent years, without the last one if it isn't complete.

    The last year counts as incomplete if it has less than 80% as many records as the
    year before it.
    """
    records = by_year.group_by("part").agg(pl.col("records").sum()).drop_nulls("part")
    years = dict(records.sort("part").rows())
    names = list(years)
    if len(names) > 1 and years[names[-1]] < 0.8 * years[names[-2]]:
        names.pop()
    return names[-n_years:]


def project_forward(
    by_year: pl.DataFrame, n_years: int = 3, n_recent: int = 3
) -> pl.DataFrame:
    """Add more years that are like the most recent ones.

    If the constraints don't pass for the result, then the test may start failing soon even
    if nothing is wrong. We don't look far ahead, because real changes are hard to predict,
    and it's fine to update a test every few years.

    Args:
        by_year: A distribution whose parts are years.
        n_years: How many years to add.
        n_recent: How many of the most recent full years they should resemble.
    """
    recent = recent_full_years(by_year, n_recent)
    n_copies = n_years / max(len(recent), 1)
    return reweight_parts(by_year, dict.fromkeys(recent, 1 + n_copies))


def split_constraint(constraint: QuantileConstraint) -> dict[str, QuantileConstraint]:
    """Separate a constraint into one with only a minimum, and one with only a maximum."""
    return {
        name: QuantileConstraint(quantile=constraint.quantile, **{name: limit})
        for name in ("min_value", "max_value")
        if (limit := getattr(constraint, name)) is not None
    }


def _fails(
    distribution: pl.DataFrame,
    constraints: Constraints,
    factors: float | Mapping[str | None, float] = 1,
    share: float = 1,
) -> bool:
    """Check whether any limits fail with some errors. See :func:`simulate_errors`."""
    wrong = simulate_errors(distribution, factors, share)
    return not evaluate_quantile_constraints(wrong, constraints)["passes"].all()


def describe_limits(by_year: pl.DataFrame, constraints: Constraints) -> pl.DataFrame:
    """Find out what each limit does by itself.

    Args:
        by_year: A distribution whose parts are years.
        constraints: The constraints on each category.

    Returns:
        A dataframe with one row per limit, containing the ``category``, ``quantile``,
        whether it's a ``min_value`` or ``max_value``, and the ``value`` of the limit. It
        has these other columns:

        - ``passes``: Whether it passes now.
        - ``too_big`` and ``too_small``: The smallest of :data:`SCALE_FACTORS` that makes it
          fail, if every value is multiplied or divided by it. Null if none do.
        - ``wrong_sign``: Whether it fails if all of the values have the wrong sign. Null if
          less than 1% of the weight has negative values, because then that's not a
          plausible error.
        - ``share_below``: The share of the weight that's at or below the limit.
        - ``lowest_year`` and ``highest_year``: The smallest and largest share of a single
          year that's at or below the limit.
    """
    rows = []
    for category, category_constraints in constraints.items():
        data = select_category(by_year, category)
        negative, _ = share_of_weight(data, pl.col("value") < 0)
        for constraint in category_constraints:
            for name, limit in split_constraint(constraint).items():
                fails = partial(_fails, data, {category: [limit]})
                value = getattr(limit, name)
                below, yearly = share_of_weight(data, pl.col("value") <= value)
                rows.append(
                    {
                        "category": category,
                        "quantile": limit.quantile,
                        "limit": name,
                        "value": value,
                        "passes": not fails(),
                        "too_big": next((f for f in SCALE_FACTORS if fails(f)), None),
                        "too_small": next(
                            (f for f in SCALE_FACTORS if fails(1 / f)), None
                        ),
                        "wrong_sign": fails(-1) if (negative or 0) >= 0.01 else None,
                        "share_below": below,
                        "lowest_year": yearly.min(),
                        "highest_year": yearly.max(),
                    }
                )
    return pl.DataFrame(
        rows,
        schema={
            "category": pl.String,
            "quantile": pl.Float64,
            "limit": pl.String,
            "value": pl.Float64,
            "passes": pl.Boolean,
            "too_big": pl.Float64,
            "too_small": pl.Float64,
            "wrong_sign": pl.Boolean,
            "share_below": pl.Float64,
            "lowest_year": pl.Float64,
            "highest_year": pl.Float64,
        },
    )


def find_bad_limits(limits: pl.DataFrame) -> list[str]:
    """Explain which limits already fail, and which ones never could.

    A limit that can't fail looks like a test, but doesn't check anything. For example, no
    error makes the 5th percentile of a column that's mostly zeros go below 0.

    Args:
        limits: The output of :func:`describe_limits`.
    """
    problems = []
    for row in limits.to_dicts():
        where = f"{row['category']}: " if row["category"] is not None else ""
        name = f"the {row['limit']} of {row['value']:g} on quantile {row['quantile']:g}"
        if row["share_below"] is None:
            problems.append(f"{where}{name} has no data to check.")
        elif not row["passes"]:
            problems.append(
                f"{where}{name} already fails. A new test should pass with the current data."
            )
        elif not (row["too_big"] or row["too_small"] or row["wrong_sign"]):
            problems.append(
                f"{where}{name} can never fail, even if every value is "
                f"{SCALE_FACTORS[-1]:,} times too big or too small. Remove it, or use a "
                "quantile where the value isn't 0."
            )
    return problems


def measure_sensitivity(
    by_year: pl.DataFrame, constraints: Constraints, limits: pl.DataFrame
) -> pl.DataFrame:
    """Find the smallest errors that the constraints on each category would catch.

    Args:
        by_year: A distribution whose parts are years.
        constraints: The constraints on each category.
        limits: The output of :func:`describe_limits` for the same data and constraints.

    Returns:
        A dataframe with one row per category. Everything is null if its constraints
        already fail. It has these columns:

        - ``all_too_big`` and ``all_too_small``: The smallest of :data:`SCALE_FACTORS` that's
          caught if every value is multiplied or divided by it. Null if none are.
        - ``share_10x_too_big`` and ``share_10x_too_small``: The smallest of
          :data:`ERROR_SHARES` that's caught if that much of the data is wrong. Null if
          none are.
        - ``years``: The number of years of data.
        - ``years_10x_too_big_missed`` and ``years_10x_too_small_missed``: The number of
          years which could be entirely wrong without being noticed.
    """
    rows: list[dict[str, Any]] = []
    for category, category_constraints in constraints.items():
        data = select_category(by_year, category)
        its_limits = select_category(limits, category)
        if data.is_empty() or not its_limits["passes"].all():
            rows.append({"category": category})
            continue
        fails = partial(_fails, data, {category: category_constraints})
        years = data["part"].drop_nulls().unique().to_list()
        rows.append(
            {
                "category": category,
                # The constraints catch an error if any one of their limits does.
                "all_too_big": its_limits["too_big"].min(),
                "all_too_small": its_limits["too_small"].min(),
                "share_10x_too_big": next(
                    (s for s in ERROR_SHARES if fails(10, s)), None
                ),
                "share_10x_too_small": next(
                    (s for s in ERROR_SHARES if fails(0.1, s)), None
                ),
                "years": len(years),
                "years_10x_too_big_missed": sum(not fails({y: 10}) for y in years),
                "years_10x_too_small_missed": sum(not fails({y: 0.1}) for y in years),
            }
        )
    return pl.DataFrame(
        rows,
        schema={
            "category": pl.String,
            "all_too_big": pl.Float64,
            "all_too_small": pl.Float64,
            "share_10x_too_big": pl.Float64,
            "share_10x_too_small": pl.Float64,
            "years": pl.Int64,
            "years_10x_too_big_missed": pl.Int64,
            "years_10x_too_small_missed": pl.Int64,
        },
    )
