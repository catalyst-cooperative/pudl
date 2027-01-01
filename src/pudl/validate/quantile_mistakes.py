"""How common mistakes in the data have to be before some limits on its quantiles fail.

:func:`pudl.validate.quantile_checks.simulate_errors` can show whether a test would notice
one particular mistake. These functions calculate where the limits start to fail instead,
for mistakes of any size, without having to simulate each one.
"""

from collections.abc import Mapping, Sequence

import numpy as np
import polars as pl

from pudl.validate.quantile_checks import split_constraint
from pudl.validate.quantile_tests import QuantileConstraint


def summarize_mistakes(
    by_year: pl.DataFrame, mistakes: Mapping[str, float], share: float = 1
) -> tuple[dict[str, float], float]:
    """Find the average size of some mistakes, and how much of the weight they affect.

    Args:
        by_year: One category of a distribution, split into years.
        mistakes: What the values in each wrong year are multiplied by.
        share: How much of the weight in those years is wrong.

    Returns:
        The average size of the mistakes that are "too small" and "too big", if there are any,
        and the share of all of the weight that's wrong. Since mistakes multiply the values,
        the average is a geometric mean, weighted by how much weight is in each year. The
        "wrong sign" isn't a size, so that's only included, as 1, if there's nothing else.
    """
    weights = dict(by_year.group_by("part").agg(pl.col("weight").sum()).rows())
    total = sum(weights.values()) or 1
    sizes = {}
    for name, factors in {
        "too small": {year: f for year, f in mistakes.items() if 0 < f < 1},
        "too big": {year: f for year, f in mistakes.items() if f > 1},
    }.items():
        # Years might not have any data in this category.
        weight = sum(weights.get(year, 0) for year in factors)
        if not weight:
            continue
        if len(set(factors.values())) == 1:  # Avoid rounding errors.
            sizes[name] = float(next(iter(factors.values())))
        else:
            logs = sum(np.log(f) * weights.get(year, 0) for year, f in factors.items())
            sizes[name] = float(np.exp(logs / weight))
    wrong = sum(weights.get(year, 0) for year, f in mistakes.items() if f != 1)
    if wrong and not sizes:
        sizes["wrong sign"] = 1.0
    return sizes, share * wrong / total


def find_passing_shares(
    by_year: pl.DataFrame,
    constraints: list[QuantileConstraint],
    sizes: Sequence[float],
    mistakes: Mapping[str, float] | None = None,
    share: float = 1,
) -> pl.DataFrame:
    """Find how much of the data can be wrong while each limit still passes.

    Without any ``mistakes``, this assumes that the wrong records are otherwise like the rest
    of the data. But years can be very different from each other, so if we know which ones are
    wrong, there are two stages:

    1. All of the ``mistakes`` get more common together, until they affect as much of the data
       as :func:`summarize_mistakes` says. At that point, this always agrees with
       :func:`simulate_errors`.
    2. The same kind of mistake spreads to the rest of the data.

    When some values are multiplied by ``f``, the weight at or below a limit changes from what
    was below ``limit`` to what was below ``limit / f``. In each stage, that's proportional to
    how many of them are wrong, so we can solve for the share where it crosses the quantile.

    Args:
        by_year: One category of a distribution, split into years.
        constraints: The constraints on that category.
        sizes: What to multiply the wrong values by. These all have to be at least 1, or all
            be between 0 and 1.
        mistakes: What the values in each wrong year are multiplied by. The ones in the same
            direction as ``sizes`` get bigger or smaller together, so that their average is
            each of the ``sizes``. Any others stay the same. If they're all in the other
            direction, this uses the opposite mistakes, like 0.1 instead of 10.
        share: How much of the weight is wrong in the years that have mistakes.

    Returns:
        A dataframe with one row per limit, size and stage, containing the ``quantile``,
        whether it's a ``min_value`` or ``max_value``, the ``value`` of the limit, the
        ``factor``, the shares where the stage starts and ends (``stage_from`` and
        ``stage_to``), and the range of shares in that stage that pass (``pass_from`` and
        ``pass_to``). Those are the same if none of them do.
    """
    factors = np.asarray(sizes, dtype=float)
    is_too_big = bool((factors > 1).any())
    mistakes = {year: f for year, f in (mistakes or {}).items() if f != 1}
    varied = {y: f for y, f in mistakes.items() if f > 0 and (f > 1) == is_too_big}
    if not varied:
        varied = {year: 1 / f for year, f in mistakes.items() if f > 0}
        mistakes |= varied
    # Keep the ratios between the sizes of the mistakes on a log scale.
    averages, _ = summarize_mistakes(by_year, varied)
    powers = 1.0
    if averages:
        powers = np.log(factors) / np.log(next(iter(averages.values())))
    total = by_year["weight"].sum() or 1

    def summarize(data: pl.DataFrame) -> tuple[np.ndarray, np.ndarray]:
        """Get the values, and the share of all of the weight that's below each one."""
        data = data.sort("value")
        cumulative = np.cumsum(data["weight"].to_numpy()) / total
        return data["value"].to_numpy(), np.concatenate([[0], cumulative])

    def get_change(part, factor, limit, side) -> np.ndarray:
        """Find how much weight moves to below a limit if everything in a part is wrong."""
        values, below = part
        now = below[np.searchsorted(values, limit, side)]
        if np.all(np.asarray(factor) > 0):
            return below[np.searchsorted(values, limit / factor, side)] - now
        # The order of the values is reversed.
        other_side = "left" if side == "right" else "right"
        return (
            below[-1] - below[np.searchsorted(values, limit / factor, other_side)] - now
        )

    parts = {
        year: summarize(by_year.filter(pl.col("part") == year)) for year in mistakes
    }
    others = summarize(
        by_year.filter(~pl.col("part").is_in(list(mistakes)).fill_null(value=False))
    )
    everything = summarize(by_year)
    chosen = min(share * sum(below[-1] for _, below in parts.values()), 1)

    rows = []
    for constraint in constraints:
        for name, one_limit in split_constraint(constraint).items():
            limit = getattr(one_limit, name)
            # A minimum fails if there's too much below it. A maximum fails if there isn't
            # enough at or below it.
            is_min = name == "min_value"
            side = "left" if is_min else "right"
            values, below = everything
            before = below[np.searchsorted(values, limit, side)]
            after_chosen = before + share * sum(
                get_change(
                    part,
                    varied[year] ** powers if year in varied else mistakes[year],
                    limit,
                    side,
                )
                for year, part in parts.items()
            )
            after_all = (
                after_chosen
                + get_change(others, factors, limit, side)
                + (1 - share)
                * sum(get_change(part, factors, limit, side) for part in parts.values())
            )
            # How far it is from failing before and after each stage
            sign = -1 if is_min else 1
            room = [
                np.broadcast_to(sign * (weight - constraint.quantile), factors.shape)
                for weight in (before, after_chosen, after_all)
            ]
            for start, end, first, last in (
                (0, chosen, *room[:2]),
                (chosen, 1, *room[1:]),
            ):
                if start == end:
                    continue
                # Room for less than nothing is a failure, and a minimum also fails if there's
                # none.
                first_passes, last_passes = (
                    r > 0 if is_min else r >= 0 for r in (first, last)
                )
                with np.errstate(divide="ignore", invalid="ignore"):
                    crossing = start + (end - start) * first / (first - last)
                # If nothing passes, use the end that's closer to passing.
                closest = np.where(last > first, end, start)
                pass_from = np.select(
                    [first_passes, last_passes], [start, crossing], closest
                )
                pass_to = np.select(
                    [last_passes, first_passes], [end, crossing], closest
                )
                rows += [
                    (constraint.quantile, name, limit, factor, start, end, *passing)
                    for factor, *passing in zip(
                        factors.tolist(),
                        pass_from.tolist(),
                        pass_to.tolist(),
                        strict=True,
                    )
                ]
    numbers = ("value", "factor", "stage_from", "stage_to", "pass_from", "pass_to")
    schema = {"quantile": pl.Float64, "limit": pl.String} | dict.fromkeys(
        numbers, pl.Float64
    )
    return pl.DataFrame(rows, schema=schema, orient="row")


def combine_limits(passing: pl.DataFrame) -> pl.DataFrame:
    """Find how much of the data can be wrong while all of the limits pass.

    Args:
        passing: The output of :func:`find_passing_shares`. It can have more columns.

    Returns:
        The same columns, except for the ones that describe a limit. If nothing passes,
        ``pass_from`` and ``pass_to`` are the same.
    """
    keys = [
        name
        for name in passing.columns
        if name not in ("quantile", "limit", "value", "pass_from", "pass_to")
    ]
    low, high = pl.col("pass_from"), pl.col("pass_to")
    middle = (low + high) / 2
    return (
        passing.group_by(keys)
        .agg(low.max(), high.min())
        .with_columns(
            pass_from=pl.when(low < high).then(low).otherwise(middle),
            pass_to=pl.when(low < high).then(high).otherwise(middle),
        )
        .sort(keys)
    )


def find_first_failure(passing: pl.DataFrame) -> float | None:
    """Find how common one size of mistake has to be before any of the limits fail.

    Args:
        passing: The output of :func:`find_passing_shares` for one size.

    Returns:
        The smallest share that fails, or None if the limits always pass.
    """
    for start, end, low, high in (
        combine_limits(passing)
        .sort("stage_from")
        .select("stage_from", "stage_to", "pass_from", "pass_to")
        .iter_rows()
    ):
        if low == high or low > start:
            return start
        if high < end:
            return high
    return None
