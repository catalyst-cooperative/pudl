"""Descriptions of a distribution that's split into parts, like years or companies.

These use the distributions from
:func:`pudl.validate.distributions.weighted_distribution`, with its ``split_by`` option.
They describe what's in the data now. To find out whether some limits suit it, see
:mod:`pudl.validate.quantile_checks`.
"""

from collections.abc import Iterator, Sequence

import numpy as np
import polars as pl
from scipy.ndimage import gaussian_filter1d
from scipy.signal import find_peaks as find_local_maxima

from pudl.validate.distributions import (
    distribution_quantile,
    select_category,
    weighted_histogram,
)

QUANTILES = (0.05, 0.5, 0.95)


def iter_categories(distribution: pl.DataFrame) -> Iterator[str | None]:
    """Iterate over the categories in a distribution, starting with the most records."""
    records = distribution.group_by("category").agg(pl.col("records").sum())
    yield from records.sort("records", "category", descending=[True, False])["category"]


def share_of_weight(
    distribution: pl.DataFrame, condition: pl.Expr
) -> tuple[float | None, pl.Series]:
    """Find how much of the weight meets a condition, in one category.

    Returns:
        The share of all of the weight, which is None if there's no data, and the share of
        the weight in each part.
    """
    weight = pl.col("weight")
    share = (weight.filter(condition).sum() / weight.sum()).fill_nan(None)
    by_part = distribution.group_by("part").agg(share=share)["share"]
    return distribution.select(share).item(), by_part


def quantiles_by_part(
    distribution: pl.DataFrame, quantiles: Sequence[float] = QUANTILES
) -> pl.DataFrame:
    """Calculate quantiles separately for each part of each category.

    Returns:
        A dataframe with one row per category and part, containing the number of
        ``records``, the ``share`` of the category's weight that's in that part, and one
        column for each quantile, named like ``q0.05``.
    """
    # The rows in each group stay in order, so their values go from low to high.
    cumulative_weight = pl.col("weight").cum_sum()
    return (
        distribution.group_by("category", "part")
        .agg(
            pl.col("records").sum(),
            pl.col("weight").sum().alias("share"),
            *(
                pl.col("value")
                .filter(cumulative_weight >= quantile * pl.col("weight").sum())
                .first()
                # Rounding errors can mean that nothing is big enough for quantile 1.
                .fill_null(pl.col("value").last())
                .alias(f"q{quantile:g}")
                for quantile in quantiles
            ),
        )
        .with_columns(pl.col("share") / pl.col("share").sum().over("category"))
        .sort("category", "part")
    )


def summarize_categories(
    by_year: pl.DataFrame, by_entity: pl.DataFrame | None = None
) -> pl.DataFrame:
    """Show which categories have enough consistent data to be worth constraining.

    Args:
        by_year: A distribution whose parts are years.
        by_entity: The same distribution, but its parts are companies, places, or similar.

    Returns:
        A dataframe with one row per category, starting with the most records. It has the
        number of ``records`` and ``years``, quantiles, and the ``yearly_variation``. That's
        the standard deviation of the yearly medians, as a fraction of the distance between
        quantiles 0.05 and 0.95. With ``by_entity``, it also has the number of
        ``entities``, and the largest one's name and share of the weight.
    """
    yearly = quantiles_by_part(by_year, [0.5])
    whole = quantiles_by_part(by_year.with_columns(part=pl.lit("all")))
    summary = whole.drop("part", "share").join(
        yearly.group_by("category").agg(
            years=pl.len(), yearly_variation=pl.col("q0.5").std()
        ),
        on="category",
        nulls_equal=True,
    )
    spread = pl.col("q0.95") - pl.col("q0.05")
    summary = summary.with_columns(
        yearly_variation=pl.when(spread > 0).then(pl.col("yearly_variation") / spread)
    )
    if by_entity is not None:
        largest = pl.col("share").arg_max()
        summary = summary.join(
            quantiles_by_part(by_entity, [])
            .group_by("category")
            .agg(
                entities=pl.len(),
                largest_entity=pl.col("part").get(largest),
                largest_share=pl.col("share").max(),
            ),
            on="category",
            nulls_equal=True,
        )
    return summary.sort("records", "category", descending=[True, False])


def excluded_share(everything: pl.DataFrame, included: pl.DataFrame) -> pl.DataFrame:
    """Calculate how much of each part of the data is left out by a row condition.

    A big change from one year to another can be a problem that the test won't notice.

    Args:
        everything: The distribution without the row condition.
        included: The distribution with the row condition.

    Returns:
        A dataframe with one row per category and part, containing the shares of the
        records and weight that are left out.
    """

    def total(distribution: pl.DataFrame) -> pl.DataFrame:
        return distribution.group_by("category", "part").agg(
            pl.col("records", "weight").sum()
        )

    return (
        total(everything)
        .join(
            total(included),
            on=["category", "part"],
            how="left",
            nulls_equal=True,
            suffix="_included",
        )
        .select(
            "category",
            "part",
            *(
                (1 - pl.col(f"{name}_included").fill_null(0) / pl.col(name)).alias(
                    f"{name}_excluded"
                )
                for name in ("records", "weight")
            ),
        )
        .sort("category", "part")
    )


def find_peaks(distribution: pl.DataFrame, n_bins: int = 128) -> pl.DataFrame:
    """Look for separate peaks in each category's distribution.

    This is only a hint. It smooths the distribution, so it can miss peaks that are close
    together, and it can find some that don't mean anything. Always look at the histogram.

    Args:
        distribution: A distribution whose parts are years.
        n_bins: How many bins to divide the values into.

    Returns:
        A dataframe with one row per peak, containing the value where it's highest, the
        range from ``low`` to ``high`` that it covers, and the ``share`` of the category's
        weight in that range. Where two peaks meet is the lowest point between them.
        ``lowest_year`` and ``highest_year`` are its smallest and largest share of a single
        year, and ``years_present`` is how many of the ``years`` have at least 10% of their
        weight there. Peaks that are only present in some years aren't separate groups.
    """
    rows = []
    for category in iter_categories(distribution):
        data = select_category(distribution, category)
        # Extreme outliers would make the bins too wide to see anything.
        low, high = (distribution_quantile(data, q) for q in (0.005, 0.995))
        if low is None or high is None or low == high:
            continue
        edges = np.linspace(low, high, n_bins + 1)
        smooth = gaussian_filter1d(
            weighted_histogram(data, edges), sigma=3, mode="constant"
        )
        # Add empty bins to both ends, so that a peak can be at the edge.
        peaks, _ = find_local_maxima(np.pad(smooth, 1), prominence=0.15 * smooth.max())
        peaks -= 1
        dips = [
            edges[start + np.argmin(smooth[start:end])]
            for start, end in zip(peaks, peaks[1:], strict=False)
        ]
        limits = [low, *dips, high]
        for i, peak in enumerate(peaks):
            # The first and last peaks also get everything beyond the ends.
            above = pl.lit(True) if i == 0 else pl.col("value") >= limits[i]
            below = pl.lit(True) if i == len(dips) else pl.col("value") < limits[i + 1]
            share, by_part = share_of_weight(data, above & below)
            rows.append(
                {
                    "category": category,
                    "peak": (edges[peak] + edges[peak + 1]) / 2,
                    "low": limits[i],
                    "high": limits[i + 1],
                    "share": share,
                    "lowest_year": by_part.min(),
                    "highest_year": by_part.max(),
                    "years_present": (by_part >= 0.1).sum(),
                    "years": len(by_part),
                }
            )
    return pl.DataFrame(
        rows,
        schema={
            "category": pl.String,
            "peak": pl.Float64,
            "low": pl.Float64,
            "high": pl.Float64,
            "share": pl.Float64,
            "lowest_year": pl.Float64,
            "highest_year": pl.Float64,
            "years_present": pl.Int64,
            "years": pl.Int64,
        },
    )


def smooth_parts(
    distribution: pl.DataFrame,
    bin_edges: Sequence[float] | np.ndarray,
    sigma: float = 3,
) -> pl.DataFrame:
    """Calculate a smooth curve for each part of one category, to compare their shapes.

    Args:
        distribution: One category of a distribution that's split into parts.
        bin_edges: The edges of the bins to count values in before smoothing.
        sigma: How much to smooth the curves, as a number of bins.

    Returns:
        A dataframe with one row per part and bin, containing the ``value`` in the middle of
        the bin, and the smoothed ``share`` of the part's weight that's there. Weight that
        isn't in any of the bins still counts, so the shares can add up to less than 1.
    """
    edges = np.asarray(bin_edges, dtype=float)
    curves = [
        pl.DataFrame(
            {
                "value": (edges[1:] + edges[:-1]) / 2,
                "share": gaussian_filter1d(
                    weighted_histogram(data, edges), sigma=sigma, mode="constant"
                ),
            }
        ).select(pl.lit(part, pl.String).alias("part"), "value", "share")
        for (part,), data in distribution.sort("part", maintain_order=True).group_by(
            "part", maintain_order=True
        )
    ]
    if curves:
        return pl.concat(curves)
    return pl.DataFrame(
        schema={"part": pl.String, "value": pl.Float64, "share": pl.Float64}
    )


def common_values(
    distribution: pl.DataFrame, min_share: float = 0.03, n_values: int = 5
) -> pl.DataFrame:
    """Find single values that have a lot of the weight.

    These show up as spikes in a histogram. They can be default values, or limits
    that many records are close to.

    Args:
        distribution: The output of :func:`~pudl.validate.distributions.weighted_distribution`.
        min_share: Only list values with at least this much of the category's weight.
        n_values: The most values to list for each category.

    Returns:
        A dataframe with the ``category``, ``value``, number of ``records``, and ``share`` of
        the category's weight.
    """
    return (
        distribution.group_by("category", "value")
        .agg(pl.col("records").sum(), share=pl.col("weight").sum())
        .with_columns(pl.col("share") / pl.col("share").sum().over("category"))
        .filter(pl.col("share") >= min_share)
        .sort("category", "share", "value", descending=[False, True, False])
        .group_by("category", maintain_order=True)
        .head(n_values)
    )


def describe_range(
    distribution: pl.DataFrame,
    category: str | None,
    low: float,
    high: float,
    n_parts: int | None = 8,
) -> pl.DataFrame:
    """Find out which companies, places or years are behind one peak or tail.

    Args:
        distribution: A distribution that's split into parts.
        category: The category to look at.
        low: The lowest value to include.
        high: The highest value to include.
        n_parts: How many parts to list, starting with the ones that have the most weight
            in the range. If it's None, list all of them.

    Returns:
        A dataframe with one row per part, containing its number of ``records`` in the
        range, the ``share_of_range`` that comes from it, and the ``share_of_part`` that's
        in the range. If the last one is high, that part is different from the others.
    """
    in_range = pl.col("value").is_between(low, high)
    weight = pl.col("weight").filter(in_range).sum()
    return (
        select_category(distribution, category)
        .group_by("part")
        .agg(
            records=pl.col("records").filter(in_range).sum(),
            share_of_range=weight,
            share_of_part=weight / pl.col("weight").sum(),
        )
        .filter(pl.col("records") > 0)
        .with_columns(pl.col("share_of_range") / pl.col("share_of_range").sum())
        .sort("share_of_range", "part", descending=[True, False])
        .pipe(lambda parts: parts if n_parts is None else parts.head(n_parts))
    )
