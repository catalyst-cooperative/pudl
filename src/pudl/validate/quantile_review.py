"""A report that helps to write or review a quantile test.

Run ``dbt_helper review-quantiles`` to see it. It combines what we know about a table
(:mod:`pudl.validate.table_context`), what its data looks like
(:mod:`pudl.validate.distribution_summaries`), and how well some limits would work
(:mod:`pudl.validate.quantile_checks`). It also suggests limits
(:mod:`pudl.validate.quantile_suggestions`).
"""

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import polars as pl

from pudl.metadata.classes import Resource
from pudl.validate.distribution_summaries import (
    common_values,
    describe_range,
    excluded_share,
    find_peaks,
    iter_categories,
    quantiles_by_part,
    summarize_categories,
)
from pudl.validate.distributions import (
    dbt_relation,
    evaluate_quantile_constraints,
    read_column_types,
    weighted_distribution,
)
from pudl.validate.quantile_checks import (
    N_DRAWS,
    Constraints,
    describe_limits,
    find_bad_limits,
    leave_one_out,
)
from pudl.validate.quantile_suggestions import (
    DEFAULT_MARGIN,
    MIN_MARGIN,
    MIN_YEARS,
    MONEY_MARGIN,
    any_value,
    sample_halves,
)
from pudl.validate.quantile_tests import QuantileTest
from pudl.validate.table_context import (
    choose_digits,
    choose_entity,
    choose_year,
    count_unusual_values,
    describe_codes,
    describe_columns,
    find_hidden_errors,
    find_metadata,
    find_names,
    is_money,
)

MORE_QUANTILES = (0, 0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99, 1)
SUGGESTED_QUANTILES = (0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95)
"""Suggest limits for these if there aren't any constraints yet."""

Section = tuple[str, str, pl.DataFrame]
"""The title of part of a review, an explanation of what's in it, and its data."""


@dataclass(frozen=True)
class ReviewData:
    """The data that a test checks, and what we know about the table it's from."""

    relation: str
    """SQL to select from. See :func:`~pudl.validate.distributions.dbt_relation`."""
    resource: Resource | None
    year: str | None
    """SQL for the year of each record, if the table has any dates."""
    entity: str | None
    """The column that says where each record comes from, if there is one."""
    categories: list[str | None]
    """The categories to describe. The distributions only include these."""
    n_hidden: int
    """How many other categories there are."""
    by_year: pl.DataFrame
    by_entity: pl.DataFrame | None
    everything: pl.DataFrame | None
    """Like ``by_year``, but without the row condition. None if there isn't one."""
    constraints: Constraints
    """The constraints on those categories, and on any that have no data."""
    margin: float
    """How much room to leave. See :data:`~pudl.validate.quantile_suggestions.DEFAULT_MARGIN`."""


def _load_data(
    test: QuantileTest,
    dbt_root: Path,
    parquet_path: Path | None,
    categories: Sequence[str],
    n_categories: int,
    entity_column: str | None,
    margin: float | None,
) -> ReviewData:
    """Read the data for a review. See :func:`review_quantile_test`."""
    relation = dbt_relation(test.table, dbt_root, parquet_path)
    column_types = read_column_types(relation)
    digits = choose_digits(relation)
    resource = find_metadata(test.table)
    year = choose_year(column_types)
    entity = entity_column or choose_entity(column_types, resource, test.group_by)
    if margin is None:
        margin = MONEY_MARGIN if is_money(resource, test.column) else DEFAULT_MARGIN

    def read(split_by: str | None, row_condition: str | None) -> pl.DataFrame:
        return weighted_distribution(
            relation,
            test.column,
            test.weight_column,
            test.group_by,
            row_condition,
            split_by=split_by or "'all'",
            significant_digits=digits,
        )

    by_year = read(year, test.row_condition)
    all_categories = list(iter_categories(by_year))
    shown: list[str | None] = list(categories) or [
        *all_categories[:n_categories],
        *(c for c in test.constraints if c in all_categories[n_categories:]),
    ]
    if not test.group_by:
        shown = [None]
    is_shown = pl.col("category").is_in(shown, nulls_equal=True)
    by_entity = None
    if entity:
        names = find_names(relation, entity, column_types)
        by_entity = read(entity, test.row_condition).filter(is_shown)
        by_entity = by_entity.with_columns(pl.col("part").replace(names))
    return ReviewData(
        relation=relation,
        resource=resource,
        year=year,
        entity=entity,
        categories=shown,
        n_hidden=len(set(all_categories) - set(shown)),
        by_year=by_year.filter(is_shown),
        by_entity=by_entity,
        everything=read(year, None).filter(is_shown) if test.row_condition else None,
        constraints={
            c: v
            for c, v in test.constraints.items()
            if v and (c in shown or c not in all_categories)
        },
        margin=margin,
    )


def _review_meanings(test: QuantileTest, data: ReviewData) -> list[Section]:
    """Explain what's in the columns that a test uses."""
    columns = (test.column, test.weight_column, test.group_by, data.entity)
    meanings = [
        (
            "What the columns mean",
            "From our metadata.",
            describe_columns(data.resource, columns),
        ),
        (
            f"What the values of {test.group_by} mean",
            "From our table of codes.",
            describe_codes(data.resource, test.group_by, data.categories),
        ),
    ]
    return [section for section in meanings if len(section[2])]


def _review_distribution(test: QuantileTest, data: ReviewData) -> list[Section]:
    """Describe the distribution of each category."""
    is_shown = pl.col("category").is_in(data.categories, nulls_equal=True)
    whole = data.by_year.with_columns(part=pl.lit("all"))
    sections = [
        (
            "Categories",
            "yearly_variation is the standard deviation of the yearly medians, divided by "
            "the distance between quantiles 0.05 and 0.95. "
            + (
                f"Entities are {data.entity}."
                if data.entity
                else "This table has no column that looks like an ID or a name, so nothing "
                "here checks whether a few entities have most of the weight. If there is "
                "one, choose it with --entity."
            )
            + (
                ""
                if data.year
                else " This table has no dates, so nothing is split by year."
            )
            + (
                f" {data.n_hidden} other categories aren't shown."
                if data.n_hidden
                else ""
            ),
            summarize_categories(data.by_year, data.by_entity).drop(
                "q0.05", "q0.5", "q0.95"
            ),
        ),
        (
            "Quantiles",
            "These use the weight, and only the rows that the row condition includes.",
            quantiles_by_part(whole, MORE_QUANTILES)
            .drop("part", "share", "records")
            .rename({"q0": "min", "q1": "max"}),
        ),
        (
            "Unusual values",
            "Counts of records before applying the row condition. The tests ignore values "
            "that are null or infinite, and records with an unusable weight. Zeros often "
            "mean that something wasn't reported.",
            count_unusual_values(
                data.relation, test.column, test.weight_column, test.group_by
            ).filter(is_shown),
        ),
    ]
    if data.year:
        sections.append(
            (
                "Quantiles by year",
                f"Years are {data.year}. share is the year's share of the category's "
                "weight.",
                quantiles_by_part(data.by_year),
            )
        )
    return [
        *sections,
        (
            "Possible peaks",
            "Only a hint: it can miss peaks, or find ones that don't mean anything. "
            "lowest_year and highest_year are the smallest and largest share of a single "
            "year. years_present is how many years have at least 10% of their weight in the "
            "peak. To see what's in a peak or a tail, run this again with "
            "--explain CATEGORY LOW HIGH.",
            find_peaks(data.by_year),
        ),
        (
            "Most common values",
            "Up to 5 values that each have at least 3% of the category's weight.",
            common_values(data.by_year),
        ),
    ]


def _explain_range(
    data: ReviewData, category: str | None, low: float, high: float
) -> list[Section]:
    """Show which entities and years are behind one range of values."""
    where = f"What's in {category or 'the data'} from {low:g} to {high:g}, by "
    note = "share_of_part is how much of that part's weight is in the range."
    sections = []
    if data.entity and data.by_entity is not None:
        entities = describe_range(data.by_entity, category, low, high)
        sections.append((where + data.entity, note, entities))
    if data.year:
        years = describe_range(data.by_year, category, low, high, n_parts=None)
        sections.append((where + data.year, note, years.sort("part")))
    return sections


def _review_row_condition(test: QuantileTest, data: ReviewData) -> list[Section]:
    """Show what a row condition leaves out, and whether it could hide errors."""
    if data.everything is None:
        return []
    excluded = excluded_share(data.everything, data.by_year)
    sections = [
        (
            "Left out by the row condition",
            "The share of records and weight where this isn't true: "
            f"{test.row_condition}. Only lists years where one is over 0.1%.",
            excluded.filter(pl.max_horizontal(r"^.*_excluded$") > 0.001),
        )
    ]
    categories = data.everything["category"].unique().to_list()
    hidden = find_hidden_errors(test, data.relation, categories)
    if len(hidden):
        sections.append(
            (
                "Warning: the row condition could hide errors",
                "These errors would change which records are included. Conditions should "
                "depend on whether a value was reported, not on how big it is.",
                hidden,
            )
        )
    return sections


def _review_halves(data: ReviewData) -> list[Section]:
    """Show how much quantiles vary between years, and suggest limits that allow that."""
    if not data.year:
        return []
    halves = sample_halves(
        data.by_year,
        data.constraints or any_value(data.categories, SUGGESTED_QUANTILES),
        data.margin,
    )
    note = (
        "Picks half of each category's years at random, tests only those, and repeats that "
        f"{N_DRAWS} times. lowest to highest is the range of the quantile's values. "
    )
    suggestions = (
        f"The suggested limits leave room for {data.margin:.0%} of that range, and "
        f"{MIN_MARGIN:.0%} of the value, beyond it. Use --margin to change that: prices, "
        "and other things that change a lot, need more. There are no suggestions if "
        f"there are under {MIN_YEARS} years, or if the quantile is 0 or gets too close to "
        "it. With under 8 years, limits are less likely to last."
    )
    if data.constraints:
        note += "passes is the share of the tries where the constraint passes. "
        suggestions += " They don't apply to a limit in the dip between two peaks."
    else:
        halves = halves.drop("min_value", "max_value", "passes")
    title = "If each category only had half of its years"
    return [
        (title if data.constraints else "Suggested limits", note + suggestions, halves)
    ]


def _review_constraints(data: ReviewData) -> list[Section]:
    """Check how well some limits would work."""
    if not data.constraints:
        return _review_halves(data)
    limits = describe_limits(data.by_year, data.constraints)
    sections = [
        (
            "Constraints now",
            "These are the limits being reviewed.",
            evaluate_quantile_constraints(data.by_year, data.constraints),
        ),
        (
            "What each limit does by itself",
            "too_big and too_small are the smallest factors that make it fail, if every "
            "value is wrong by that much. wrong_sign is whether it fails if the signs "
            "are flipped. share_below is how much of the weight is at or below the "
            "limit, and lowest_year and highest_year are the range of that for single "
            "years.",
            limits.drop("passes"),
        ),
        *_review_halves(data),
    ]
    if data.by_entity is not None:
        sections.append(
            (
                "Constraints that fail if a large part of the data is missing",
                f"Leaves out each of the 10 largest {data.entity}, one at a time.",
                leave_one_out(data.by_entity, data.constraints, n_parts=10).filter(
                    ~pl.col("passes")
                ),
            )
        )
    if problems := find_bad_limits(limits):
        sections.append(
            (
                "Fix these limits",
                "They already fail, or never could.",
                pl.DataFrame({"problem": problems}),
            )
        )
    return sections


def review_quantile_test(
    test: QuantileTest,
    dbt_root: Path,
    parquet_path: Path | None = None,
    categories: Sequence[str] = (),
    n_categories: int = 20,
    entity_column: str | None = None,
    ranges: Sequence[tuple[str | None, float, float]] = (),
    margin: float | None = None,
) -> list[Section]:
    """Calculate everything that's useful for writing or reviewing a quantile test.

    Args:
        test: The test to review. If it has no constraints yet, this describes the data and
            suggests limits.
        dbt_root: The dbt project directory.
        parquet_path: Directory containing the PUDL Parquet outputs.
        categories: The categories to describe. By default, it's the ones that have
            constraints, and the ones with the most records.
        n_categories: How many categories to describe by default.
        entity_column: The column that says where a record comes from, like the ID of a
            company, facility or place. By default, :func:`choose_entity` picks one.
        ranges: A category, lowest value and highest value for each part of a
            distribution to explain. See :func:`describe_range`.
        margin: How much room suggested limits should leave, as a share of how much the
            quantile varies. By default, it's larger for columns that are in dollars.

    Returns:
        The title of each section, an explanation of what's in it, and its data.
    """
    data = _load_data(
        test, dbt_root, parquet_path, categories, n_categories, entity_column, margin
    )
    sections = _review_meanings(test, data) + _review_distribution(test, data)
    for value_range in ranges:
        sections += _explain_range(data, *value_range)
    return sections + _review_row_condition(test, data) + _review_constraints(data)


def format_review(sections: list[Section]) -> str:
    """Convert the output of :func:`review_quantile_test` to Markdown."""
    with pl.Config(
        tbl_formatting="ASCII_MARKDOWN",
        tbl_hide_column_data_types=True,
        tbl_hide_dataframe_shape=True,
        tbl_rows=-1,
        tbl_cols=-1,
        tbl_width_chars=-1,
        fmt_str_lengths=500,
    ):
        parts = []
        for title, note, data in sections:
            # Four digits are enough to choose limits, and they're easier to read.
            rounded = data.with_columns(
                pl.selectors.float().round_sig_figs(4).cast(pl.String)
            )
            if "category" in data and data["category"].is_null().all():
                rounded = rounded.drop("category")
            parts.append(f"## {title}\n\n{note}\n\n{rounded if len(data) else 'None.'}")
    return "\n\n".join(parts)


def check_new_test(
    test: QuantileTest, dbt_root: Path, parquet_path: Path | None = None
) -> tuple[list[str], list[str]]:
    """Check whether the limits in a test would work, before anyone uses them.

    Returns:
        Explanations of any problems that have to be fixed, and of any that might be OK.
    """
    relation = dbt_relation(test.table, dbt_root, parquet_path)
    distribution = weighted_distribution(
        relation,
        test.column,
        test.weight_column,
        test.group_by,
        test.row_condition,
        split_by="'all'",
        significant_digits=choose_digits(relation),
    )
    warnings = [
        f"If {error}, the row condition would include {then:,} records instead of {now:,}. "
        "That could hide the error."
        for error, now, then in find_hidden_errors(
            test, relation, test.constraints
        ).rows()
    ]
    limits = describe_limits(distribution, test.constraints)
    return find_bad_limits(limits), warnings
