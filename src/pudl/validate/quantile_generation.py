"""Keep track of where our quantile constraints came from.

The ``generate-quantile-constraints`` agent skill tells agents how to write our
``expect_quantile_constraints`` dbt tests, and the tests record which version they used.

The notebook in ``devtools/dbt-distribution-ui`` keeps constraints as a list of rows, which
are dictionaries with a ``category``, ``quantile``, ``min_value`` and ``max_value``.
"""

import subprocess  # noqa: S404
from collections.abc import Collection
from pathlib import Path
from typing import Any, Literal

from pudl.validate.quantile_tests import CategoryMetadata, Provenance, QuantileTest

SKILL_NAME = "generate-quantile-constraints"

Metadata = dict[str | None, CategoryMetadata]
"""The metadata of each category. If there aren't any categories, the only key is None."""


def get_skill_version(checkout: Path) -> str | None:
    """Get the time when the skill was last committed, which we use as its version.

    This is the author date, because rebasing doesn't change it. Returns None if it hasn't
    been committed.
    """

    def git(*args: str) -> str:
        return subprocess.run(  # noqa: S603
            ["git", *args, "--", f"skills/{SKILL_NAME}"],  # noqa: S607
            cwd=checkout,
            check=False,
            capture_output=True,
            text=True,
        ).stdout.strip()

    version = git("log", "-1", "--format=%aI")
    if version and git("status", "--porcelain"):
        version += " (modified)"
    return version or None


def group_rows(rows: list[dict]) -> dict[str | None, list[tuple]]:
    """Get the limits on each category, ignoring blank rows."""
    groups = {}
    for row in rows:
        limits = tuple(row.get(key) for key in ("quantile", "min_value", "max_value"))
        if any(value not in (None, "") for value in limits):
            groups.setdefault(row.get("category") or None, []).append(limits)
    return groups


def replace_rows(
    rows: list[dict], categories: Collection[str | None], new_rows: list[dict]
) -> list[dict]:
    """Replace all of the constraints on some categories.

    Categories stay in the same order, so that it's easy to see what changed.
    """
    order = list(dict.fromkeys(row.get("category") or None for row in rows + new_rows))
    kept = [row for row in rows if (row.get("category") or None) not in categories]
    return sorted(
        kept + new_rows, key=lambda row: order.index(row.get("category") or None)
    )


def update_provenance(
    old_rows: list[dict],
    new_rows: list[dict],
    metadata: Metadata,
    source: Literal["manual", "programmatic"],
) -> Metadata:
    """Record where constraints came from after somebody changes them.

    Constraints on a category that didn't have any come from ``source``. If they were
    generated, and then somebody changes them, they're marked as edited. If we don't know
    where the old ones came from, we still don't.

    Args:
        old_rows: The constraints before the change.
        new_rows: The constraints after the change.
        metadata: The metadata of each category before the change.
        source: How the new constraints were made.
    """
    old, new = group_rows(old_rows), group_rows(new_rows)
    metadata = dict(metadata)
    for category, limits in new.items():
        provenance = metadata.get(category, CategoryMetadata()).provenance
        if category not in old:
            provenance = Provenance(source=source)
        elif limits != old[category] and provenance and provenance.source != "manual":
            provenance = provenance.model_copy(update={"edited": True})
        else:
            continue
        metadata[category] = metadata.get(category, CategoryMetadata()).model_copy(
            update={"provenance": provenance}
        )
    return metadata


def read_metadata(test: QuantileTest | None) -> Metadata:
    """Get the metadata of each category, including provenance of the whole test."""
    if test is None:
        return {}
    shared = ((test.config or {}).get("meta") or {}).get("provenance")
    if not shared:
        return {**test.category_metadata}
    provenance = Provenance.model_validate(shared)
    metadata = {}
    for category in test.constraints:
        own = test.category_metadata.get(category or "", CategoryMetadata())
        metadata[category] = own.model_copy(
            update={"provenance": own.provenance or provenance}
        )
    return metadata


def write_metadata(
    metadata: Metadata, categories: list[str | None], config: dict[str, Any] | None
) -> tuple[dict[str, CategoryMetadata], dict[str, Any] | None]:
    """Decide where in a test to save metadata. The opposite of :func:`read_metadata`.

    If all of the categories have the same provenance, it goes in the test's config, instead
    of repeating it.

    Args:
        metadata: The metadata of each category.
        categories: The categories that have constraints. Others can't have metadata.
        config: The dbt config of the test.

    Returns:
        The ``category_metadata`` and ``config`` of a
        :class:`~pudl.validate.quantile_tests.QuantileTest`.
    """
    metadata = {c: metadata.get(c, CategoryMetadata()) for c in categories}
    config = dict(config or {})
    meta = dict(config.pop("meta", None) or {})
    meta.pop("provenance", None)
    provenances = [m.provenance for m in metadata.values()]
    if (
        provenances
        and provenances[0]
        and provenances.count(provenances[0]) == len(provenances)
    ):
        meta["provenance"] = provenances[0].model_dump(exclude_defaults=True)
        metadata = {
            category: m.model_copy(update={"provenance": None})
            for category, m in metadata.items()
        }
    if meta:
        config["meta"] = meta
    category_metadata = {
        category: m
        for category, m in metadata.items()
        if category is not None and m != CategoryMetadata()
    }
    return category_metadata, config or None


def describe_provenance(provenance: Provenance | None) -> str | None:
    """Say where some constraints came from. Returns None if we don't know."""
    if provenance is None:
        return None
    text = {
        "llm": f"🤖 Generated by {provenance.model}",
        "programmatic": "💡 Suggested from the data",
        "manual": "Written by hand",
    }[provenance.source]
    if provenance.skill_version:
        text += f", using the skill from {provenance.skill_version[:10]}"
    return text + (", then edited" if provenance.edited else "")
