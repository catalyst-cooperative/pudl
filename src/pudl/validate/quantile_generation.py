"""Ask an agent for quantile constraints, and keep track of where constraints came from.

The ``generate-quantile-constraints`` agent skill tells agents how to write our
``expect_quantile_constraints`` dbt tests. These models define what the skill needs to
know, and what it gives back to the notebook in ``devtools/dbt-distribution-ui``.

The notebook keeps constraints as a list of rows, which are dictionaries with a
``category``, ``quantile``, ``min_value`` and ``max_value``.
"""

import subprocess  # noqa: S404
from collections.abc import Collection
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from pudl.validate.quantile_tests import (
    CategoryMetadata,
    Description,
    Provenance,
    QuantileConstraint,
    QuantileTest,
    split_metadata,
)

SKILL_NAME = "generate-quantile-constraints"

Metadata = dict[str | None, CategoryMetadata]
"""The metadata of each category. If there aren't any categories, the only key is None."""


Setting = str | Literal[False] | None
"""Something that a test can do without. If it's null, an agent can choose it."""
SETTINGS = ("group_by", "weight_column", "row_condition")


class QuantileTestRequest(BaseModel):
    """What the ``generate-quantile-constraints`` skill needs to know.

    Only the table is required. If something else is missing or null, the agent chooses it,
    or suggests options to the user if it can. The ``group_by``, ``weight_column`` and
    ``row_condition`` can also be false, which means that there shouldn't be one.
    """

    model_config = ConfigDict(extra="forbid")

    table: str
    column: str | None = None
    group_by: Setting = None
    weight_column: Setting = None
    row_condition: Setting = None
    categories: list[str] | None = None
    """Which values of ``group_by`` to consider."""
    test: str | None = None
    """Name of the test to change. If it's null, write a new one."""
    replace: bool = False
    """Whether to reconsider constraints that already exist, or leave them alone."""
    output: Literal["schema", "notebook"] = "schema"
    """Whether to edit ``schema.human.yml``, or send a proposal to the notebook."""

    # The notebook fills these in.
    request_id: str | None = None
    notebook: str | None = None
    checkout: str | None = None
    parquet_path: str | None = None

    @model_validator(mode="after")
    def check_output(self):
        """The notebook has to be able to recognize the proposal."""
        if self.output == "notebook" and not (self.request_id and self.notebook):
            raise ValueError("The notebook output needs a request_id and a notebook.")
        return self

    def to_prompt(self) -> str:
        """Write a message that asks an agent to do this."""
        skill = Path(self.checkout or ".") / "skills" / SKILL_NAME / "SKILL.md"
        request = yaml.safe_dump(self.model_dump(exclude_unset=True), sort_keys=False)
        return (
            "The user clicked a button in the quantile constraints notebook to ask for "
            f"this. Please follow the instructions in {skill} with these inputs:\n\n"
            f"```yaml\n{request}```\n"
        )


class QuantileTestProposal(BaseModel):
    """The constraints that an agent sends back to the notebook."""

    model_config = ConfigDict(extra="forbid")

    request_id: str
    model: str
    """The exact ID of the LLM that wrote this, like ``claude-opus-5-6``."""
    constraints: dict[str, Any] | list[Any] = Field(default_factory=dict)
    """Written in the same way as in ``schema.human.yml``. Can be empty."""
    group_by: str | None = None
    """The agent's choice, if the request didn't have one. The same is true of the others."""
    weight_column: str | None = None
    row_condition: str | None = None
    description: Description = None
    """A new description of the whole test. If it's null, the old one doesn't change."""
    removed: dict[str, str] = Field(default_factory=dict)
    """The reason for removing all of the constraints on each of these categories."""
    notes: str | None = None
    """What to tell the user. This isn't saved in the test."""

    @field_validator("model")
    @classmethod
    def check_model(cls, model: str) -> str:
        """Different models do work of very different quality, so we have to know."""
        if model.strip().lower() in ("", "unknown", "none", "null", "llm"):
            raise ValueError("Ask the user for the ID of the model that you are.")
        return model.strip()

    def parse(self) -> tuple[dict[str | None, list[QuantileConstraint]], Metadata]:
        """Interpret the constraints, and the metadata of each category."""
        contents, metadata = split_metadata(self.constraints)
        constraints = {
            category: [QuantileConstraint.model_validate(limits) for limits in values]
            for category, values in contents.items()
        }
        if empty := [
            category for category, limits in constraints.items() if not limits
        ]:
            raise ValueError(f"These have no constraints: {empty}")
        return constraints, {
            category: CategoryMetadata.model_validate(contents)
            for category, contents in metadata.items()
        }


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


def choose_settings(
    rows: list[dict], request: QuantileTestRequest, proposal: QuantileTestProposal
) -> QuantileTestRequest:
    """Fill in the settings that a request left for the agent to choose.

    Args:
        rows: The current constraints.
        request: What we asked for.
        proposal: What the agent sent back.

    Returns:
        A copy of the request, where any settings that aren't used are false.

    Raises:
        ValueError: If the agent changed a setting that the user chose, or one that other
            constraints depend on. The message is for the agent.
    """
    problems = []
    chosen = {}
    for name in SETTINGS:
        wanted, proposed = getattr(request, name), getattr(proposal, name)
        if wanted is not None and proposed not in (None, wanted):
            problems.append(
                (
                    f"The user chose {wanted} as the {name}"
                    if wanted
                    else f"The user doesn't want a {name}"
                )
                + ", so you can't change it. If that makes a useful test impossible, don't "
                f"send any constraints. Recommend a {name} in the notes instead."
            )
        chosen[name] = (proposed if wanted is None else wanted) or False
    new = [name for name in SETTINGS if getattr(request, name) is None and chosen[name]]
    kept = set(group_rows(rows)) - set(proposal.removed)
    if isinstance(proposal.constraints, dict):
        kept -= set(proposal.constraints)
    elif proposal.constraints:
        kept -= {None}
    if new and kept:
        problems.append(
            f"This test has other constraints which don't use this {' or '.join(new)}: "
            f"{sorted(map(str, kept))}. Recommend it in the notes instead."
        )
    if problems:
        raise ValueError("\n".join(problems))
    return request.model_copy(update=chosen)


def _find_problems(
    rows: list[dict],
    request: QuantileTestRequest,
    proposal: QuantileTestProposal,
    constrained: set[str | None],
) -> list[str]:
    """Check whether a proposal only changes what we asked for."""
    existing = set(group_rows(rows))
    problems = []
    changed = constrained | set(proposal.removed)
    if not request.group_by:
        if constrained and constrained != {None}:
            problems.append("There's no group_by, so constraints should be a list.")
        allowed = {None}
    elif request.categories is None:
        allowed = changed
    else:
        allowed = set(request.categories)
    if extra := changed - allowed - {None}:
        problems.append(
            f"These categories weren't requested: {sorted(map(str, extra))}"
        )
    if None in changed and request.group_by:
        problems.append(f"Every constraint needs a category from {request.group_by}.")
    if both := constrained & set(proposal.removed):
        problems.append(
            f"These are both removed and constrained: {sorted(map(str, both))}"
        )
    if not request.replace and (old := changed & existing):
        problems.append(
            "The request doesn't allow replacing existing constraints on: "
            f"{sorted(map(str, old))}"
        )
    if not (constrained or proposal.removed or proposal.description or proposal.notes):
        problems.append("If there's nothing to change, explain why in the notes.")
    return problems


def apply_proposal(
    rows: list[dict],
    metadata: Metadata,
    request: QuantileTestRequest,
    proposal: QuantileTestProposal,
    skill_version: str | None = None,
) -> tuple[list[dict], Metadata]:
    """Change a test's constraints to what an agent proposed.

    Args:
        rows: The current constraints.
        metadata: The current metadata of each category.
        request: What we asked for, after :func:`choose_settings`.
        proposal: What the agent sent back.
        skill_version: The version of the skill that the agent used.

    Returns:
        The new constraints and metadata.

    Raises:
        ValueError: If the proposal changes something that we didn't ask for. The message is
            for the agent, so that it can try again.
    """
    constraints, new_metadata = proposal.parse()
    changed = set(constraints) | set(proposal.removed)
    if problems := _find_problems(rows, request, proposal, set(constraints)):
        raise ValueError("\n".join(problems))

    provenance = Provenance(
        source="llm", model=proposal.model, skill_version=skill_version
    )
    added = [
        {"category": category, **limits.model_dump()}
        for category, category_constraints in constraints.items()
        for limits in sorted(category_constraints, key=lambda c: c.quantile)
    ]
    metadata = {c: m for c, m in metadata.items() if c not in changed}
    for category in constraints:
        own = new_metadata.get(category, CategoryMetadata())
        metadata[category] = own.model_copy(update={"provenance": provenance})
    return replace_rows(rows, changed, added), metadata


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
