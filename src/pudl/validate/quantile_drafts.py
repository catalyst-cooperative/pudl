"""Keep unsaved changes to quantile tests in a small file.

The notebook for editing quantile tests, in ``devtools/dbt-distribution-ui``, writes its
unsaved changes here. That way they aren't lost if it stops, and the notebook for exploring
tests can show them. The file isn't checked into git.
"""

import json
import logging
import os
from collections.abc import Collection
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from pudl.logging_helpers import get_logger
from pudl.validate.quantile_tests import CategoryMetadata, QuantileTest

logger: logging.Logger = get_logger(__name__)

Key = tuple[str, str, str | None, str]
"""A test's table, column, ``group_by``, and what the notebook calls it."""

NEW_TEST = "New test"
"""What the notebook calls a test that hasn't been saved yet."""


class QuantileTestDraft(BaseModel):
    """Unsaved changes to one quantile test."""

    model_config = ConfigDict(extra="forbid")

    key: Key
    changes: dict[str, Any] = Field(default_factory=dict)
    """What the user changed, like the ``rows`` of constraints or the ``description``."""
    category_metadata: list[tuple[str | None, CategoryMetadata]] | None = None
    """The metadata of each category, if it changed. This isn't a dictionary because None is a
    valid category, but it can't be a key in JSON."""
    definition: dict[str, Any] | None = None
    """The whole test as it would be saved, or None if it has mistakes that prevent that."""

    @classmethod
    def from_notebook(
        cls, key: Key, contents: dict[str, Any], test: QuantileTest | None
    ) -> QuantileTestDraft:
        """Convert the notebook's record of what changed.

        Args:
            key: Which test this is.
            contents: Everything the notebook remembers about it. The steps for undoing
                changes aren't kept.
            test: The test as it would be saved, if that's possible.
        """
        changes = {k: v for k, v in contents.items() if k != "undo"}
        metadata = changes.pop("category_metadata", None)
        return cls(
            key=key,
            changes=changes,
            category_metadata=None if metadata is None else list(metadata.items()),
            definition=test.to_dbt() if test else None,
        )

    def to_notebook(self) -> dict[str, Any]:
        """Convert back to what the notebook remembers."""
        contents = dict(self.changes)
        if self.category_metadata is not None:
            contents["category_metadata"] = dict(self.category_metadata)
        return contents

    def to_test(self) -> QuantileTest | None:
        """Get the test as it would be saved, if that's possible."""
        table, column, *_ = self.key
        if self.definition is None:
            return None
        return QuantileTest.from_dbt(table, column, self.definition)


def load_drafts(path: Path) -> dict[Key, QuantileTestDraft]:
    """Read all of the unsaved tests.

    If the file can't be read, set it aside instead of failing, because the notebooks work
    without it.
    """
    if not path.exists():
        return {}
    try:
        drafts = [
            QuantileTestDraft.model_validate(draft)
            for draft in json.loads(path.read_text())
        ]
        for draft in drafts:
            draft.to_test()
    except (ValidationError, ValueError, KeyError, TypeError) as err:
        broken = path.with_suffix(".broken.json")
        path.replace(broken)
        logger.warning(f"Couldn't read unsaved tests, so moved them to {broken}: {err}")
        return {}
    return {draft.key: draft for draft in drafts}


def store_draft(path: Path, key: Key, draft: QuantileTestDraft | None) -> None:
    """Add, replace or remove one unsaved test.

    This leaves the others alone, in case another notebook is using the same file. It doesn't
    touch the file if nothing changed.

    Args:
        path: The file to change.
        key: Which test to change.
        draft: The unsaved changes, or None if there aren't any.
    """
    old = load_drafts(path)
    new = {k: d for k, d in old.items() if k != key or draft is not None}
    if draft is not None:
        new[key] = draft
    if new == old:
        return
    contents = [d.model_dump(mode="json") for d in new.values()]
    # Replace the whole file at once, so that nothing can read half of it.
    temporary = path.with_suffix(f".{os.getpid()}.tmp")
    temporary.write_text(json.dumps(contents, indent=1))
    temporary.replace(path)


def restore_drafts(path: Path, saved: Collection[Key]) -> dict[Key, dict[str, Any]]:
    """Get the unsaved changes to put back into the notebook when it starts.

    Someone may have renamed or removed a test since then, for example by switching branches.
    If so, its changes become a new test.

    Args:
        path: The file to read.
        saved: All of the tests that are defined now.

    Returns:
        What the notebook should remember about each unsaved test.
    """
    drafts = load_drafts(path)
    for key, draft in list(drafts.items()):
        if key in saved or key[-1] == NEW_TEST:
            continue
        new_key = (*key[:-1], NEW_TEST)
        test = draft.to_test()
        if new_key in drafts or test is None:
            logger.warning(f"{key[-1]} has unsaved changes in {path}, but it's gone.")
            del drafts[key]
            continue
        # The changes were relative to the old test, so now we need everything.
        contents = {
            **draft.to_notebook(),
            "name": test.name or "",
            "description": test.description or "",
            "weight_column": test.weight_column,
            "row_condition": test.row_condition or "",
            "severity": (test.config or {}).get("severity", "error"),
            "rows": [
                {"category": category, **limits.model_dump()}
                for category, constraints in test.constraints.items()
                for limits in constraints
            ],
            "category_metadata": dict(test.category_metadata),
        }
        moved = QuantileTestDraft.from_notebook(new_key, contents, test)
        store_draft(path, new_key, moved)
        store_draft(path, key, None)
        del drafts[key]
        drafts[new_key] = moved
    return {key: draft.to_notebook() for key, draft in drafts.items()}
