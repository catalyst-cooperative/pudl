"""Fold FERC1-EIA utility labelling decisions into the canonical utility crosswalk.

The FERC1-EIA utility matching dashboard (``devtools/utility_crosswalk_dashboard.py``)
produces a human-reviewed decision log (``devtools/.../utility_crosswalk/decisions.csv``)
in which every FERC1 utility is labelled ``matched`` (with the matching EIA utility IDs),
``no_match``, or ``skipped``. That decision log is the *labelling workspace* and is not
read by the ETL.

This module contains the promote step that folds those decisions into the canonical,
ETL-facing artifacts stored under ``src/pudl/package_data/glue/``:

* ``utility_id_pudl.csv`` -- the PUDL utility ID map consumed by
  :mod:`pudl.glue.ferc1_eia`. Only ``matched`` decisions are folded in here (as merges
  of the utilities that share a :ref:`utility_id_pudl`). ``skipped`` and ``no_match``
  decisions never write a link here, so a skipped FERC1 utility stays unmatched.
* ``ferc1_utility_crosswalk_status.csv`` -- a promoted mirror of the decision log
  (one row per decided FERC1 utility, including ``skipped``). The dbt validation test
  reads this (via a seed and model) to tell ``no_match`` (fine) from ``skipped`` /
  never-reviewed (a failure).

The promote step is idempotent: it is a deterministic recompute of the two outputs from
the decision log and the existing ``utility_id_pudl.csv``, so it can be re-run safely.

Design notes:

* ``matched`` decisions are applied as *merges* (a union of the FERC1 utility and its
  matched EIA utilities into one ``utility_id_pudl``). The canonical ``utility_id_pudl``
  of a merged group is the smallest existing PUDL ID in the group, so the result is
  stable across re-runs.
* It only ever adds merges. It never removes an existing FERC1-EIA link, so a
  ``no_match`` decision that contradicts a pre-existing match is recorded in the status
  CSV but left in place until resolved by hand. New matches and corrections of
  previously-unmatched utilities are the common case.
* EIA-only utilities (those that never appear in a decision) are left untouched: their
  PUDL IDs and any existing EIA-to-EIA grouping are preserved.
* ``uncertain`` is provenance only: an uncertain ``matched`` decision is still promoted
  into the crosswalk.
"""

from pathlib import Path
from typing import Any

import pandas as pd

from pudl import PUDL_DBT_PATH, PUDL_PACKAGE_DATA_PATH, logging_helpers

logger = logging_helpers.get_logger(__name__)

UTILITY_ID_PUDL_CSV = PUDL_PACKAGE_DATA_PATH / "glue" / "utility_id_pudl.csv"
"""Canonical PUDL utility ID map consumed by :mod:`pudl.glue.ferc1_eia`."""

CROSSWALK_STATUS_CSV = (
    PUDL_PACKAGE_DATA_PATH / "glue" / "ferc1_utility_crosswalk_status.csv"
)
"""Promoted mirror of the decision log, including ``skipped`` decisions."""

DBT_STATUS_SEED_CSV = PUDL_DBT_PATH / "seeds" / "ferc1_utility_crosswalk_status.csv"
"""dbt seed copy of the status CSV, read by the crosswalk validation test."""

STATUS_COLUMNS = (
    "utility_id_ferc1",
    "outcome",
    "utility_ids_eia",
    "uncertain",
    "numeric_informed",
    "notes",
    "decided_at",
)
"""Columns of the status CSV (a pruned copy of ``decisions.csv``)."""

OUTCOMES = ("matched", "no_match", "skipped")

# Column names in ``utility_id_pudl.csv``
_PUDL_COL = "utility_id_pudl"
_FERC_COL = "utility_id_ferc1"
_FERC_NAME_COL = "utility_name_ferc1"
_EIA_COL = "utility_id_eia"
_EIA_NAME_COL = "utility_name_eia"
_NOTES_COL = "notes"

# Kind tags for union-find nodes; the ID spaces of FERC1 and EIA utilities are distinct.
_FERC = "ferc"
_EIA = "eia"

_MANY_TO_MANY_NOTE = "many-to-many crosswalk match"
"""Note marker for utilities in a component with multiple FERC1 and EIA members."""


class _UnionFind:
    """A minimal union-find over ``(kind, id)`` tuples."""

    def __init__(self) -> None:
        self.parent: dict[tuple[str, int], tuple[str, int]] = {}

    def add(self, node: tuple[str, int]) -> None:
        self.parent.setdefault(node, node)

    def find(self, node: tuple[str, int]) -> tuple[str, int]:
        self.add(node)
        root = node
        while self.parent[root] != root:
            root = self.parent[root]
        while self.parent[node] != node:
            self.parent[node], node = root, self.parent[node]
        return root

    def union(self, a: tuple[str, int], b: tuple[str, int]) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.parent[rb] = ra


def _as_int(value: Any) -> int | None:
    return None if pd.isna(value) else int(value)


def _parse_eia_ids(value: Any) -> list[int]:
    """Parse the ``;``-joined EIA IDs of a decision into a list of ints."""
    return [int(i) for i in str(value).split(";") if i.strip()]


def _normalise_decisions(decisions: pd.DataFrame) -> pd.DataFrame:
    """Coerce a decisions table to the expected column set and dtypes."""
    for col in ("uncertain", "numeric_informed"):
        decisions[col] = decisions[col].astype(str).str.lower() == "true"
    decisions["utility_ids_eia"] = decisions["utility_ids_eia"].fillna("").astype(str)
    decisions["notes"] = decisions["notes"].fillna("").astype(str)
    decisions["outcome"] = decisions["outcome"].astype(str).str.strip().str.lower()
    return decisions


def build_status(decisions: pd.DataFrame) -> pd.DataFrame:
    """Build the promoted status CSV from a decision log.

    This is a pruned, deterministically sorted copy of ``decisions.csv``: one row per
    decided FERC1 utility, with all outcomes (``matched``, ``no_match`` and ``skipped``)
    preserved so the validation test can tell ``no_match`` from ``skipped``.
    """
    decisions = _normalise_decisions(decisions)
    return decisions[list(STATUS_COLUMNS)].sort_values(
        "utility_id_ferc1", ignore_index=True
    )


def _build_lookups(
    existing: pd.DataFrame, names: pd.DataFrame | None
) -> tuple[dict[int, int], dict[int, int], dict[int, str], dict[int, str]]:
    """Build PUDL-ID and name lookups for the FERC1 and EIA utilities in the map."""
    ferc_to_pudl: dict[int, int] = {}
    eia_to_pudl: dict[int, int] = {}
    ferc_to_name: dict[int, str] = {}
    eia_to_name: dict[int, str] = {}

    for _, row in existing.iterrows():
        pudl = _as_int(row[_PUDL_COL])
        ferc = _as_int(row[_FERC_COL])
        eia = _as_int(row[_EIA_COL])
        if pudl is None:
            continue
        if ferc is not None:
            ferc_to_pudl[ferc] = pudl
            ferc_to_name[ferc] = str(row[_FERC_NAME_COL])
        if eia is not None:
            eia_to_pudl[eia] = pudl
            eia_to_name[eia] = str(row[_EIA_NAME_COL])

    if names is not None:
        for _, row in names.iterrows():
            ferc = _as_int(row[_FERC_COL])
            eia = _as_int(row[_EIA_COL])
            if ferc is not None and ferc not in ferc_to_name:
                ferc_to_name[ferc] = str(row[_FERC_NAME_COL])
            if eia is not None and eia not in eia_to_name:
                eia_to_name[eia] = str(row[_EIA_NAME_COL])

    return ferc_to_pudl, eia_to_pudl, ferc_to_name, eia_to_name


def _matched_pairs(decisions: pd.DataFrame) -> list[tuple[int, int]]:
    """Resolve every ``(utility_id_ferc1, utility_id_eia)`` pair from matched decisions."""
    pairs: list[tuple[int, int]] = []
    for _, row in decisions.iterrows():
        if row["outcome"] != "matched":
            continue
        ferc = int(row["utility_id_ferc1"])
        pairs.extend((ferc, eia) for eia in _parse_eia_ids(row["utility_ids_eia"]))
    return pairs


def _seed_union_find(
    ferc_to_pudl: dict[int, int], eia_to_pudl: dict[int, int]
) -> _UnionFind:
    """Union-find seeded with the existing PUDL groupings (utilities already linked)."""
    uf = _UnionFind()
    pudl_members: dict[int, list[tuple[str, int]]] = {}
    for ferc, pudl in ferc_to_pudl.items():
        uf.add((_FERC, ferc))
        pudl_members.setdefault(pudl, []).append((_FERC, ferc))
    for eia, pudl in eia_to_pudl.items():
        uf.add((_EIA, eia))
        pudl_members.setdefault(pudl, []).append((_EIA, eia))
    for members in pudl_members.values():
        for node in members[1:]:
            uf.union(members[0], node)
    return uf


def _resolve_pudl_ids(
    ferc_to_pudl: dict[int, int],
    eia_to_pudl: dict[int, int],
    matched_pairs: list[tuple[int, int]],
) -> tuple[
    dict[int, int],
    dict[int, int],
    dict[int, tuple[list[int], list[int]]],
]:
    """Apply matched decisions as merges, returning the new PUDL ID for every utility.

    Existing groupings are preserved (utilities already sharing a PUDL ID stay one
    entity), then each matched FERC1-EIA pair is unioned. Each connected component keeps
    the smallest PUDL ID already present in it; components made up only of brand-new
    utilities get fresh, incrementing IDs.

    Returns:
        A ``(ferc_to_new, eia_to_new, complex_components)`` tuple. ``complex_components``
        maps the final PUDL ID of every many-to-many component (more than one FERC1 and
        more than one EIA utility) to its sorted ``(ferc_ids, eia_ids)`` members.
    """
    uf = _seed_union_find(ferc_to_pudl, eia_to_pudl)
    all_ferc = set(ferc_to_pudl)
    all_eia = set(eia_to_pudl)
    for ferc, eia in matched_pairs:
        uf.union((_FERC, ferc), (_EIA, eia))
        all_ferc.add(ferc)
        all_eia.add(eia)

    root_to_min_pudl = _min_pudl_per_component(uf, ferc_to_pudl, eia_to_pudl)
    max_existing = max((*ferc_to_pudl.values(), *eia_to_pudl.values()), default=0)
    next_pudl_id = [max_existing + 1]
    component_to_pudl: dict[tuple[str, int], int] = {}

    def canonical(node: tuple[str, int]) -> int:
        root = uf.find(node)
        if root in root_to_min_pudl:
            return root_to_min_pudl[root]
        if root not in component_to_pudl:
            component_to_pudl[root] = next_pudl_id[0]
            next_pudl_id[0] += 1
        return component_to_pudl[root]

    ferc_to_new = {ferc: canonical((_FERC, ferc)) for ferc in all_ferc}
    eia_to_new = {eia: canonical((_EIA, eia)) for eia in all_eia}

    ferc_per_pudl: dict[int, set[int]] = {}
    eia_per_pudl: dict[int, set[int]] = {}
    for ferc, pudl in ferc_to_new.items():
        ferc_per_pudl.setdefault(pudl, set()).add(ferc)
    for eia, pudl in eia_to_new.items():
        eia_per_pudl.setdefault(pudl, set()).add(eia)

    complex_components = {
        pudl: (sorted(ferc_per_pudl[pudl]), sorted(eia_per_pudl[pudl]))
        for pudl in ferc_per_pudl.keys() & eia_per_pudl.keys()
        if len(ferc_per_pudl[pudl]) > 1 and len(eia_per_pudl[pudl]) > 1
    }
    return ferc_to_new, eia_to_new, complex_components


def _mark_complex(note: Any) -> str:
    """Append the many-to-many marker to a note, idempotently."""
    note_str = "" if pd.isna(note) else str(note).strip()
    if _MANY_TO_MANY_NOTE in note_str:
        return note_str
    return _MANY_TO_MANY_NOTE if not note_str else f"{note_str}; {_MANY_TO_MANY_NOTE}"


def _min_pudl_per_component(
    uf: _UnionFind,
    ferc_to_pudl: dict[int, int],
    eia_to_pudl: dict[int, int],
) -> dict[tuple[str, int], int]:
    """Map each connected component's root to the smallest existing PUDL ID in it."""
    root_to_min_pudl: dict[tuple[str, int], int] = {}
    for kind, id_to_pudl in ((_FERC, ferc_to_pudl), (_EIA, eia_to_pudl)):
        for util_id, pudl in id_to_pudl.items():
            root = uf.find((kind, util_id))
            root_to_min_pudl[root] = min(root_to_min_pudl.get(root, pudl), pudl)
    return root_to_min_pudl


def promote(
    decisions: pd.DataFrame,
    existing: pd.DataFrame,
    *,
    names: pd.DataFrame | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[int, tuple[list[int], list[int]]]]:
    """Fold ``matched`` decisions into the canonical utility ID map.

    Args:
        decisions: Decision log (as produced by ``devtools/crosswalk_store.py``), with
            columns ``utility_id_ferc1``, ``outcome``, ``utility_ids_eia``,
            ``uncertain``, ``numeric_informed``, ``notes`` and ``decided_at``.
        existing: The current ``utility_id_pudl.csv`` as a DataFrame.
        names: Optional lookup of utility names by ID, with columns matching those of
            ``existing``. Used only to supply names for utilities that appear in a
            ``matched`` decision but not yet in ``existing``.

    Returns:
        A ``(updated_map, status, complex_components)`` tuple: the new
        ``utility_id_pudl.csv``, the ``ferc1_utility_crosswalk_status.csv`` content, and
        the many-to-many components (PUDL ID -> ``(ferc_ids, eia_ids)``).
    """
    decisions = _normalise_decisions(decisions)
    ferc_to_pudl, eia_to_pudl, ferc_to_name, eia_to_name = _build_lookups(
        existing, names
    )
    matched = _matched_pairs(decisions)
    ferc_to_new, eia_to_new, complex_components = _resolve_pudl_ids(
        ferc_to_pudl, eia_to_pudl, matched
    )

    for pudl, (fercs, eias) in complex_components.items():
        logger.warning(
            f"Many-to-many crosswalk match: utility_id_pudl {pudl} links "
            f"{len(fercs)} FERC1 and {len(eias)} EIA utilities (FERC {fercs}, "
            f"EIA {eias})."
        )

    # Rewrite each row's PUDL ID, and add utilities that only exist in the decisions.
    updated = existing.copy()
    updated[_PUDL_COL] = [
        ferc_to_new[int(row[_FERC_COL])]
        if pd.notna(row[_FERC_COL])
        else eia_to_new[int(row[_EIA_COL])]
        for _, row in existing.iterrows()
    ]

    new_rows: list[dict] = []
    for ferc, eia in matched:
        if ferc not in ferc_to_pudl:
            new_rows.append(
                {
                    _PUDL_COL: ferc_to_new[ferc],
                    _FERC_COL: ferc,
                    _FERC_NAME_COL: ferc_to_name.get(ferc, ""),
                    _EIA_COL: pd.NA,
                    _EIA_NAME_COL: pd.NA,
                    _NOTES_COL: "",
                }
            )
        if eia not in eia_to_pudl:
            new_rows.append(
                {
                    _PUDL_COL: eia_to_new[eia],
                    _FERC_COL: pd.NA,
                    _FERC_NAME_COL: pd.NA,
                    _EIA_COL: eia,
                    _EIA_NAME_COL: eia_to_name.get(eia, ""),
                    _NOTES_COL: "",
                }
            )
    if new_rows:
        updated = pd.concat([updated, pd.DataFrame(new_rows)], ignore_index=True)

    # Flag many-to-many components in the notes column.
    complex_mask = updated[_PUDL_COL].isin(set(complex_components))
    updated.loc[complex_mask, _NOTES_COL] = updated.loc[complex_mask, _NOTES_COL].map(
        _mark_complex
    )

    # Deterministic ordering keeps the diff minimal and the output idempotent.
    updated = updated.sort_values(
        [_PUDL_COL, _FERC_COL, _EIA_COL],
        kind="stable",
        na_position="last",
        ignore_index=True,
    )
    return updated, build_status(decisions), complex_components


def load_decisions(path: Path) -> pd.DataFrame:
    """Read a decision log CSV, returning an empty frame if it does not exist."""
    if not Path(path).exists():
        return pd.DataFrame(
            {
                "utility_id_ferc1": pd.Series(dtype="int64"),
                "outcome": pd.Series(dtype="string"),
                "utility_ids_eia": pd.Series(dtype="string"),
                "uncertain": pd.Series(dtype="bool"),
                "numeric_informed": pd.Series(dtype="bool"),
                "notes": pd.Series(dtype="string"),
                "decided_at": pd.Series(dtype="string"),
            }
        )
    return pd.read_csv(path, dtype={"utility_ids_eia": "string", "notes": "string"})


def promote_from_files(
    decisions_path: Path,
    *,
    map_path: Path = UTILITY_ID_PUDL_CSV,
    status_path: Path = CROSSWALK_STATUS_CSV,
    seed_path: Path = DBT_STATUS_SEED_CSV,
    names_path: Path | None = None,
) -> dict[int, tuple[list[int], list[int]]]:
    """Promote a decision log into the canonical map and status files on disk.

    Args:
        decisions_path: Path to ``decisions.csv`` (the labelling workspace).
        map_path: Output path for ``utility_id_pudl.csv``.
        status_path: Output path for ``ferc1_utility_crosswalk_status.csv``.
        seed_path: Output path for the dbt seed copy of the status CSV.
        names_path: Optional path to ``utility_crosswalk.csv`` for name lookups.

    Returns:
        The many-to-many components (PUDL ID -> ``(ferc_ids, eia_ids)``), so callers can
        surface a warning to the reviewer.
    """
    decisions = load_decisions(decisions_path)
    existing = pd.read_csv(map_path)
    names = pd.read_csv(names_path) if names_path else None
    updated, status, complex_components = promote(decisions, existing, names=names)
    updated.to_csv(map_path, index=False)
    status.to_csv(status_path, index=False)
    seed_path.parent.mkdir(parents=True, exist_ok=True)
    status.to_csv(seed_path, index=False)
    return complex_components
