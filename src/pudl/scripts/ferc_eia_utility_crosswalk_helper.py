"""Helpers for the FERC1-EIA utility crosswalk labelling dashboard.

Combines the three devtools helpers the dashboard used to depend on:

* decision persistence and queue logic (formerly ``crosswalk_store.py``),
* the promote step that folds decisions into ``utility_id_pudl.csv`` (formerly
  ``pudl.glue.ferc1_eia_utility_crosswalk``), and
* candidate cache building and the candidate sources (formerly
  ``crosswalk_candidates.py``).

The candidate builder is also exposed as a CLI::

    ferc_eia_utility_crosswalk_helper --nightly              # build the cache
    ferc_eia_utility_crosswalk_helper --info-only --nightly  # refresh display info
"""

import os
import re
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import click
import duckdb
import pandas as pd
import splink.comparison_library as cl
from splink import DuckDBAPI, Linker, SettingsCreator, block_on

from pudl import PUDL_PACKAGE_DATA_PATH
from pudl.analysis.record_linkage.name_cleaner import (
    CompanyNameCleaner,
    HandleLegalTerms,
)
from pudl.helpers import get_parquet_table
from pudl.logging_helpers import get_logger

logger = get_logger(__name__)

##############################################
# Decision persistence and review queue logic
##############################################

OUTCOMES = ("matched", "no_match", "skipped")
DECISION_COLS = [
    "utility_id_ferc1",
    "outcome",
    "utility_ids_eia",
    "uncertain",
    "numeric_informed",
    "notes",
    "decided_at",
]
CROSSWALK_COLS = [
    "utility_id_ferc1",
    "name_ferc1",
    "utility_id_eia",
    "name_eia",
    "uncertain",
    "numeric_informed",
    "notes",
    "decided_at",
]


def _atomic_write(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    df.to_csv(tmp, index=False)
    Path(tmp).replace(path)


def empty_decisions() -> pd.DataFrame:
    """An empty decisions table with the right columns and dtypes."""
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


def _normalise(df: pd.DataFrame) -> pd.DataFrame:
    """Cast a decisions table to the canonical column order and dtypes."""
    return df[DECISION_COLS].astype(empty_decisions().dtypes.to_dict())


def load_decisions(path: Path) -> pd.DataFrame:
    """Read the decisions file, or return an empty table if it does not exist."""
    if not path.exists():
        return empty_decisions()
    df = pd.read_csv(path, dtype={"utility_ids_eia": "string", "notes": "string"})
    for col in ("uncertain", "numeric_informed"):
        df[col] = df[col].astype(str).str.lower() == "true"
    df["utility_ids_eia"] = df["utility_ids_eia"].fillna("")
    df["notes"] = df["notes"].fillna("")
    return _normalise(df)


def record_decision(
    decisions: pd.DataFrame,
    ferc_id: int,
    outcome: str,
    eia_ids: list[int] | None = None,
    *,
    uncertain: bool = False,
    numeric_informed: bool = False,
    notes: str = "",
    now: datetime | None = None,
) -> pd.DataFrame:
    """Return ``decisions`` with ``ferc_id`` decided (replacing any earlier decision)."""
    if outcome not in OUTCOMES:
        raise ValueError(f"outcome must be one of {OUTCOMES}, got {outcome!r}")
    eia_ids = sorted({int(i) for i in (eia_ids or [])})
    if outcome == "matched" and not eia_ids:
        raise ValueError("A matched decision needs at least one EIA utility ID.")
    if outcome != "matched" and eia_ids:
        raise ValueError(f"A {outcome} decision cannot have EIA utility IDs.")
    stamp = (now or datetime.now(UTC)).isoformat(timespec="seconds")
    row = pd.DataFrame(
        [
            {
                "utility_id_ferc1": int(ferc_id),
                "outcome": outcome,
                "utility_ids_eia": ";".join(str(i) for i in eia_ids),
                "uncertain": bool(uncertain),
                "numeric_informed": bool(numeric_informed),
                "notes": notes.strip(),
                "decided_at": stamp,
            }
        ]
    )
    kept = decisions[decisions["utility_id_ferc1"] != int(ferc_id)]
    return _normalise(pd.concat([kept, row], ignore_index=True))


def undo_last(decisions: pd.DataFrame) -> tuple[pd.DataFrame, int | None]:
    """Remove the most recent decision. Returns the new table and the FERC ID undone."""
    if decisions.empty:
        return decisions, None
    last = decisions["decided_at"].idxmax()
    # Ties (same second) resolve to the later row in file order.
    ties = decisions.index[
        decisions["decided_at"] == decisions.loc[last, "decided_at"]  # type: ignore[bad-index]
    ]
    last = ties[-1]
    ferc_id = int(decisions.loc[last, "utility_id_ferc1"])
    return decisions.drop(index=last).reset_index(drop=True), ferc_id


def build_crosswalk(
    decisions: pd.DataFrame, ferc_names: pd.Series, eia_names: pd.Series
) -> pd.DataFrame:
    """Expand matched decisions into one row per FERC1-EIA pair."""
    rows = []
    for row in decisions[decisions["outcome"] == "matched"].itertuples():
        for eia_id in str(row.utility_ids_eia).split(";"):
            rows.append(
                {
                    "utility_id_ferc1": row.utility_id_ferc1,
                    "name_ferc1": ferc_names.get(row.utility_id_ferc1, ""),
                    "utility_id_eia": int(eia_id),
                    "name_eia": eia_names.get(int(eia_id), ""),
                    "uncertain": row.uncertain,
                    "numeric_informed": row.numeric_informed,
                    "notes": row.notes,
                    "decided_at": row.decided_at,
                }
            )
    return pd.DataFrame(rows, columns=CROSSWALK_COLS).sort_values(
        ["utility_id_ferc1", "utility_id_eia"], ignore_index=True
    )


def save(
    decisions: pd.DataFrame,
    decisions_path: Path,
    crosswalk_path: Path,
    ferc_names: pd.Series,
    eia_names: pd.Series,
) -> None:
    """Write the decisions and the crosswalk derived from them."""
    _atomic_write(decisions, decisions_path)
    _atomic_write(build_crosswalk(decisions, ferc_names, eia_names), crosswalk_path)


def pending_queue(
    ferc_order: list[int], decisions: pd.DataFrame, *, include_skipped: bool = True
) -> list[int]:
    """FERC utilities still to review: undecided first, then skipped ones."""
    outcome = decisions.set_index("utility_id_ferc1")["outcome"]
    undecided = [i for i in ferc_order if i not in outcome.index]
    skipped = [i for i in ferc_order if outcome.get(i) == "skipped"]
    return undecided + (skipped if include_skipped else [])


################################################
# Promotion: fold decisions into utility_id_pudl.csv
################################################

UTILITY_ID_PUDL_CSV = PUDL_PACKAGE_DATA_PATH / "glue" / "utility_id_pudl.csv"
"""Canonical PUDL utility ID map consumed by :mod:`pudl.glue.ferc1_eia`."""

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
        A ``(ferc_to_new, eia_to_new, complex_components)`` tuple.
        ``complex_components`` maps the final PUDL ID of every many-to-many component
        (more than one FERC1 and more than one EIA utility) to its sorted
        ``(ferc_ids, eia_ids)`` members.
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


def promote(
    decisions: pd.DataFrame,
    existing: pd.DataFrame,
    *,
    names: pd.DataFrame | None = None,
) -> tuple[pd.DataFrame, dict[int, tuple[list[int], list[int]]]]:
    """Fold ``matched`` decisions into the canonical utility ID map.

    Args:
        decisions: Decision log (as produced by the labelling dashboard), with
            columns ``utility_id_ferc1``, ``outcome``, ``utility_ids_eia``,
            ``uncertain``, ``numeric_informed``, ``notes`` and ``decided_at``.
        existing: The current ``utility_id_pudl.csv`` as a DataFrame.
        names: Optional lookup of utility names by ID, with columns matching those of
            ``existing``. Used only to supply names for utilities that appear in a
            ``matched`` decision but not yet in ``existing``.

    Returns:
        A ``(updated_map, complex_components)`` tuple: the new ``utility_id_pudl.csv``
        and the many-to-many components (PUDL ID -> ``(ferc_ids, eia_ids)``).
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
    return updated, complex_components


def promote_from_files(
    decisions_path: Path,
    *,
    map_path: Path = UTILITY_ID_PUDL_CSV,
    names_path: Path | None = None,
) -> dict[int, tuple[list[int], list[int]]]:
    """Promote a decision log into the canonical utility ID map on disk.

    Args:
        decisions_path: Path to ``decisions.csv`` (the labelling workspace).
        map_path: Output path for ``utility_id_pudl.csv``.
        names_path: Optional path to ``utility_crosswalk.csv`` for name lookups.

    Returns:
        The many-to-many components (PUDL ID -> ``(ferc_ids, eia_ids)``), so callers can
        surface a warning to the reviewer.
    """
    decisions = load_decisions(decisions_path)
    existing = pd.read_csv(map_path)
    names = pd.read_csv(names_path) if names_path else None
    updated, complex_components = promote(decisions, existing, names=names)
    updated.to_csv(map_path, index=False)
    return complex_components


###############################################
# Candidate generation and cache construction
###############################################

CACHE_DIRNAME = "ferc1_eia_utility_candidates"

SOURCES = ("local", "s3")
REQUIRED_TABLES = (
    "core_ferc1__yearly_identification_certification",
    "core_ferc1__yearly_operating_revenues_sched300",
    "out_eia__yearly_utilities",
    "core_eia861__yearly_sales",
)

NIGHTLY_URL = "s3://pudl.catalyst.coop/nightly"

MATCH_COLS = {
    "utility_name": {"eia": "utility_name_eia", "ferc": "utility_name_ferc1"},
    "street_address": {"eia": "street_address", "ferc": "office_street_address"},
    "city": {"eia": "city", "ferc": "office_city"},
    "zip": {"eia": "zip_code", "ferc": "office_zip"},
    "state": {"eia": "state", "ferc": "office_state"},
}
ID_COLS = {"eia": "utility_id_eia", "ferc": "utility_id_ferc1"}
MODEL_COLS = [
    "utility_name",
    "street_address",
    "zip",
    "state",
    "customers",
    "sales_mwh",
    "record_id",
    "report_year",
    *ID_COLS.values(),
]
PAIR_KEY = ["utility_id_ferc1", "utility_id_eia"]

# Expanded before token comparison. Both sides are expanded the same way.
ABBREVIATIONS = {
    "elec": "electric",
    "coop": "cooperative",
    "pub": "public",
    "serv": "service",
    "svc": "service",
    "assn": "association",
    "assoc": "association",
    "util": "utility",
    "utils": "utilities",
    "pwr": "power",
    "engy": "energy",
    "cnty": "county",
    "cty": "county",
    "membership": "member",
    "mem": "member",
}
STOPWORD_TOKENS = {"of", "the", "and", "for", "a", "an"}
# Too common to count as evidence of a shared name on their own.
GENERIC_TOKENS = {
    "electric",
    "power",
    "energy",
    "light",
    "utility",
    "utilities",
    "service",
    "public",
    "cooperative",
    "association",
    "member",
    "water",
    "gas",
    "city",
    "county",
    "rural",
    "generation",
    "transmission",
    "holdings",
    "systems",
}
STREET_SUFFIXES = {
    "street": "st",
    "avenue": "ave",
    "road": "rd",
    "boulevard": "blvd",
    "drive": "dr",
    "highway": "hwy",
    "parkway": "pkwy",
    "place": "pl",
    "north": "n",
    "south": "s",
    "east": "e",
    "west": "w",
}
RANKED_SOURCES = ("name_jw", "name_token", "location", "numeric")

FEATURE_COLS = ["customers", "sales_mwh"]
# Smaller values are placeholders (FERC reports 1 customer for wholesale-only
# utilities, for example) and agree by coincidence, so they are treated as missing.
MINIMUM_VALUES = {"customers": 100, "sales_mwh": 1000}


def load_table(table_name: str, nightly: bool) -> pd.DataFrame:
    """Load a PUDL table from $PUDL_OUTPUT parquet files or the nightly S3 build."""
    if nightly:
        return pd.read_parquet(f"{NIGHTLY_URL}/{table_name}.parquet")
    return get_parquet_table(table_name)


def load_numeric_features(
    load_table: Callable[[str], pd.DataFrame],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return utility-year ``customers`` and ``sales_mwh`` for FERC1 and EIA.

    Args:
        load_table: Function that loads a PUDL table by name.

    Returns:
        ``(ferc_features, eia_features)`` keyed by ``utility_id_ferc1`` /
        ``utility_id_eia`` and ``report_year``. Values below ``MINIMUM_VALUES`` are
        set to null.
    """
    revenues = load_table("core_ferc1__yearly_operating_revenues_sched300")
    ferc = (
        revenues.loc[revenues["revenue_type"] == "sales_to_ultimate_consumers"]
        .rename(columns={"avg_customers_per_month": "customers"})
        .groupby(["utility_id_ferc1", "report_year"], as_index=False)[FEATURE_COLS]
        .sum(min_count=1)
    )
    sales = load_table("core_eia861__yearly_sales")
    sales = sales.assign(report_year=pd.to_datetime(sales["report_date"]).dt.year)
    eia = sales.groupby(["utility_id_eia", "report_year"], as_index=False)[
        FEATURE_COLS
    ].sum(min_count=1)
    for frame in (ferc, eia):
        for col in FEATURE_COLS:
            frame[col] = frame[col].where(frame[col] >= MINIMUM_VALUES[col])
    return ferc, eia


def numeric_comparisons() -> list:
    """Splink comparisons on the numeric features (null, then closeness levels)."""
    import splink.comparison_level_library as cll

    return [
        cl.CustomComparison(
            [
                cll.NullLevel(col),
                *[
                    cll.PercentageDifferenceLevel(col, threshold)
                    for threshold in (0.01, 0.025, 0.05, 0.10, 0.25)
                ],
                cll.ElseLevel(),
            ],
            output_column_name=col,
            comparison_description=f"{col} percentage difference",
        )
        for col in FEATURE_COLS
    ]


def numeric_blocking_rule():
    """Splink blocking rule: same year, customers within 2.5%, sales within 5%."""
    from splink.blocking_rule_library import CustomRule

    return CustomRule(
        "l.report_year = r.report_year "
        "and l.customers is not null and r.customers is not null "
        "and abs(l.customers - r.customers) "
        "<= 0.025 * greatest(l.customers, r.customers) "
        "and (l.sales_mwh is null or r.sales_mwh is null "
        "or abs(l.sales_mwh - r.sales_mwh) "
        "<= 0.05 * greatest(l.sales_mwh, r.sales_mwh))"
    )


def prepare_records(
    raw: pd.DataFrame, dataset: str, features: pd.DataFrame
) -> pd.DataFrame:
    """Clean one side's records for matching and keep raw values for display."""
    df = raw.rename(
        columns={cols[dataset]: name for name, cols in MATCH_COLS.items()}
    ).copy()
    if dataset == "eia":
        df["report_year"] = pd.to_datetime(df["report_date"]).dt.year
    # Splink needs unique records: keep one row per utility-year.
    df = df.drop_duplicates([ID_COLS[dataset], "report_year"])
    df = df.merge(features, on=[ID_COLS[dataset], "report_year"], how="left")
    df = df.reset_index(drop=True)
    df["record_id"] = df.index.astype("string")
    for col in MATCH_COLS:
        df[f"{col}_raw"] = df[col]
        df[col] = (
            df[col].astype("string").str.strip().str.lower().replace("", pd.NA)  # type: ignore[no-matching-overload]
        )
    df["utility_name"] = CompanyNameCleaner(
        handle_legal_terms=HandleLegalTerms.REMOVE
    ).clean_series(df["utility_name"])
    # Splink vertically concatenates inputs, so both need the same schema.
    for id_col in ID_COLS.values():
        df[id_col] = (
            df[id_col].astype("Int64")
            if id_col in df
            else pd.Series(pd.NA, index=df.index, dtype="Int64")
        )
    return df


def predict_unsupervised(
    eia_df: pd.DataFrame,
    ferc_df: pd.DataFrame,
    min_probability: float,
    seed: int,
    *,
    numeric: bool = True,
) -> pd.DataFrame:
    """Train a Splink model without labels (EM) and score candidate record pairs."""
    settings = SettingsCreator(
        link_type="link_only",
        unique_id_column_name="record_id",
        comparisons=[
            cl.NameComparison(
                "utility_name", jaro_winkler_thresholds=[0.97, 0.93, 0.88]
            ),
            cl.NameComparison("street_address", jaro_winkler_thresholds=[0.97]),
            cl.ExactMatch("state").configure(term_frequency_adjustments=True),
            cl.ExactMatch("zip").configure(term_frequency_adjustments=True),
            *(numeric_comparisons() if numeric else []),
        ],
        blocking_rules_to_generate_predictions=[
            block_on("report_year", "state"),
            block_on("report_year", "zip"),
            *([numeric_blocking_rule()] if numeric else []),
        ],
        probability_two_random_records_match=1 / len(eia_df),
    )
    db_api = DuckDBAPI()
    linker = Linker(
        [
            db_api.register(eia_df[MODEL_COLS], dataset_display_name="eia"),
            db_api.register(ferc_df[MODEL_COLS], dataset_display_name="ferc"),
        ],
        settings=settings,
    )
    linker.training.estimate_u_using_random_sampling(
        max_pairs=1e6, seed=seed, min_count_per_level=None
    )
    for rule in (block_on("report_year", "state"), block_on("report_year", "zip")):
        linker.training.estimate_parameters_using_expectation_maximisation(rule)
    return linker.inference.predict(
        threshold_match_probability=min_probability
    ).as_pandas_dataframe()[["record_id_l", "record_id_r", "match_probability"]]


def aggregate_to_utility_pairs(
    predictions: pd.DataFrame, eia_df: pd.DataFrame, ferc_df: pd.DataFrame
) -> pd.DataFrame:
    """Aggregate record-pair scores to one row per (FERC1, EIA) utility pair."""
    return (
        predictions.merge(
            eia_df[["record_id", "utility_id_eia", "report_year"]],
            left_on="record_id_l",
            right_on="record_id",
        )
        .merge(
            ferc_df[["record_id", "utility_id_ferc1"]],
            left_on="record_id_r",
            right_on="record_id",
        )
        .groupby(PAIR_KEY, as_index=False)
        .agg(
            match_probability=("match_probability", "max"),
            n_matching_years=("report_year", "nunique"),
            first_year=("report_year", "min"),
            last_year=("report_year", "max"),
        )
    )


def exact_name_pairs(eia_df: pd.DataFrame, ferc_df: pd.DataFrame) -> pd.DataFrame:
    """Utility pairs that share a cleaned name in any year."""
    names = ["utility_name"]
    return (
        ferc_df.dropna(subset=names)[[*names, "utility_id_ferc1"]]
        .merge(eia_df.dropna(subset=names)[[*names, "utility_id_eia"]], on=names)[
            PAIR_KEY
        ]
        .drop_duplicates()
        .astype("int64")
        .assign(exact_name_match=True)
    )


def similar_name_pairs(
    eia_df: pd.DataFrame, ferc_df: pd.DataFrame, min_similarity: float
) -> pd.DataFrame:
    """Utility pairs with similar cleaned names, compared without any blocking."""
    ferc_names = (
        ferc_df.dropna(subset=["utility_name"])[["utility_id_ferc1", "utility_name"]]
        .drop_duplicates()
        .astype({"utility_name": str, "utility_id_ferc1": "int64"})
    )
    eia_names = (
        eia_df.dropna(subset=["utility_name"])[["utility_id_eia", "utility_name"]]
        .drop_duplicates()
        .astype({"utility_name": str, "utility_id_eia": "int64"})
    )
    con = duckdb.connect()
    con.register("ferc_names", ferc_names)
    con.register("eia_names", eia_names)
    return con.sql(
        """
        SELECT f.utility_id_ferc1, e.utility_id_eia,
               max(jaro_winkler_similarity(f.utility_name, e.utility_name))
                   AS name_similarity
        FROM ferc_names f CROSS JOIN eia_names e
        GROUP BY f.utility_id_ferc1, e.utility_id_eia
        HAVING name_similarity >= $min_similarity
        """,
        params={"min_similarity": min_similarity},
    ).df()


def numeric_agreement_pairs(
    eia_df: pd.DataFrame, ferc_df: pd.DataFrame
) -> pd.DataFrame:
    """Utility pairs whose customers and sales agree in at least one year."""
    ferc = ferc_df[["utility_id_ferc1", "report_year", "customers", "sales_mwh"]]
    eia = eia_df[["utility_id_eia", "report_year", "customers", "sales_mwh"]]
    con = duckdb.connect()
    con.register("ferc", ferc.astype({"utility_id_ferc1": "int64"}))
    con.register("eia", eia.astype({"utility_id_eia": "int64"}))
    return con.sql(
        """
        SELECT f.utility_id_ferc1, e.utility_id_eia,
               count(*) AS numeric_years_agree,
               max(f.report_year) AS numeric_year
        FROM ferc f JOIN eia e ON f.report_year = e.report_year
        WHERE f.customers IS NOT NULL AND e.customers IS NOT NULL
          AND CASE
                WHEN f.sales_mwh IS NULL OR e.sales_mwh IS NULL
                  THEN abs(f.customers - e.customers)
                       <= 0.01 * greatest(f.customers, e.customers)
                ELSE abs(f.customers - e.customers)
                       <= 0.02 * greatest(f.customers, e.customers)
                     AND abs(f.sales_mwh - e.sales_mwh)
                       <= 0.03 * greatest(f.sales_mwh, e.sales_mwh)
              END
        GROUP BY f.utility_id_ferc1, e.utility_id_eia
        """
    ).df()


def tokenize(name: Any) -> list[str]:
    """Split a cleaned name into sorted unique tokens, expanding abbreviations."""
    tokens: set[str] = set()
    for word in re.findall(r"[a-z0-9]+", str(name).lower()):
        for token in ABBREVIATIONS.get(word, word).split():
            if token not in STOPWORD_TOKENS:
                tokens.add(token)
    return sorted(tokens)


def normalise_street(street: Any) -> str | None:
    """Lowercase a street address and abbreviate common words, or return None."""
    if pd.isna(street):
        return None
    text = re.sub(r"\b(suite|ste|floor|fl|room|rm)\b.*$", "", str(street).lower())
    words = re.findall(r"[a-z0-9]+", text)
    text = " ".join(STREET_SUFFIXES.get(word, word) for word in words)
    return text if len(text) >= 6 else None


def token_name_pairs(
    eia_df: pd.DataFrame, ferc_df: pd.DataFrame, top_k: int, min_jaccard: float = 0.34
) -> pd.DataFrame:
    """Top-``top_k`` EIA utilities per FERC utility by token-set Jaccard similarity."""

    def names(df: pd.DataFrame, id_col: str) -> pd.DataFrame:
        out = df.dropna(subset=["utility_name"])[[id_col, "utility_name"]]
        out = out.drop_duplicates().astype({id_col: "int64"})
        out["tokens"] = out["utility_name"].map(tokenize)
        return out[out["tokens"].map(len) > 0][[id_col, "tokens"]]

    ferc_names = names(ferc_df, "utility_id_ferc1")
    eia_names = names(eia_df, "utility_id_eia")
    con = duckdb.connect()
    con.register("ferc_names", ferc_names)
    con.register("eia_names", eia_names)
    pairs = con.sql(
        """
        SELECT utility_id_ferc1, utility_id_eia, max(jaccard) AS token_similarity
        FROM (
            SELECT f.utility_id_ferc1, e.utility_id_eia,
                   len(list_intersect(f.tokens, e.tokens)) * 1.0
                   / len(list_distinct(list_concat(f.tokens, e.tokens))) AS jaccard
            FROM ferc_names f CROSS JOIN eia_names e
        )
        WHERE jaccard >= $min_jaccard
        GROUP BY utility_id_ferc1, utility_id_eia
        """,
        params={"min_jaccard": min_jaccard},
    ).df()
    return rank_per_ferc(pairs, "token_similarity", top_k, "name_token_rank")


def rank_per_ferc(
    pairs: pd.DataFrame, score_col: str, top_k: int, rank_col: str
) -> pd.DataFrame:
    """Rank EIA candidates within each FERC utility (1 = best) and keep the top k."""
    pairs = pairs.sort_values(
        ["utility_id_ferc1", score_col, "utility_id_eia"],
        ascending=[True, False, True],
    )
    pairs[rank_col] = pairs.groupby("utility_id_ferc1").cumcount() + 1
    return pairs[pairs[rank_col] <= top_k]


def location_pairs(eia_df: pd.DataFrame, ferc_df: pd.DataFrame) -> pd.DataFrame:
    """Pairs sharing a street address and zip, or a zip and a distinctive name token."""

    def places(df: pd.DataFrame, id_col: str) -> pd.DataFrame:
        out = pd.DataFrame(
            {
                id_col: df[id_col].astype("int64"),
                "zip5": df["zip"].astype("string").str.extract(r"(\d{5})")[0],
                "street": df["street_address_raw"].map(normalise_street),
                "tokens": df["utility_name"].map(
                    lambda n: [t for t in tokenize(n) if t not in GENERIC_TOKENS]
                ),
            }
        )
        return out.dropna(subset=["zip5"]).drop_duplicates([id_col, "zip5", "street"])

    ferc = places(ferc_df, "utility_id_ferc1")
    eia = places(eia_df, "utility_id_eia")
    merged = ferc.merge(eia, on="zip5", suffixes=("_ferc1", "_eia"))
    same_street = (
        (
            merged["street_ferc1"].notna()
            & (merged["street_ferc1"] == merged["street_eia"])
        )
        .fillna(False)
        .astype(bool)
    )
    shared_token = [
        bool(set(a) & set(b))
        for a, b in zip(merged["tokens_ferc1"], merged["tokens_eia"], strict=True)
    ]
    merged["location_match"] = [
        "street+zip" if street else "zip+name token" for street in same_street
    ]
    merged = merged[same_street | pd.Series(shared_token, index=merged.index)]
    merged["location_rank"] = (merged["location_match"] != "street+zip").map(
        {False: 1, True: 10}
    )
    return (
        merged.sort_values("location_rank")
        .drop_duplicates(PAIR_KEY)[[*PAIR_KEY, "location_match", "location_rank"]]
        .reset_index(drop=True)
    )


def model_pairs(
    eia_df: pd.DataFrame,
    ferc_df: pd.DataFrame,
    ferc_ids: set[int],
    min_probability: float,
    seed: int,
) -> pd.DataFrame:
    """Utility pairs scored by two unsupervised Splink models."""
    parts: list[pd.DataFrame] = []
    for column, numeric in (("model_numeric", True), ("model_name_address", False)):
        predictions = predict_unsupervised(
            eia_df, ferc_df, min_probability, seed, numeric=numeric
        )
        scored = aggregate_to_utility_pairs(predictions, eia_df, ferc_df)
        parts.append(
            scored[scored["utility_id_ferc1"].isin(ferc_ids)][
                [*PAIR_KEY, "match_probability"]
            ].rename(columns={"match_probability": column})
        )
    out = parts[0]
    for scored in parts[1:]:
        out = out.merge(scored, on=PAIR_KEY, how="outer")
    return out


def collect_candidates(
    sources: dict[str, pd.DataFrame], top_per_source: int, max_candidates: int
) -> pd.DataFrame:
    """Combine the sources, flag which found each pair, and select what to review."""
    frames = [
        frame.astype({"utility_id_ferc1": "int64", "utility_id_eia": "int64"})
        for frame in sources.values()
    ]
    merged = frames[0]
    for frame in frames[1:]:
        merged = merged.merge(frame, on=PAIR_KEY, how="outer")
    for col in ("model_numeric", "model_name_address"):
        if col not in merged:
            merged[col] = float("nan")
    merged["name_exact"] = merged["exact_name_match"].fillna(False).astype(bool)
    flags = pd.DataFrame(index=merged.index)
    flags["name_exact"] = merged["name_exact"]
    for source in RANKED_SOURCES:
        flags[source] = merged[f"{source}_rank"].notna()
    flags["model"] = (
        merged[["model_numeric", "model_name_address"]].max(axis=1).fillna(0) > 0
    )
    merged["n_sources"] = flags.sum(axis=1)
    merged["sources"] = flags.apply(
        lambda row: ",".join(name for name, hit in row.items() if hit), axis=1
    )
    ranks = merged[[f"{s}_rank" for s in RANKED_SOURCES]]
    merged["best_rank"] = ranks.min(axis=1).fillna(1e6)
    protected = (merged["n_sources"] >= 2) | merged["name_exact"] | flags["model"]
    merged["protected"] = protected
    keep = protected | (merged["best_rank"] <= top_per_source)
    merged = merged[keep].sort_values(
        ["utility_id_ferc1", "protected", "n_sources", "best_rank"],
        ascending=[True, False, False, True],
    )
    merged["candidate_rank"] = merged.groupby("utility_id_ferc1").cumcount() + 1
    return merged[(merged["candidate_rank"] <= max_candidates) | merged["protected"]]


def latest_info(df: pd.DataFrame, id_col: str, suffix: str) -> pd.DataFrame:
    """Names, latest raw address and years active for each utility."""
    df = df.sort_values("report_year")
    grouped = df.groupby(id_col)
    info = pd.DataFrame(
        {
            f"all_names_{suffix}": grouped["utility_name_raw"].agg(
                lambda col: "; ".join(dict.fromkeys(col.dropna().astype(str)))[:160]
            ),
            f"first_year_{suffix}": grouped["report_year"].min(),
            f"last_year_{suffix}": grouped["report_year"].max(),
        }
    )
    latest = grouped.tail(1).set_index(id_col)
    for raw, name in (
        ("utility_name_raw", f"name_{suffix}"),
        ("street_address_raw", f"street_{suffix}"),
        ("city_raw", f"city_{suffix}"),
        ("state_raw", f"state_{suffix}"),
        ("zip_raw", f"zip_{suffix}"),
    ):
        info[name] = latest[raw]
    return info


def cache_dir(source: str = "s3") -> Path:
    """The candidate cache directory for a data source under ``$PUDL_OUTPUT``.

    Args:
        source: ``"local"`` (parquet files in ``$PUDL_OUTPUT``) or ``"s3"`` (the nightly
            build). The caches are kept apart because the two can differ.
    """
    if source not in SOURCES:
        raise ValueError(f"source must be one of {SOURCES}, got {source!r}")
    root = os.environ.get("PUDL_OUTPUT")
    if not root:
        raise RuntimeError("PUDL_OUTPUT is not set; it is where the cache is stored.")
    return Path(root) / CACHE_DIRNAME / source


def cache_exists(source: str = "s3") -> bool:
    """Whether all three cache files exist for ``source``."""
    directory = cache_dir(source)
    return all(
        (directory / name).exists()
        for name in ("candidates.parquet", "ferc_info.parquet", "eia_info.parquet")
    )


def missing_local_tables() -> list[str]:
    """Required tables that are not in ``$PUDL_OUTPUT/parquet`` (empty if all there)."""
    root = os.environ.get("PUDL_OUTPUT")
    if not root:
        return list(REQUIRED_TABLES)
    return [
        name
        for name in REQUIRED_TABLES
        if not (Path(root) / "parquet" / f"{name}.parquet").exists()
    ]


def _info_with_features(df: pd.DataFrame, id_col: str, suffix: str) -> pd.DataFrame:
    info = latest_info(df, id_col, suffix)
    # ``latest_info`` takes the last year's row, whose address is often blank even when
    # earlier years have one. Show the most recent non-blank value of each field.
    ordered = df.sort_values("report_year")
    for raw, name in (
        ("street_address_raw", f"street_{suffix}"),
        ("city_raw", f"city_{suffix}"),
        ("state_raw", f"state_{suffix}"),
        ("zip_raw", f"zip_{suffix}"),
    ):
        cleaned = ordered[raw].where(ordered[raw].astype("string").str.strip() != "")
        info[name] = cleaned.groupby(ordered[id_col]).last().reindex(info.index)
    features = (
        df.sort_values("report_year")
        .groupby(id_col)
        .agg(
            max_customers=("customers", "max"),
            max_sales_mwh=("sales_mwh", "max"),
        )
    )
    return info.join(features)


def _load_records(nightly: bool) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Prepared (EIA, FERC1) records with the numeric features."""
    ferc_features, eia_features = load_numeric_features(
        lambda name: load_table(name, nightly)
    )
    eia_df = prepare_records(
        load_table("out_eia__yearly_utilities", nightly), "eia", eia_features
    )
    ferc_df = prepare_records(
        load_table("core_ferc1__yearly_identification_certification", nightly),
        "ferc",
        ferc_features,
    )
    return eia_df, ferc_df


def build_info(*, nightly: bool) -> None:
    """Rewrite only the display info files (fast; leaves the candidates alone)."""
    eia_df, ferc_df = _load_records(nightly)
    out = cache_dir("s3" if nightly else "local")
    out.mkdir(parents=True, exist_ok=True)
    _info_with_features(ferc_df, "utility_id_ferc1", "ferc1").reset_index().to_parquet(
        out / "ferc_info.parquet", index=False
    )
    _info_with_features(eia_df, "utility_id_eia", "eia").reset_index().to_parquet(
        out / "eia_info.parquet", index=False
    )


def build_cache(
    *,
    nightly: bool,
    model: bool = True,
    top_per_source: int = 3,
    max_candidates: int = 10,
    min_name_similarity: float = 0.80,
    min_model_probability: float = 0.5,
    seed: int = 1234,
) -> Path:
    """Compute candidates for all FERC1 utilities and write the cache files."""
    eia_df, ferc_df = _load_records(nightly)
    ferc_ids = set(ferc_df["utility_id_ferc1"].astype(int))
    sources = {
        "name_exact": exact_name_pairs(eia_df, ferc_df),
        "name_jw": rank_per_ferc(
            similar_name_pairs(eia_df, ferc_df, min_name_similarity),
            "name_similarity",
            5,
            "name_jw_rank",
        ),
        "name_token": token_name_pairs(eia_df, ferc_df, 5),
        "location": location_pairs(eia_df, ferc_df),
    }
    numeric = numeric_agreement_pairs(eia_df, ferc_df)
    sources["numeric"] = rank_per_ferc(
        numeric.assign(neg_years=-numeric["numeric_years_agree"]),
        "neg_years",
        5,
        "numeric_rank",
    ).drop(columns="neg_years")
    if model:
        # Unsupervised: u values by random sampling, m values by expectation
        # maximisation. Uses the numeric comparisons.
        sources["model"] = model_pairs(
            eia_df, ferc_df, ferc_ids, min_model_probability, seed
        )
    for name, frame in sources.items():
        logger.info(f"source {name}: {len(frame)} pairs")
    candidates = collect_candidates(sources, top_per_source, max_candidates)
    keep = [
        "utility_id_ferc1",
        "utility_id_eia",
        "sources",
        "n_sources",
        "name_exact",
        "name_similarity",
        "token_similarity",
        "location_match",
        "numeric_years_agree",
        "model_numeric",
        "model_name_address",
    ]
    for col in keep:
        if col not in candidates:
            candidates[col] = pd.NA
    candidates = candidates[keep].astype(
        {"utility_id_ferc1": "int64", "utility_id_eia": "int64"}
    )
    out = cache_dir("s3" if nightly else "local")
    out.mkdir(parents=True, exist_ok=True)
    candidates.to_parquet(out / "candidates.parquet", index=False)
    _info_with_features(ferc_df, "utility_id_ferc1", "ferc1").reset_index().to_parquet(
        out / "ferc_info.parquet", index=False
    )
    _info_with_features(eia_df, "utility_id_eia", "eia").reset_index().to_parquet(
        out / "eia_info.parquet", index=False
    )
    logger.info(
        f"Wrote {len(candidates)} candidates for "
        f"{candidates['utility_id_ferc1'].nunique()} of {len(ferc_ids)} FERC utilities "
        f"to {out}"
    )
    return out


@click.command(context_settings={"help_option_names": ["-h", "--help"]})
@click.option(
    "--nightly",
    is_flag=True,
    help="Read inputs from the nightly S3 build instead of $PUDL_OUTPUT.",
)
@click.option("--model/--no-model", default=True, show_default=True)
@click.option("--seed", type=int, default=1234, show_default=True)
@click.option(
    "--info-only",
    is_flag=True,
    help="Only rewrite the names/addresses used for display (fast).",
)
def main(nightly: bool, model: bool, seed: int, info_only: bool) -> None:
    """Build the candidate cache used by the crosswalk labelling dashboard."""
    if info_only:
        build_info(nightly=nightly)
        return
    build_cache(nightly=nightly, model=model, seed=seed)


if __name__ == "__main__":
    main()
