"""Static EPA (CAMD) ⇄ EIA crosswalk — deterministic port.

Re-implements the upstream crosswalk's matching (``r-epa-eia-crosswalk.Rmd``)
in Python, using EASEY bulk data for the CAMD side and raw EIA-860 identifiers
for the EIA side. Produces the same ID columns PUDL consumes for
``core_epa__assn_eia_epacamd``.

The CAMD unit universe is a *static* union of EASEY's yearly facility snapshots
from ``EARLIEST_YEAR`` through ``EIA_YEAR`` (a retired unit drops out of later
snapshots, so pre-EARLIEST retirees are naturally excluded).
"""

from __future__ import annotations

import re
from pathlib import Path

import eia860_raw
import epa_easey
import pandas as pd

from pudl.workspace.setup import PudlPaths

EIA_YEAR = 2024
EARLIEST_YEAR = 2010

_HERE = Path(__file__).resolve().parent
PLANT_XWALK_PATH = _HERE / "epa_eia_plant_id_crosswalk.csv"
UNIT_MANUAL_MATCHES_PATH = _HERE / "epa_eia_unit_manual_matches.csv"
UNIT_MANUAL_EXCLUDED_PATH = _HERE / "epa_eia_unit_manual_excluded.csv"

# Exact match-type labels from the upstream R code.
GEN_LABEL = "3_1_Generator (generators) match on plant and gen IDs  Step 1"
BOILER_LABEL = "6_1_EnviroAssoc (boilers and generators) match on plant, boiler, and gen IDs Step 2"


# --- ID modifier functions (each applies ONE transform to the original ID) ---


def special_char(x: str) -> str:
    """Uppercase and delete every non-word character."""
    if pd.isna(x):
        return x
    return re.sub(r"\W", "", str(x)).upper()


def _canonicalize_numeric(s: str) -> str:
    """Mimic R's ``as.character(as.numeric(x))`` (strip leading zeros / trailing .0)."""
    try:
        d = float(s)
    except ValueError:
        return s
    if d.is_integer():
        return str(int(d))
    return repr(d)


def to_numeric(x: str) -> str:
    """Convert numeric strings to their canonical numeric-string form, else unchanged."""
    if pd.isna(x):
        return x
    return _canonicalize_numeric(str(x))


def leading_letters(x: str) -> str:
    """Strip leading alpha chars, keeping a trailing number or number+letter combo."""
    if pd.isna(x):
        return x
    s = str(x)
    m = re.search(r"\d+$", s)
    if m:
        return _canonicalize_numeric(m.group(0))
    m = re.search(r"\d+[A-Za-z]+$", s)
    if m:
        return m.group(0)
    return s


# --- CAMD side ---


def parse_generators(s) -> list[tuple[str, str | None]]:
    """Parse ``"A1ST (191.8), A1CT (170.1)"`` into [(generator_id, nameplate), ...]."""
    if pd.isna(s) or str(s).strip() == "":
        return []
    out = []
    for token in str(s).split(","):
        token = token.strip()
        m = re.match(r"(.+?)\s*\(([^)]*)\)", token)
        if m:
            out.append((m.group(1).strip(), m.group(2).strip()))
        else:
            out.append((token, None))
    return out


def build_camd_units(
    start_year: int = EARLIEST_YEAR, end_year: int = EIA_YEAR
) -> pd.DataFrame:
    """Build the static CAMD unit table, one row per (plant, unit, generator)."""
    frames = [
        epa_easey.load_or_fetch_facility_attributes(year)
        for year in range(start_year, end_year + 1)
    ]
    all_years = pd.concat(frames, ignore_index=True)

    # Latest attributes per (facility, unit); retired units fall out of later years.
    latest = all_years.sort_values("year").drop_duplicates(
        ["facility_id", "unit_id"], keep="last"
    )

    rows: list[dict] = []
    for rec in latest.itertuples(index=False):
        for gen_id, cap in parse_generators(
            rec.associated_generators_nameplate_capacity_mwe
        ):
            rows.append(
                {
                    "camd_plant_id": rec.facility_id,
                    "camd_unit_id": rec.unit_id,
                    "camd_generator_id": gen_id,
                    "camd_facility_name": rec.facility_name,
                    "camd_nameplate_capacity": pd.to_numeric(cap, errors="coerce"),
                    "camd_fuel_type": rec.primary_fuel_type,
                }
            )

    camd = pd.DataFrame(rows)
    camd["camd_plant_id"] = camd["camd_plant_id"].astype("Int64")
    return camd.drop_duplicates().reset_index(drop=True)


# --- EIA side ---


def _load_plant_xwalk() -> pd.DataFrame:
    return pd.read_csv(PLANT_XWALK_PATH)


def load_unit_manual_matches() -> pd.DataFrame:
    """Load unit-level manual matches (CAMD → EIA generator/boiler overrides)."""
    return pd.read_csv(
        UNIT_MANUAL_MATCHES_PATH,
        dtype={
            "plant_id_epa": "Int64",
            "emissions_unit_id_epa": str,
            "generator_id_epa": str,
            "plant_id_eia": "Int64",
            "boiler_id": str,
            "generator_id": str,
        },
    ).rename(
        columns={
            "plant_id_epa": "camd_plant_id",
            "emissions_unit_id_epa": "camd_unit_id",
            "generator_id_epa": "camd_generator_id",
        }
    )


def load_unit_manual_excluded() -> pd.DataFrame:
    """Load CAMD unit identifiers to exclude from matching."""
    return pd.read_csv(
        UNIT_MANUAL_EXCLUDED_PATH,
        dtype={
            "plant_id_epa": "Int64",
            "emissions_unit_id_epa": str,
            "generator_id_epa": str,
        },
    ).rename(
        columns={
            "plant_id_epa": "camd_plant_id",
            "emissions_unit_id_epa": "camd_unit_id",
            "generator_id_epa": "camd_generator_id",
        }
    )


def apply_plant_reconciliation(
    df: pd.DataFrame, reconcile: bool = True
) -> pd.DataFrame:
    """Add ``mod_eia_plant_id`` (EIA plant recoded to ORIS) and a change flag.

    If ``reconcile`` is False, ``mod_eia_plant_id`` is just ``plant_id_eia``
    (the eGRID/epa-eia plant crosswalk is ignored).
    """
    df = df.copy()
    if not reconcile:
        df["mod_eia_plant_id"] = df["plant_id_eia"]
        df["plant_id_change_flag"] = pd.Series(0, index=df.index, dtype="Int64")
        return df

    xw = _load_plant_xwalk()
    mapping = pd.Series(xw["plant_id_epa"].values, index=xw["plant_id_eia"]).to_dict()
    df["mod_eia_plant_id"] = (
        df["plant_id_eia"].map(mapping).fillna(df["plant_id_eia"]).astype("Int64")
    )
    df["plant_id_change_flag"] = (df["mod_eia_plant_id"] != df["plant_id_eia"]).astype(
        "Int64"
    )
    return df


def build_eia_generators(reconcile_plants: bool = True) -> pd.DataFrame:
    """Load raw EIA generators and (optionally) reconcile plant IDs."""
    return apply_plant_reconciliation(
        eia860_raw.load_or_fetch("generator", EIA_YEAR), reconcile=reconcile_plants
    )


def build_eia_boiler_assn(reconcile_plants: bool = True) -> pd.DataFrame:
    """Load the raw EIA boiler-generator association (and reconcile plants)."""
    return apply_plant_reconciliation(
        eia860_raw.load_or_fetch("boiler_assn", EIA_YEAR), reconcile=reconcile_plants
    )


# --- matching ---


def _keys(df: pd.DataFrame, cols: list[str]) -> list[tuple]:
    return list(zip(*(df[c].tolist() for c in cols), strict=True))


def _unmatched(df: pd.DataFrame, cols: list[str], matched: set[tuple]) -> pd.DataFrame:
    return df.loc[~pd.Series(_keys(df, cols)).isin(matched)]


CAMD_KEY = ["camd_plant_id", "camd_unit_id", "camd_generator_id"]

GEN_SUBSTEPS = [
    (None, f"{GEN_LABEL}a: Exact match"),
    (special_char, f"{GEN_LABEL}b: Modify IDs; remove special chars"),
    (to_numeric, f"{GEN_LABEL}c: Modify IDs; convert to numeric"),
    (leading_letters, f"{GEN_LABEL}d: Modify IDs; remove leading letters"),
]

BOILER_SUBSTEPS = [
    (None, f"{BOILER_LABEL}a: Exact match"),
    (special_char, f"{BOILER_LABEL}b: Modify IDs; remove special chars"),
    (to_numeric, f"{BOILER_LABEL}c: Modify IDs; convert to numeric"),
    (leading_letters, f"{BOILER_LABEL}d: Modify IDs; remove leading letters"),
]


def match_generators(
    camd: pd.DataFrame,
    eia_gen: pd.DataFrame,
    manual_matches: pd.DataFrame | None = None,
    manual_excluded: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Step 1: match CAMD (plant, unit, generator) to EIA generators on plant + gen ID."""
    eia_key = ["plant_id_eia", "generator_id"]
    matched_camd: set[tuple] = set()
    matched_eia: set[tuple] = set()
    parts = []

    if manual_matches is not None and not manual_matches.empty:
        manual = camd.merge(manual_matches, on=CAMD_KEY, how="inner").merge(
            eia_gen, on=eia_key, how="inner"
        )
        manual["match_type_gen"] = "Manual Match"
        parts.append(manual)
        matched_camd.update(_keys(manual, CAMD_KEY))
        matched_eia.update(_keys(manual, eia_key))

    if manual_excluded is not None and not manual_excluded.empty:
        excluded = camd.merge(manual_excluded, on=CAMD_KEY, how="inner")
        excluded["match_type_gen"] = "Manual CAMD Excluded"
        parts.append(excluded)
        matched_camd.update(_keys(excluded, CAMD_KEY))

    for modifier, label in GEN_SUBSTEPS:
        camd_rem = _unmatched(camd, CAMD_KEY, matched_camd).copy()
        eia_rem = _unmatched(eia_gen, eia_key, matched_eia).copy()
        if camd_rem.empty or eia_rem.empty:
            continue

        if modifier is None:
            camd_rem["mod_camd_generator_id"] = camd_rem["camd_generator_id"]
            eia_rem["mod_eia_generator_id"] = eia_rem["generator_id"]
        else:
            camd_rem["mod_camd_generator_id"] = camd_rem["camd_generator_id"].map(
                modifier
            )
            eia_rem["mod_eia_generator_id"] = eia_rem["generator_id"].map(modifier)

        merged = camd_rem.merge(
            eia_rem,
            left_on=["camd_plant_id", "mod_camd_generator_id"],
            right_on=["mod_eia_plant_id", "mod_eia_generator_id"],
        )
        merged["match_type_gen"] = label
        parts.append(merged)

        matched_camd.update(_keys(merged, CAMD_KEY))
        matched_eia.update(_keys(merged, eia_key))

    if not parts:
        return pd.DataFrame()
    return pd.concat(parts, ignore_index=True)


def match_boilers(
    camd: pd.DataFrame,
    eia_boiler: pd.DataFrame,
    manual_matches: pd.DataFrame | None = None,
    manual_excluded: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Step 2: match CAMD (plant, unit, generator) to EIA boilers via EnviroAssoc."""
    eia_key = ["plant_id_eia", "boiler_id", "generator_id"]
    matched_camd: set[tuple] = set()
    matched_eia: set[tuple] = set()
    parts = []

    # Manual matches/exclusions keep their CAMD units (and any EIA boiler pairs)
    # out of deterministic boiler matching; the final "Manual" rows come from the
    # generator step, so no output rows are emitted here.
    if manual_matches is not None and not manual_matches.empty:
        mm = manual_matches[manual_matches["boiler_id"].notna()]
        if not mm.empty:
            manual = camd.merge(mm, on=CAMD_KEY, how="inner").merge(
                eia_boiler, on=eia_key, how="inner"
            )
            matched_camd.update(_keys(manual, CAMD_KEY))
            matched_eia.update(_keys(manual, eia_key))

    if manual_excluded is not None and not manual_excluded.empty:
        excluded = camd.merge(manual_excluded, on=CAMD_KEY, how="inner")
        matched_camd.update(_keys(excluded, CAMD_KEY))

    for modifier, label in BOILER_SUBSTEPS:
        camd_rem = _unmatched(camd, CAMD_KEY, matched_camd).copy()
        eia_rem = _unmatched(eia_boiler, eia_key, matched_eia).copy()
        if camd_rem.empty or eia_rem.empty:
            continue

        if modifier is None:
            camd_rem["mod_camd_unit_id"] = camd_rem["camd_unit_id"]
            camd_rem["mod_camd_generator_id"] = camd_rem["camd_generator_id"]
            eia_rem["mod_eia_boiler_id"] = eia_rem["boiler_id"]
            eia_rem["mod_eia_generator_id"] = eia_rem["generator_id"]
        else:
            camd_rem["mod_camd_unit_id"] = camd_rem["camd_unit_id"].map(modifier)
            camd_rem["mod_camd_generator_id"] = camd_rem["camd_generator_id"].map(
                modifier
            )
            eia_rem["mod_eia_boiler_id"] = eia_rem["boiler_id"].map(modifier)
            eia_rem["mod_eia_generator_id"] = eia_rem["generator_id"].map(modifier)

        merged = camd_rem.merge(
            eia_rem,
            left_on=[
                "camd_plant_id",
                "mod_camd_unit_id",
                "mod_camd_generator_id",
            ],
            right_on=[
                "mod_eia_plant_id",
                "mod_eia_boiler_id",
                "mod_eia_generator_id",
            ],
        )
        merged["match_type_boiler"] = label
        parts.append(merged)

        matched_camd.update(_keys(merged, CAMD_KEY))
        matched_eia.update(_keys(merged, eia_key))

    if not parts:
        return pd.DataFrame()
    return pd.concat(parts, ignore_index=True)


def assemble(
    camd: pd.DataFrame, gen_matches: pd.DataFrame, boiler_matches: pd.DataFrame
) -> pd.DataFrame:
    """Step 3: join generator and boiler matches; append manual and unmatched rows."""
    gen = gen_matches.copy()

    # Manual override rows don't participate in the deterministic generator⟂boiler
    # left join — they carry their own boiler + generator — so split them out and
    # re-add them below (match_type_boiler mirrors match_type_gen).
    is_manual = gen["match_type_gen"].astype(str).str.startswith("Manual", na=False)
    manual_rows = gen[is_manual].copy()
    # Deterministic generator rows carry a (NaN) ``boiler_id`` column when manual
    # matches were included upstream; drop it so the left join below attaches the
    # real boiler from ``boiled`` instead of colliding into boiler_id_x/_y.
    gen_det = gen[~is_manual].drop(columns=["boiler_id"], errors="ignore")

    boiled = boiler_matches[
        CAMD_KEY + ["plant_id_eia", "generator_id", "boiler_id", "match_type_boiler"]
    ].drop_duplicates()

    crosswalk = gen_det.merge(
        boiled,
        on=CAMD_KEY + ["plant_id_eia", "generator_id"],
        how="left",
    )
    crosswalk["match_type_boiler"] = crosswalk["match_type_boiler"].fillna("")

    if not manual_rows.empty:
        manual_rows["match_type_boiler"] = manual_rows["match_type_gen"]
        crosswalk = pd.concat([crosswalk, manual_rows], ignore_index=True)

    # CAMD triples that matched in neither step.
    matched_camd = set(_keys(crosswalk, CAMD_KEY))
    unmatched = camd.loc[~pd.Series(_keys(camd, CAMD_KEY)).isin(matched_camd)].copy()
    if not unmatched.empty:
        unmatched = unmatched.assign(
            plant_id_eia=pd.NA,
            generator_id=pd.NA,
            boiler_id=pd.NA,
            match_type_gen="CAMD Unmatched",
            match_type_boiler="CAMD Unmatched",
        )
        crosswalk = pd.concat([crosswalk, unmatched], ignore_index=True)

    return crosswalk


def build_crosswalk(
    reconcile_plants: bool = True, include_unit_manual: bool = True
) -> pd.DataFrame:
    """Run the full static crosswalk and return the assembled matches."""
    camd = build_camd_units()
    eia_gen = build_eia_generators(reconcile_plants=reconcile_plants)
    eia_boiler = build_eia_boiler_assn(reconcile_plants=reconcile_plants)

    if include_unit_manual:
        manual_matches = load_unit_manual_matches()
        manual_excluded = load_unit_manual_excluded()
    else:
        manual_matches = None
        manual_excluded = None

    gen_matches = match_generators(camd, eia_gen, manual_matches, manual_excluded)
    boiler_matches = match_boilers(camd, eia_boiler, manual_matches, manual_excluded)
    return assemble(camd, gen_matches, boiler_matches)


ORACLE_FILENAME = "epa_eia_crosswalk_review.parquet"
ID_COLS = [
    "camd_plant_id",
    "camd_unit_id",
    "camd_generator_id",
    "eia_plant_id",
    "eia_boiler_id",
    "eia_generator_id",
]


def load_oracle(report_year: int = EIA_YEAR) -> pd.DataFrame:
    """Load the previous crosswalk's output for one report year."""
    path = PudlPaths().pudl_output / ORACLE_FILENAME
    oracle = pd.read_parquet(path)
    return oracle[oracle.report_year == report_year].reset_index(drop=True)


def _norm_label(x) -> str:
    return "" if pd.isna(x) else str(x)


def _keytuples(df: pd.DataFrame) -> list[tuple]:
    return [
        tuple("" if pd.isna(v) else str(v).strip() for v in row)
        for row in zip(*(df[c].tolist() for c in ID_COLS), strict=True)
    ]


def compare_to_oracle(crosswalk: pd.DataFrame) -> dict[str, int]:
    """Compare the new crosswalk to the previous one (same report year)."""
    oracle = load_oracle()
    mine = (
        crosswalk[
            [
                "camd_plant_id",
                "camd_unit_id",
                "camd_generator_id",
                "plant_id_eia",
                "boiler_id",
                "generator_id",
                "match_type_gen",
                "match_type_boiler",
            ]
        ]
        .rename(
            columns={
                "plant_id_eia": "eia_plant_id",
                "boiler_id": "eia_boiler_id",
                "generator_id": "eia_generator_id",
            }
        )
        .reset_index(drop=True)
    )

    mkeys = _keytuples(mine)
    okeys = _keytuples(oracle)
    mset, oset = set(mkeys), set(okeys)
    shared = mset & oset

    o_labels = {
        k: (_norm_label(g), _norm_label(b))
        for k, g, b in zip(
            okeys, oracle["match_type_gen"], oracle["match_type_boiler"], strict=True
        )
    }
    gen_diff = 0
    boiler_diff = 0
    for k, g, b in zip(
        mkeys, mine["match_type_gen"], mine["match_type_boiler"], strict=True
    ):
        if k in shared:
            og, ob = o_labels[k]
            gen_diff += _norm_label(g) != og
            boiler_diff += _norm_label(b) != ob

    only_old_keys = oset - mset
    only_old_matched = sum(
        1
        for k in only_old_keys
        if o_labels[k][0] not in {"CAMD Unmatched", "Manual CAMD Excluded"}
    )

    return {
        "new_rows": len(mine),
        "old_rows": len(oracle),
        "shared": len(shared),
        "only_new": len(mset - oset),
        "only_old": len(only_old_keys),
        "only_old_matched": only_old_matched,
        "gen_label_diffs": int(gen_diff),
        "boiler_label_diffs": int(boiler_diff),
    }


def unmatched_records(crosswalk: pd.DataFrame) -> pd.DataFrame:
    """Return CAMD records the new crosswalk did not match to any EIA generator."""
    return crosswalk[crosswalk["match_type_gen"] == "CAMD Unmatched"].reset_index(
        drop=True
    )


if __name__ == "__main__":
    out = build_crosswalk()
    print(f"crosswalk rows: {len(out)}")
    print(out.groupby("match_type_gen").size().to_string())
    print()
    print(out.groupby("match_type_boiler").size().to_string())
