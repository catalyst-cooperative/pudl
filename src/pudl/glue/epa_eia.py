"""Deterministic EPA (CAMD) to EIA crosswalk matching logic.

Re-implements the upstream crosswalk's matching (``r-epa-eia-crosswalk.Rmd``)
in Python, using the ``epacampdfacility`` tables for the CAMD side and raw
EIA-860 identifiers for the EIA side.
"""

import re

import pandas as pd

import pudl.logging_helpers
from pudl import PUDL_PACKAGE_DATA_PATH

logger = pudl.logging_helpers.get_logger(__name__)

#: Path to the eGRID plant-ID reconciliation table.
PLANT_XWALK_PATH = PUDL_PACKAGE_DATA_PATH / "glue" / "epa_eia_plant_id_crosswalk.csv"

#: CAMD identity triple.
CAMD_KEY = ["plant_id_epa", "emissions_unit_id_epa", "generator_id_epa"]

#: EIA generator identity.
EIA_GEN_KEY = ["plant_id_eia", "generator_id"]

#: EIA boiler identity.
EIA_BOILER_KEY = ["plant_id_eia", "boiler_id", "generator_id"]

#: Exact match-type labels from the upstream R code.
GEN_LABEL = "3_1_Generator (generators) match on plant and gen IDs  Step 1"
BOILER_LABEL = "6_1_EnviroAssoc (boilers and generators) match on plant, boiler, and gen IDs Step 2"


def special_char(x: object) -> object:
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


def to_numeric(x: object) -> object:
    """Convert numeric strings to their canonical numeric-string form, else unchanged."""
    if pd.isna(x):
        return x
    return _canonicalize_numeric(str(x))


def leading_letters(x: object) -> object:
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


def apply_plant_reconciliation(df: pd.DataFrame) -> pd.DataFrame:
    """Add ``mod_eia_plant_id`` (EIA plant recoded to ORIS) and a change flag.

    The eGRID plant crosswalk maps some EIA plant codes to their CAMD ORIS
    codes. The join later keys on ``plant_id_epa == mod_eia_plant_id``.
    """
    xw = pd.read_csv(PLANT_XWALK_PATH)
    mapping = pd.Series(xw["plant_id_epa"].values, index=xw["plant_id_eia"]).to_dict()
    df = df.copy()
    df["mod_eia_plant_id"] = (
        df["plant_id_eia"].map(mapping).fillna(df["plant_id_eia"]).astype("Int64")
    )
    df["plant_id_change_flag"] = (df["mod_eia_plant_id"] != df["plant_id_eia"]).astype(
        "Int64"
    )
    return df


def _keys(df: pd.DataFrame, cols: list[str]) -> list[tuple]:
    return list(zip(*(df[c].tolist() for c in cols), strict=True))


def _unmatched(df: pd.DataFrame, cols: list[str], matched: set[tuple]) -> pd.DataFrame:
    keys = _keys(df, cols)
    return df[[k not in matched for k in keys]]


def match_generators(camd: pd.DataFrame, eia_gen: pd.DataFrame) -> pd.DataFrame:
    """Step 1: match CAMD (plant, unit, generator) to EIA generators on plant + gen ID."""
    matched_camd: set[tuple] = set()
    matched_eia: set[tuple] = set()
    parts = []

    for modifier, label in GEN_SUBSTEPS:
        camd_rem = _unmatched(camd, CAMD_KEY, matched_camd).copy()
        eia_rem = _unmatched(eia_gen, EIA_GEN_KEY, matched_eia).copy()
        if camd_rem.empty or eia_rem.empty:
            continue

        if modifier is None:
            camd_rem["mod_camd_generator_id"] = camd_rem["generator_id_epa"]
            eia_rem["mod_eia_generator_id"] = eia_rem["generator_id"]
        else:
            camd_rem["mod_camd_generator_id"] = camd_rem["generator_id_epa"].map(
                modifier
            )
            eia_rem["mod_eia_generator_id"] = eia_rem["generator_id"].map(modifier)

        camd_rem["mod_camd_generator_id"] = camd_rem["mod_camd_generator_id"].astype(
            "string"
        )
        eia_rem["mod_eia_generator_id"] = eia_rem["mod_eia_generator_id"].astype(
            "string"
        )

        merged = camd_rem.merge(
            eia_rem,
            left_on=["plant_id_epa", "mod_camd_generator_id"],
            right_on=["mod_eia_plant_id", "mod_eia_generator_id"],
        )
        merged["match_type_gen"] = label
        parts.append(merged)

        matched_camd.update(_keys(merged, CAMD_KEY))
        matched_eia.update(_keys(merged, EIA_GEN_KEY))

    if not parts:
        return pd.DataFrame()
    return pd.concat(parts, ignore_index=True)


def match_boilers(camd: pd.DataFrame, eia_boiler: pd.DataFrame) -> pd.DataFrame:
    """Step 2: match CAMD (plant, unit, generator) to EIA boilers via EnviroAssoc."""
    matched_camd: set[tuple] = set()
    matched_eia: set[tuple] = set()
    parts = []

    for modifier, label in BOILER_SUBSTEPS:
        camd_rem = _unmatched(camd, CAMD_KEY, matched_camd).copy()
        eia_rem = _unmatched(eia_boiler, EIA_BOILER_KEY, matched_eia).copy()
        if camd_rem.empty or eia_rem.empty:
            continue

        if modifier is None:
            camd_rem["mod_camd_unit_id"] = camd_rem["emissions_unit_id_epa"]
            camd_rem["mod_camd_generator_id"] = camd_rem["generator_id_epa"]
            eia_rem["mod_eia_boiler_id"] = eia_rem["boiler_id"]
            eia_rem["mod_eia_generator_id"] = eia_rem["generator_id"]
        else:
            camd_rem["mod_camd_unit_id"] = camd_rem["emissions_unit_id_epa"].map(
                modifier
            )
            camd_rem["mod_camd_generator_id"] = camd_rem["generator_id_epa"].map(
                modifier
            )
            eia_rem["mod_eia_boiler_id"] = eia_rem["boiler_id"].map(modifier)
            eia_rem["mod_eia_generator_id"] = eia_rem["generator_id"].map(modifier)

        camd_rem["mod_camd_unit_id"] = camd_rem["mod_camd_unit_id"].astype("string")
        camd_rem["mod_camd_generator_id"] = camd_rem["mod_camd_generator_id"].astype(
            "string"
        )
        eia_rem["mod_eia_boiler_id"] = eia_rem["mod_eia_boiler_id"].astype("string")
        eia_rem["mod_eia_generator_id"] = eia_rem["mod_eia_generator_id"].astype(
            "string"
        )

        merged = camd_rem.merge(
            eia_rem,
            left_on=[
                "plant_id_epa",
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
        matched_eia.update(_keys(merged, EIA_BOILER_KEY))

    if not parts:
        return pd.DataFrame()
    return pd.concat(parts, ignore_index=True)


def assemble(
    camd: pd.DataFrame, gen_matches: pd.DataFrame, boiler_matches: pd.DataFrame
) -> pd.DataFrame:
    """Step 3: join generator and boiler matches; append unmatched CAMD rows."""
    boiler_cols = CAMD_KEY + [
        "plant_id_eia",
        "generator_id",
        "boiler_id",
        "match_type_boiler",
    ]
    boiled = (
        boiler_matches[boiler_cols].drop_duplicates()
        if not boiler_matches.columns.empty
        else pd.DataFrame(columns=boiler_cols)
    )

    if gen_matches.columns.empty:
        # No generator matches: every CAMD row is unmatched.
        crosswalk = camd.copy()
        crosswalk["plant_id_eia"] = pd.NA
        crosswalk["generator_id"] = pd.NA
        crosswalk["boiler_id"] = pd.NA
        crosswalk["match_type_gen"] = "CAMD Unmatched"
        crosswalk["match_type_boiler"] = "CAMD Unmatched"
        return crosswalk

    crosswalk = gen_matches.merge(
        boiled,
        on=CAMD_KEY + ["plant_id_eia", "generator_id"],
        how="left",
    )
    crosswalk["match_type_boiler"] = crosswalk["match_type_boiler"].fillna("")

    matched_camd = set(_keys(crosswalk, CAMD_KEY))
    unmatched = _unmatched(camd, CAMD_KEY, matched_camd).copy()
    if not unmatched.empty:
        unmatched["plant_id_eia"] = pd.NA
        unmatched["generator_id"] = pd.NA
        unmatched["boiler_id"] = pd.NA
        unmatched["match_type_gen"] = "CAMD Unmatched"
        unmatched["match_type_boiler"] = "CAMD Unmatched"
        crosswalk = pd.concat([crosswalk, unmatched], ignore_index=True)

    return crosswalk


def build_crosswalk(
    camd: pd.DataFrame, eia_gen: pd.DataFrame, eia_boiler: pd.DataFrame
) -> pd.DataFrame:
    """Run the full deterministic crosswalk and return the assembled matches."""
    eia_gen = apply_plant_reconciliation(eia_gen)
    eia_boiler = apply_plant_reconciliation(eia_boiler)

    gen_matches = match_generators(camd, eia_gen)
    boiler_matches = match_boilers(camd, eia_boiler)
    return assemble(camd, gen_matches, boiler_matches)
