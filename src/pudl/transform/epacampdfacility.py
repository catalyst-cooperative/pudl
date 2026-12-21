"""Transform EPA CAMPD facility/unit attribute data."""

import re

import pandas as pd
from dagster import AssetOut, Output, multi_asset

import pudl.logging_helpers
from pudl.metadata.dfs import POLITICAL_SUBDIVISIONS
from pudl.metadata.dtypes import apply_pudl_dtypes

logger = pudl.logging_helpers.get_logger(__name__)

#: Map EASEY operating status text to snake_case values.
STATUS_MAP = {
    "Operating": "operating",
    "Retired": "retired",
    "Long-term Cold Storage": "long_term_cold_storage",
}

#: Map EPA region numbers to their standard names.
EPA_REGION_MAP = {
    1: "new_england",
    2: "new_york",
    3: "mid_atlantic",
    4: "southeast",
    5: "great_lakes",
    6: "south_central",
    7: "midwest",
    8: "mountains_and_plains",
    9: "pacific_southwest",
    10: "pacific_northwest",
}

COLUMN_RENAME = {
    "facility_id": "plant_id_epa",
    "facility_name": "plant_name_epa",
    "unit_id": "emissions_unit_id_epa",
}

#: Static facility-level fields harvested into the entity table.
STATIC_PLANT_COLS = [
    "plant_name_epa",
    "state",
    "state_id_fips",
    "county",
    "county_id_fips",
    "latitude",
    "longitude",
    "source_category",
    "epa_region_name",
    "nerc_region",
]

#: Physical identity fields that must be invariant for a given plant_id_epa.
INVARIANT_PLANT_COLS = [
    "plant_name_epa",
    "state",
    "county",
    "latitude",
    "longitude",
]

#: Unit-level fields that vary by report year.
SCD_UNIT_COLS = [
    "plant_id_epa",
    "emissions_unit_id_epa",
    "report_year",
    "unit_type",
    "primary_fuel_type",
    "secondary_fuel_type",
    "operating_status",
    "commercial_operation_date",
    "associated_stacks",
    "program_code",
    "owner_operator",
    "so2_phase",
    "nox_phase",
    "so2_controls",
    "nox_controls",
    "pm_controls",
    "hg_controls",
    "max_hourly_hi_rate_mmbtu_hr",
]


def _parse_generators(s: object) -> list[tuple[str, str | None]]:
    """Parse ``"A1ST (191.8), A1CT (170.1)"`` into [(generator_id, nameplate), ...]."""
    if s is None or pd.isna(s):
        return []
    text = str(s).strip()
    if text == "":
        return []
    out = []
    for token in text.split(","):
        token = token.strip()
        m = re.match(r"(.+?)\s*\(([^)]*)\)", token)
        if m:
            out.append((m.group(1).strip(), m.group(2).strip()))
        else:
            out.append((token, None))
    return out


def _snake_case(s: object) -> object:
    """Convert a human-readable string to snake_case."""
    if pd.isna(s):
        return s
    return re.sub(r"[\s-]+", "_", str(s).strip().lower())


def _clean_unit_type(s: object) -> object:
    """Strip start/end date annotations from a unit type string.

    For a type change (``"old (Ended ...), new (Started ...)"``), the old type
    is kept for the transition year; the new type takes over in subsequent
    years, where it is reported as a plain single value. The result is
    snake_cased.
    """
    if pd.isna(s):
        return s
    text = str(s)
    if "(Ended" in text:
        # Type change: keep the old type (the segment marked "(Ended ...)").
        # Split on ", " only when followed by a capital letter, so the comma
        # inside a date ("May 18, 2010") doesn't split the value.
        for segment in re.split(r",\s+(?=[A-Z])", text):
            if "(Ended" in segment:
                return _snake_case(segment.split("(")[0])
    return _snake_case(re.sub(r"\s*\((?:Started|Ended)[^)]*\)", "", text))


def _add_fips_ids(df: pd.DataFrame) -> pd.DataFrame:
    """Add ``state_id_fips`` and ``county_id_fips`` from state and county code."""
    state_fips = POLITICAL_SUBDIVISIONS[["subdivision_code", "state_id_fips"]].dropna()
    df = df.merge(state_fips, left_on="state", right_on="subdivision_code", how="left")
    df = df.drop(columns=["subdivision_code"])
    # EASEY's county_code is "<state abbrev><3-digit county FIPS>" (e.g. "AL097").
    df["county_id_fips"] = df["state_id_fips"] + df["county_code"].str[-3:]
    return df


def _explode_generators(df: pd.DataFrame) -> pd.DataFrame:
    """Explode the associated generator list into one row per unit-generator."""
    rows = []
    for row in df.itertuples(index=False):
        for gen_id, nameplate in _parse_generators(
            row.associated_generators_nameplate_capacity_mwe
        ):
            rows.append(
                {
                    "plant_id_epa": row.plant_id_epa,
                    "emissions_unit_id_epa": row.emissions_unit_id_epa,
                    "generator_id_epa": gen_id,
                    "nameplate_capacity_mw": pd.to_numeric(nameplate, errors="coerce"),
                    "report_year": row.report_year,
                }
            )
    return pd.DataFrame(rows)


def _harvest_plants(df: pd.DataFrame) -> pd.DataFrame:
    """Harvest static plant attributes (latest non-null value per field)."""
    return (
        df.sort_values("report_year", ascending=False)
        .groupby("plant_id_epa", as_index=False)[STATIC_PLANT_COLS]
        .first()
    )


def _plant_value_conflicts(df: pd.DataFrame) -> dict[str, int]:
    """Count plants with more than one distinct non-null value per field.

    These are the plants where the "latest non-null" harvest silently picks one
    value out of several; surfacing the counts makes that selection visible.
    """
    return {
        col: df[["plant_id_epa", col]]
        .dropna()
        .drop_duplicates()
        .groupby("plant_id_epa")[col]
        .nunique()
        .gt(1)
        .sum()
        for col in STATIC_PLANT_COLS
    }


def _validate_harvest(df: pd.DataFrame) -> dict[str, int]:
    """Surface silent value selections and assert invariant fields."""
    conflicts = _plant_value_conflicts(df)
    summary = ", ".join(f"{col}:{n}" for col, n in conflicts.items())
    logger.info(
        "Plant harvest value conflicts (plants with >1 distinct value): " + summary
    )

    for col in INVARIANT_PLANT_COLS:
        if conflicts[col]:
            raise AssertionError(
                f"{col!r} changed across years for {conflicts[col]} plants, "
                f"but is expected to be invariant for a given plant_id_epa."
            )

    return conflicts


@multi_asset(
    outs={
        name: AssetOut(io_manager_key="parquet_io_manager")
        for name in [
            "core_epacampdfacility__entity_plants",
            "core_epacampdfacility__scd_units",
            "core_epacampdfacility__scd_generators",
            "core_epacampdfacility__assn_unit_generator",
        ]
    },
)
def transform_epacampdfacility(
    raw_epacampdfacility__facility_attributes: pd.DataFrame,
):
    """Clean EPA CAMPD facility/unit attributes into four normalized tables."""
    df = raw_epacampdfacility__facility_attributes.rename(columns=COLUMN_RENAME)
    df["operating_status"] = df["operating_status"].map(STATUS_MAP)
    df["unit_type"] = df["unit_type"].map(_clean_unit_type)
    df["so2_phase"] = df["so2_phase"].map(_snake_case)
    df["nox_phase"] = df["nox_phase"].map(_snake_case)
    df["epa_region_name"] = df["epa_region"].map(EPA_REGION_MAP)
    df = _add_fips_ids(df)

    entity_plants = _harvest_plants(df)
    _validate_harvest(df)
    entity_plants = apply_pudl_dtypes(
        entity_plants, resource="core_epacampdfacility__entity_plants"
    )

    scd_units = df[SCD_UNIT_COLS].drop_duplicates()
    scd_units = apply_pudl_dtypes(
        scd_units, resource="core_epacampdfacility__scd_units"
    )

    exploded = _explode_generators(df)
    scd_generators = exploded[
        ["plant_id_epa", "generator_id_epa", "report_year", "nameplate_capacity_mw"]
    ].drop_duplicates(subset=["plant_id_epa", "generator_id_epa", "report_year"])
    scd_generators = apply_pudl_dtypes(
        scd_generators, resource="core_epacampdfacility__scd_generators"
    )

    assn_unit_generator = exploded[
        ["plant_id_epa", "emissions_unit_id_epa", "generator_id_epa", "report_year"]
    ].drop_duplicates()
    assn_unit_generator = apply_pudl_dtypes(
        assn_unit_generator, resource="core_epacampdfacility__assn_unit_generator"
    )

    logger.info(
        f"Transformed {len(df):,} raw rows into "
        f"{len(entity_plants):,} plants, {len(scd_units):,} units, "
        f"{len(scd_generators):,} generators, {len(assn_unit_generator):,} associations"
    )

    return (
        Output(output_name="core_epacampdfacility__entity_plants", value=entity_plants),
        Output(output_name="core_epacampdfacility__scd_units", value=scd_units),
        Output(
            output_name="core_epacampdfacility__scd_generators", value=scd_generators
        ),
        Output(
            output_name="core_epacampdfacility__assn_unit_generator",
            value=assn_unit_generator,
        ),
    )
