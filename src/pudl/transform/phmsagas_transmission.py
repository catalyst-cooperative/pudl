"""Transform the PHMSA gas transmission and gathering annual report (Form F 7100.2-1).

Operators of gas transmission and gathering pipelines file one annual report per
commodity group and type of system (interstate or intrastate), with the physical parts
of the report broken down by state. PUDL extracts 14 pages of these reports
(:mod:`pudl.extract.phmsagas`); this module turns some of them into tidy tables:

* :func:`core_phmsagas__yearly_transmission_operators`: one row per report.
* :func:`core_phmsagas__yearly_transmission_miles_by_nps` (Parts H and I): miles of
  pipe by onshore or offshore location, type of system and nominal pipe size.
* :func:`core_phmsagas__yearly_transmission_miles_by_class_location` (Part L): miles
  of pipe by onshore or offshore location, type of system and class location.
* :func:`core_phmsagas__yearly_transmission_miles_by_material` (Part D): miles of
  pipe by onshore or offshore location, type of system and material.
* :func:`core_phmsagas__yearly_transmission_miles_by_install_decade` (Part J): miles
  of pipe by onshore or offshore location, type of system and decade installed.
* :func:`core_phmsagas__yearly_transmission_leaks` (Part M1): leaks and failures
  repaired during the year by cause, location and type of area.

The raw pages are wide, with one column per combination of location, system and
category, e.g. ``onshore_type_a_gathering_pipe_plastic_miles``. Each table is melted
with a regular expression that names the parts of the column name. Columns that only
add up others (onshore plus offshore, or all systems) are dropped; each table keeps the
operator's reported total over its own category, so the categories can be checked
against it.
"""

import re

import numpy as np
import pandas as pd
from dagster import asset

import pudl.logging_helpers
from pudl.helpers import standardize_na_values, zero_pad_numeric_string
from pudl.metadata.dfs import POLITICAL_SUBDIVISIONS

logger = pudl.logging_helpers.get_logger(__name__)

REPORT_COLUMNS = [
    "report_id",
    "report_date",
    "operator_id_phmsa",
    "commodity_group",
    "interstate_or_intrastate",
    "operating_state",
]

COMMODITY_GROUPS = {
    "natural gas": "natural_gas",
    "naturalgas": "natural_gas",
    "ng": "natural_gas",
    "synthetic gas": "synthetic_gas",
    "hydrogen gas": "hydrogen_gas",
    "propane gas": "propane_gas",
    "landfill gas": "landfill_gas",
}

# States are reported as names or as postal codes; outer continental shelf (OCS) regions
# are reported for offshore pipe. The Gulf of Mexico region was renamed in 2025.
_US = POLITICAL_SUBDIVISIONS[POLITICAL_SUBDIVISIONS["country_code"] == "USA"]
STATE_CODES = (
    {
        name.upper(): code
        for name, code in zip(_US.subdivision_name, _US.subdivision_code, strict=True)
    }
    | {code: code for code in _US.subdivision_code}
    | {"WASHINGTON DC": "DC", "WASHINGTON D.C.": "DC"}
)
OFFSHORE_REGIONS = {
    "GM": "OCS_GULF",
    "OCS-GULF OF MEXICO": "OCS_GULF",
    "OCS-GULF OF AMERICA": "OCS_GULF",
    "OCS-PACIFIC": "OCS_PACIFIC",
    "OCS-ATLANTIC": "OCS_ATLANTIC",
}

INTERSTATE_OR_INTRASTATE = {
    "interstate": "interstate",
    "inter": "interstate",
    "intrastate": "intrastate",
    "intra": "intrastate",
}

# The location, the type of system and, for gathering pipe reported on the 2022 and
# later forms, the type of gathering line (A, B or C), as they appear in column names.
LOCATION = r"(?P<location>onshore|offshore|total)"
GATHERING_TYPE = r"(?:(?P<gathering_type>type_[abc])_)?"
SYSTEM = r"(?P<system>transmission|gathering|total)"

DECADE_PATTERN = (
    rf"^{LOCATION}_{GATHERING_TYPE}"
    r"(?:(?P<system_a>transmission|gathering|total)_"
    r"(?P<category_a>unknown|pre_1940|\d{4}_\d{4}|total)"
    r"|(?P<category_b>total)_(?P<system_b>transmission|gathering|total))_miles$"
)
MATERIAL_PATTERN = (
    rf"^{LOCATION}_{GATHERING_TYPE}{SYSTEM}_pipe_"
    r"(?P<category>steel_cathodically_(?:un)?protected_(?:bare|coated)"
    r"|cast_iron|wrought_iron|plastic|composite|other|total)_miles$"
)
CLASS_LOCATION_PATTERN = (
    rf"^(?:(?P<location>onshore|offshore)_)?{GATHERING_TYPE}{SYSTEM}_pipe_"
    r"(?P<category>class_[1-4]|class_total)_miles$"
)
NPS_PATTERN = (
    rf"^{LOCATION}_{GATHERING_TYPE}{SYSTEM}_pipe_"
    r"(?P<category>unknown_size|nps_\d+(?:_or_less|_to_\d+|_and_over)?"
    r"|other_size_total|other_size|total)_miles$"
)
LEAK_PATTERN = (
    r"^repaired_(?P<incident_type>leaks|failures)_(?P<system>transmission|gathering)_"
    r"(?P<category>[a-z_]+?)(?:_(?P<location>onshore|offshore))?"
    r"(?:_(?P<gathering_type>type_[abc]))?"
    r"(?:_(?P<area>hca|mca|nonhca|class_3_class_4_other|class_1_class_2_other|total))?$"
)

MATERIALS = {
    "steel_cathodically_protected_bare": "cathodically_protected_steel_bare",
    "steel_cathodically_protected_coated": "cathodically_protected_steel_coated",
    "steel_cathodically_unprotected_bare": "unprotected_steel_bare",
    "steel_cathodically_unprotected_coated": "unprotected_steel_coated",
}
# The raw column name is misspelled in PHMSA's files.
LEAK_CAUSES = {
    "other_outside_force_damange": "other_outside_force_damage"  # spellchecker:ignore
}
LEAK_AREAS = {
    "nonhca": "non_hca",
    "class_3_class_4_other": "class_3_4_other",
    "class_1_class_2_other": "class_1_2_other",
}


def clean_report_columns(raw: pd.DataFrame) -> pd.DataFrame:
    """Standardize the columns that identify a report on every transmission page."""
    df = raw.rename(
        columns={"report_number": "report_id", "report_state": "operating_state"}
    ).pipe(standardize_na_values)
    for col in ["report_id", "operator_id_phmsa"]:
        df[col] = pd.to_numeric(df[col], errors="coerce").round().astype("Int64")
    # 1995-1997 report years are given with two digits.
    year = pd.to_numeric(df["report_year"], errors="coerce").round().astype("Int64")
    year = year.mask(year < 100, year + 1900)
    df["report_date"] = pd.to_datetime(year.astype("string"), format="%Y")
    if "commodity_group" in df.columns:
        values = df["commodity_group"].astype("string").str.strip().str.lower()
        # "Other Gas-Ethylene", "Other Gas-Chlorine" and the like are all other gases.
        df["commodity_group"] = (
            values.map(COMMODITY_GROUPS)
            .mask(values.str.startswith("other").fillna(False), "other_gas")
            .astype("string")
        )
    if "interstate_or_intrastate" in df.columns:
        values = df["interstate_or_intrastate"].astype("string").str.strip().str.lower()
        # Reports were only split into interstate and intrastate parts from 2010.
        df["interstate_or_intrastate"] = (
            values.map(INTERSTATE_OR_INTRASTATE).fillna("all").astype("string")
        )
    if "operating_state" in df.columns:
        values = (
            df["operating_state"]
            .astype("string")
            .str.strip()
            .str.upper()
            .str.replace(r"[,;/]+", " ", regex=True)
            .str.replace(r"\s+", " ", regex=True)
        )
        states = values.map(STATE_CODES | OFFSHORE_REGIONS).astype("string")
        # Before 2001 a report could list several states; keep such lists as reported
        # when every entry is a state code, as the distribution tables do.
        listed = values.str.split(" ").map(
            lambda codes: (
                isinstance(codes, list)
                and len(codes) > 1
                and all(c in STATE_CODES for c in codes)
            ),
            na_action="ignore",
        )
        states = states.mask(states.isna() & listed.fillna(False).astype(bool), values)
        unknown = values.notna() & states.isna()
        if unknown.any():
            logger.warning(
                f"Unrecognized states set to NA: {sorted(values[unknown].unique())}"
            )
        df["operating_state"] = states
    return df


def melt_quantities(df: pd.DataFrame, pattern: str, value_name: str) -> pd.DataFrame:
    """Melt the wide columns matching pattern into one row per named part.

    The pattern's named groups become columns of the result. Empty cells are dropped:
    a column that a form version does not have is empty for that year.
    """
    regex = re.compile(pattern)
    value_cols = [c for c in df.columns if regex.match(c)]
    id_cols = [c for c in REPORT_COLUMNS if c in df.columns]
    long = df[id_cols + value_cols].melt(
        id_vars=id_cols, var_name="source_column", value_name=value_name
    )
    long[value_name] = pd.to_numeric(long[value_name], errors="coerce")
    long = long.dropna(subset=[value_name])
    parts = long["source_column"].str.extract(regex)
    return pd.concat(
        [
            long.drop(columns="source_column").reset_index(drop=True),
            parts.reset_index(drop=True),
        ],
        axis=1,
    )


def system_type(parts: pd.DataFrame) -> pd.Series:
    """Transmission, gathering, or gathering of type A, B or C (2022 form onward)."""
    gathering_type = parts["gathering_type"].astype("string")
    return (
        parts["system"]
        .astype("string")
        .where(gathering_type.isna(), "gathering_" + gathering_type)
    )


def tidy_miles(
    long: pd.DataFrame, category_name: str, categories: dict[str, str] | None = None
) -> pd.DataFrame:
    """Drop the aggregate rows and name the columns of a miles-of-pipe table."""
    long = long[(long["location"] != "total") & (long["system"] != "total")].copy()
    long["pipeline_location"] = long["location"].astype("string")
    long["pipeline_system_type"] = system_type(long)
    long[category_name] = long["category"].replace(categories or {}).astype("string")
    return long[
        [
            *REPORT_COLUMNS,
            "pipeline_location",
            "pipeline_system_type",
            category_name,
            "miles",
        ]
    ].reset_index(drop=True)


REPORT_KEY = [
    "report_id",
    "report_date",
    "operator_id_phmsa",
    "interstate_or_intrastate",
    "operating_state",
]


def _report_frame(raw: pd.DataFrame) -> pd.DataFrame:
    """Clean report columns and keep one row per report, operator, part and state.

    Rows with no report id, year or readable state are dropped, and so are a few rows
    from 1990-1993 and 2000 that repeat a report, operator and state (22 of them are
    exact copies).
    """
    df = clean_report_columns(raw)
    key = [c for c in REPORT_KEY if c in df.columns]
    missing = df[key].isna().any(axis=1)
    if missing.any():
        logger.warning(
            f"Dropping {missing.sum()} rows with no report id, year or state."
        )
    df = df[~missing]
    repeated = df.duplicated(subset=key, keep="first")
    if repeated.any():
        logger.warning(
            f"Dropping {repeated.sum()} rows that repeat a report and state."
        )
    return df[~repeated]


OPERATOR_COLUMNS = {
    "operator_name_phmsa": "operator_name_phmsa",
    "operator_parent_name_phmsa": "operator_parent_name_phmsa",
    "office_address_street": "office_street_address",
    "office_address_city": "office_city",
    "office_address_county": "office_county",
    "office_address_state": "office_state",
    "office_address_zip": "office_zip",
    "headquarters_address_street": "headquarters_street_address",
    "headquarters_address_city": "headquarters_city",
    "headquarters_address_county": "headquarters_county",
    "headquarters_address_state": "headquarters_state",
    "headquarters_address_zip": "headquarters_zip",
    "interstate_states": "interstate_states",
    "intrastate_states": "intrastate_states",
    "report_submission_type": "report_filing_type",
    "filing_date": "filing_date",
    "correction_date": "filing_correction_date",
    "form_revision": "form_revision_id",
}


@asset(io_manager_key="parquet_io_manager", compute_kind="pandas")
def core_phmsagas__yearly_transmission_operators(
    raw_phmsagas__yearly_transmission_gathering_summary_by_commodity: pd.DataFrame,
) -> pd.DataFrame:
    """Gas transmission and gathering reports and the operators that filed them (Part A).

    One row per report. A report covers one operator and commodity group; the page can
    repeat a report once per state, so the first non-empty value of each column is kept.
    """
    # The page's own report_date column is replaced by the date built from report_year.
    raw = raw_phmsagas__yearly_transmission_gathering_summary_by_commodity.drop(
        columns=["report_date"], errors="ignore"
    )
    df = _report_frame(raw).rename(columns=OPERATOR_COLUMNS)
    cols = [c for c in OPERATOR_COLUMNS.values() if c in df.columns]
    for col in ["filing_date", "filing_correction_date"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")
    for col in cols:
        if df[col].dtype == object:
            df[col] = df[col].astype("string").str.strip()
    if "report_filing_type" in df.columns:
        df["report_filing_type"] = df["report_filing_type"].str.title()
    for col in ["office_state", "headquarters_state"]:
        if col in df.columns:
            df[col] = df[col].str.upper()
    # ZIP codes come as ZIP+4, as floats ("77002.0") or without leading zeros.
    for col in ["office_zip", "headquarters_zip"]:
        if col in df.columns:
            df[col] = zero_pad_numeric_string(
                df[col].astype("string").str.replace(r"-\d{4}$", "", regex=True),
                n_digits=5,
            )
    keys = ["report_id", "report_date"]
    out = (
        df[[*keys, "operator_id_phmsa", "commodity_group", *cols]]
        .groupby(keys, as_index=False, dropna=False)
        .first()
    )
    return out.convert_dtypes()


@asset(io_manager_key="parquet_io_manager", compute_kind="pandas")
def core_phmsagas__yearly_transmission_miles_by_install_decade(
    raw_phmsagas__yearly_transmission_gathering_pipe_miles_by_decade_installed: pd.DataFrame,
) -> pd.DataFrame:
    """Miles of transmission and gathering pipe by decade of installation (Part J)."""
    long = melt_quantities(
        _report_frame(
            raw_phmsagas__yearly_transmission_gathering_pipe_miles_by_decade_installed
        ),
        DECADE_PATTERN,
        "miles",
    )
    long["system"] = long["system_a"].fillna(long["system_b"])
    long["category"] = long["category_a"].fillna(long["category_b"])
    decades = long["category"].str.extract(r"^(\d{3})\d_\d{4}$")[0]
    long["category"] = long["category"].mask(decades.notna(), decades + "0s")
    return tidy_miles(
        long,
        "install_decade",
        {"unknown": "unknown_decade", "total": "total_decades"},
    )


@asset(io_manager_key="parquet_io_manager", compute_kind="pandas")
def core_phmsagas__yearly_transmission_miles_by_material(
    raw_phmsagas__yearly_transmission_gathering_pipe_miles_by_material: pd.DataFrame,
) -> pd.DataFrame:
    """Miles of transmission and gathering pipe by material (Part D)."""
    long = melt_quantities(
        _report_frame(
            raw_phmsagas__yearly_transmission_gathering_pipe_miles_by_material
        ),
        MATERIAL_PATTERN,
        "miles",
    )
    return tidy_miles(long, "material", MATERIALS)


@asset(io_manager_key="parquet_io_manager", compute_kind="pandas")
def core_phmsagas__yearly_transmission_miles_by_class_location(
    raw_phmsagas__yearly_transmission_gathering_pipe_miles_by_class_location: pd.DataFrame,
) -> pd.DataFrame:
    """Miles of transmission and gathering pipe by class location (Part L).

    Class locations 1 to 4 describe population density along the pipe, from rural
    (class 1) to dense urban (class 4), under 49 CFR 192.5.
    """
    long = melt_quantities(
        _report_frame(
            raw_phmsagas__yearly_transmission_gathering_pipe_miles_by_class_location
        ),
        CLASS_LOCATION_PATTERN,
        "miles",
    )
    long = long[long["location"].notna()]  # the rest add onshore and offshore up
    return tidy_miles(long, "class_location", {"class_total": "total"})


@asset(io_manager_key="parquet_io_manager", compute_kind="pandas")
def core_phmsagas__yearly_transmission_miles_by_nps(
    raw_phmsagas__yearly_transmission_pipe_miles_by_nps: pd.DataFrame,
    raw_phmsagas__yearly_gathering_pipe_miles_by_nps: pd.DataFrame,
) -> pd.DataFrame:
    """Miles of pipe by nominal pipe size (Part H transmission, Part I gathering).

    Nominal pipe size (NPS) is the pipe's diameter in inches. Before 2010 the form used
    five size ranges; since then it lists each size. ``other`` is pipe of a size the
    form does not list, which the operator describes separately.
    """
    long = pd.concat(
        [
            melt_quantities(_report_frame(raw), NPS_PATTERN, "miles")
            for raw in (
                raw_phmsagas__yearly_transmission_pipe_miles_by_nps,
                raw_phmsagas__yearly_gathering_pipe_miles_by_nps,
            )
        ],
        ignore_index=True,
    )
    # Type C gathering pipe has both an "other size" and an "other size total" column on
    # some forms; keep the total where both are reported.
    long["category"] = long["category"].replace({"other_size_total": "other"})
    long = long.sort_values("category").drop_duplicates(
        subset=[*REPORT_COLUMNS, "location", "gathering_type", "system", "category"]
    )
    long["category"] = long["category"].replace({"other_size": "other"})
    long = long.drop_duplicates(
        subset=[*REPORT_COLUMNS, "location", "gathering_type", "system", "category"],
        keep="first",
    )
    sizes = long["category"].str.replace(r"^nps_", "", regex=True)
    long["category"] = sizes.replace({"unknown_size": "unknown"})
    return tidy_miles(long, "nominal_pipe_size")


@asset(io_manager_key="parquet_io_manager", compute_kind="pandas")
def core_phmsagas__yearly_transmission_leaks(
    raw_phmsagas__yearly_transmission_gathering_failures_leaks_repairs: pd.DataFrame,
) -> pd.DataFrame:
    """Leaks and failures repaired during the year, by cause (Part M1).

    Leaks are counted by cause, onshore or offshore, and, for transmission pipe, by the
    type of area: high consequence areas (HCA), moderate consequence areas (MCA, from
    2022), other class 3 or 4 locations, other class 1 or 2 locations, or not in an HCA
    (``non_hca``, before 2022). Failures are counted only in high consequence areas,
    for transmission pipe, onshore and offshore together.
    """
    long = melt_quantities(
        _report_frame(
            raw_phmsagas__yearly_transmission_gathering_failures_leaks_repairs
        ),
        LEAK_PATTERN,
        "leaks",
    )
    failure = long["incident_type"] == "failures"
    long["incident_type"] = np.where(failure, "failure", "leak")
    long["pipeline_location"] = long["location"].astype("string").mask(failure, "all")
    long["consequence_area"] = (
        long["area"]
        .astype("string")
        .mask(failure, "hca")
        .fillna("total")
        .replace(LEAK_AREAS)
    )
    long["pipeline_system_type"] = system_type(long)
    long["leak_cause"] = long["category"].replace(LEAK_CAUSES).astype("string")
    long["leaks"] = long["leaks"].round().astype("Int64")
    return long[
        [
            *REPORT_COLUMNS,
            "incident_type",
            "pipeline_location",
            "pipeline_system_type",
            "consequence_area",
            "leak_cause",
            "leaks",
        ]
    ].reset_index(drop=True)
