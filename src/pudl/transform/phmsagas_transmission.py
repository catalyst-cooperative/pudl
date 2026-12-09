"""Transform the PHMSA gas transmission and gathering annual report (Form F 7100.2-1).

Operators of gas transmission and gathering pipelines file one annual report per
commodity group and type of system (interstate or intrastate), with the physical parts
of the report broken down by state. PUDL extracts 14 pages of these reports
(:mod:`pudl.extract.phmsagas`); this module turns some of them into tidy tables:

* :func:`core_phmsagas__yearly_transmission_operators`: one row per report.
"""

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
