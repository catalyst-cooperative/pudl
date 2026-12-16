"""Extract raw EIA-860 identifiers for the EPA ⇄ EIA crosswalk.

PUDL strips leading zeros from ``generator_id``/``boiler_id`` at extract time
(``src/pudl/extract/eia860.py``), which loses the raw identifiers the crosswalk
matches on. This module reads the original EIA-860 Excel files from the datastore
and builds *raw* (un-cleaned) generator and boiler-generator tables, mirroring how
the upstream crosswalk's R code reads ``3_1_Generator`` and ``6_1_EnviroAssoc``.

Tables are cached as Parquet under ``$PUDL_INPUT/eia860_raw/``.
"""

from __future__ import annotations

from io import BytesIO
from pathlib import Path

import pandas as pd

from pudl.workspace.datastore import Datastore
from pudl.workspace.setup import PudlPaths

#: Units retired before this year are excluded (matches the crosswalk's config).
EARLIEST_RETIREMENT_YEAR = 2010

#: Renewable prime movers excluded from matching (from the crosswalk's R code).
RENEWABLE_PRIME_MOVERS = {
    "BA",
    "CE",
    "CP",
    "FC",
    "FW",
    "HA",
    "HY",
    "PS",
    "PV",
    "WS",
    "WT",
}

#: Columns shared by the "Operable" and "Retired and Canceled" generator sheets.
GENERATOR_RENAME = {
    "Plant Code": "plant_id_eia",
    "Plant Name": "plant_name_eia",
    "State": "state",
    "Generator ID": "generator_id",
    "Prime Mover": "prime_mover_code",
    "Nameplate Capacity (MW)": "capacity_mw",
    "Energy Source 1": "energy_source_code_1",
}

BOILER_RENAME = {
    "Plant Code": "plant_id_eia",
    "Boiler ID": "boiler_id",
    "Generator ID": "generator_id",
}


def _datastore() -> Datastore:
    return Datastore(local_cache_path=PudlPaths().pudl_input)


def _read_sheet(zf, filename: str, sheet: str) -> pd.DataFrame:
    """Read one sheet of an EIA-860 workbook; the header is on row 2."""
    return pd.read_excel(BytesIO(zf.read(filename)), sheet_name=sheet, skiprows=1)


def _clean_plant_id(df: pd.DataFrame) -> pd.DataFrame:
    df["plant_id_eia"] = pd.to_numeric(df["plant_id_eia"], errors="coerce").astype(
        "Int64"
    )
    return df


def build_eia_generators(year: int, datastore: Datastore | None = None) -> pd.DataFrame:
    """Build the raw generator table (operating + retired, raw IDs)."""
    ds = datastore or _datastore()
    filename = f"3_1_Generator_Y{year}.xlsx"

    with ds.get_zipfile_resource("eia860", year=year) as zf:
        operating = _read_sheet(zf, filename, "Operable").rename(
            columns=GENERATOR_RENAME
        )
        operating = operating[list(GENERATOR_RENAME.values())].copy()
        operating["retirement_year"] = 0

        retired_raw = _read_sheet(zf, filename, "Retired and Canceled")
        retired = retired_raw.rename(columns=GENERATOR_RENAME)[
            list(GENERATOR_RENAME.values())
        ].copy()
        retired["retirement_year"] = pd.to_numeric(
            retired_raw["Retirement Year"], errors="coerce"
        )
        # Keep only units retired since EARLIEST_RETIREMENT_YEAR.
        retired = retired[
            retired["retirement_year"].notna()
            & (retired["retirement_year"] >= EARLIEST_RETIREMENT_YEAR)
        ]

    all_gens = pd.concat([operating, retired], ignore_index=True)
    all_gens = _clean_plant_id(all_gens)
    all_gens = all_gens[~all_gens["prime_mover_code"].isin(RENEWABLE_PRIME_MOVERS)]
    all_gens["retirement_year"] = all_gens["retirement_year"].astype("Int64")
    return all_gens.reset_index(drop=True)


def build_eia_boiler_assn(
    year: int, datastore: Datastore | None = None
) -> pd.DataFrame:
    """Build the raw boiler ↔ generator association table (raw IDs)."""
    ds = datastore or _datastore()
    filename = f"6_1_EnviroAssoc_Y{year}.xlsx"

    with ds.get_zipfile_resource("eia860", year=year) as zf:
        assn = _read_sheet(zf, filename, "Boiler Generator").rename(
            columns=BOILER_RENAME
        )
        assn = assn[["plant_id_eia", "generator_id", "boiler_id"]].copy()

    assn = _clean_plant_id(assn).drop_duplicates().reset_index(drop=True)
    return assn


def cache_path(kind: str, year: int) -> Path:
    """Return the cache location for one raw EIA-860 table."""
    return PudlPaths().pudl_input / "eia860_raw" / f"{kind}_{year}.parquet"


BUILDERS = {
    "generator": build_eia_generators,
    "boiler_assn": build_eia_boiler_assn,
}


def load_or_fetch(kind: str, year: int, force: bool = False) -> pd.DataFrame:
    """Return a cached raw EIA-860 table, building and caching it if needed.

    ``kind`` is one of ``"generator"`` or ``"boiler_assn"``.
    """
    if kind not in BUILDERS:
        raise ValueError(f"Unknown kind {kind!r}; expected one of {list(BUILDERS)}")

    path = cache_path(kind, year)
    if path.exists() and not force:
        return pd.read_parquet(path)

    df = BUILDERS[kind](year)
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    return df
