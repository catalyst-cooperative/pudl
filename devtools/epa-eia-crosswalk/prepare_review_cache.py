"""Flatten the raw EPA-EIA crosswalk archives into a single review cache.

The raw crosswalk is fetched from Zenodo as one zip per report year. Each zip
contains exactly one ``epa_eia_crosswalk.csv`` with both the CAMD (EPA) and EIA
sides of each match plus their descriptive attributes. This module reads every
year's CSV, tags each row with its ``report_year``, normalizes a handful of
numeric columns, and writes one Parquet file to ``$PUDL_OUTPUT``.

The cache is row-level: one row per (year, CAMD unit, EIA generator/boiler)
record from the upstream crosswalk, including ``CAMD Unmatched`` rows (empty EIA
IDs). Nothing is dropped, so consumers can decide their own filtering.

Runnable as a script::

    python prepare_review_cache.py

or imported for use by the labelling dashboard via :func:`load_or_build_cache`,
which generates the cache on first use and reuses it when it is up to date.
"""

from io import StringIO
from pathlib import Path

import pandas as pd

from pudl.metadata.classes import DataSource
from pudl.workspace.datastore import Datastore
from pudl.workspace.setup import PudlPaths

#: Filename of the flattened cache written under ``$PUDL_OUTPUT``.
CACHE_FILENAME = "epa_eia_crosswalk_review.parquet"

# The 2018 archive predates the per-year "latest" naming; later years follow it.
YEAR_TO_CSV = {2018: "camd-eia-crosswalk-master/epa_eia_crosswalk.csv"} | {
    year: f"camd-eia-crosswalk-latest-{year}/epa_eia_crosswalk.csv"
    for year in DataSource.from_id("epacamd_eia").working_partitions["years"]
    if year != 2018
}

INT_COLS = [
    "report_year",
    "camd_plant_id",
    "eia_plant_id",
    "camd_retire_year",
    "eia_retire_year",
    "plant_id_change_flag",
    "mod_eia_plant_id",
]
FLOAT_COLS = [
    "camd_nameplate_capacity",
    "eia_nameplate_capacity",
    "camd_latitude",
    "camd_longitude",
    "eia_latitude",
    "eia_longitude",
]


def build_cache(datastore: Datastore | None = None) -> pd.DataFrame:
    """Read all years of the raw crosswalk and return one flattened DataFrame."""
    if datastore is None:
        datastore = Datastore(local_cache_path=PudlPaths().pudl_input)

    frames = []
    for year, csv_path in sorted(YEAR_TO_CSV.items()):
        with datastore.get_zipfile_resource("epacamd_eia", year=year) as zf:
            df = pd.read_csv(StringIO(zf.read(csv_path).decode("utf-8-sig")))
        df["report_year"] = year
        frames.append(df)

    cache = pd.concat(frames, ignore_index=True)
    cache.columns = [c.strip().lower() for c in cache.columns]

    for col in INT_COLS:
        cache[col] = pd.to_numeric(cache[col], errors="coerce").astype("Int64")
    for col in FLOAT_COLS:
        cache[col] = pd.to_numeric(cache[col], errors="coerce")

    return cache


def cache_path(paths: PudlPaths | None = None) -> Path:
    """Return the path where the flattened cache is written."""
    return (paths or PudlPaths()).pudl_output / CACHE_FILENAME


def _newest_zip_mtime(pudl_input: Path) -> float | None:
    """Return the most recent mtime among the raw crosswalk zips, if any."""
    zips = sorted((pudl_input / "epacamd_eia").rglob("*.zip"))
    return max(zp.stat().st_mtime for zp in zips) if zips else None


def cache_is_stale(path: Path, pudl_input: Path) -> bool:
    """Return True when the cache is missing or older than any raw zip."""
    if not path.exists():
        return True
    newest = _newest_zip_mtime(pudl_input)
    if newest is None:
        return False
    return path.stat().st_mtime < newest


def write_cache(cache: pd.DataFrame, path: Path | None = None) -> Path:
    """Write the flattened cache to ``$PUDL_OUTPUT`` and return its path."""
    out_path = path or cache_path()
    cache.to_parquet(out_path, index=False)
    return out_path


def load_or_build_cache(force: bool = False) -> pd.DataFrame:
    """Return the flattened cache, (re)building it when missing or stale.

    Args:
        force: If True, rebuild the cache even when it is up to date.
    """
    paths = PudlPaths()
    path = cache_path(paths)

    if force or cache_is_stale(path, paths.pudl_input):
        write_cache(build_cache(), path)

    return pd.read_parquet(path)


def main() -> None:
    """Build the flattened cache and write it to ``$PUDL_OUTPUT``."""
    out_path = write_cache(build_cache())
    print(f"Wrote cache -> {out_path}")


if __name__ == "__main__":
    main()
