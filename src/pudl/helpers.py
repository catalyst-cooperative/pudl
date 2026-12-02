"""General utility functions that are used in a variety of contexts.

The functions in this module are used in various stages of the ETL and post-etl
processes. They are usually not dataset specific, but not always. If a function is
designed to be used as a general purpose tool, applicable in multiple scenarios, it
should probably live here. There are lost of transform type functions in here that help
with cleaning and restructuring dataframes.
"""

import csv
import itertools
import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import time
from collections import defaultdict
from collections.abc import Callable, Generator, Iterable
from contextlib import contextmanager
from enum import Enum
from functools import partial
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, get_args

import duckdb
import geopandas as gpd  # noqa: ICN002
import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import requests
import sqlalchemy as sa
import usaddress
from dagster import AssetKey, AssetsDefinition, AssetSelection, AssetSpec
from pandas._libs.missing import NAType
from pydantic import BaseModel, Field

import pudl.logging_helpers
from pudl import PUDL_PACKAGE_DATA_PATH
from pudl.metadata.dtypes import apply_pudl_dtypes, get_pudl_dtypes
from pudl.workspace.setup import PudlPaths

if TYPE_CHECKING:
    from pudl.metadata.classes import Resource

sum_na = partial(pd.Series.sum, skipna=False)
"""A sum function that returns NA if the Series includes any NA values.

In many of our aggregations we need to override the default behavior of treating NA
values as if they were zero. E.g. when calculating the heat rates of generation units,
if there are some months where fuel consumption is reported as NA, but electricity
generation is reported normally, then the fuel consumption for the year needs to be NA,
otherwise we'll get unrealistic heat rates.
"""

type AggregationFreq = Literal["YS", "MS"]
"""Pandas frequency aliases for annual (year start) and monthly (month start) data."""

AGGREGATION_FREQS: tuple[AggregationFreq, ...] = get_args(AggregationFreq.__value__)
"""All of the :data:`AggregationFreq` values, for iterating over."""

logger = pudl.logging_helpers.get_logger(__name__)

UNICODE_WHITESPACE_REGEX = (
    "[\\s\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000\x85]+"
)
"""Regex matching a run of ASCII or Unicode whitespace characters.

Python's :mod:`re` matches Unicode whitespace like the non-breaking space with ``\\s``,
but the RE2 engine that pyarrow uses for pandas' default ``str`` dtype only matches
ASCII whitespace. Listing the characters explicitly gives the same result for ``object``,
``string`` and ``str`` columns.
"""


def null_dates_outside_ns_bounds(dates: pd.Series) -> pd.Series:
    """Set datetimes that can't be represented with nanosecond resolution to ``NaT``.

    Pandas 2 always parsed datetimes at nanosecond resolution, so implausible dates
    outside of 1677-09-21 to 2262-04-11 (typically typos like the year ``0006``)
    overflowed and were coerced to ``NaT``. Pandas 3 infers a coarser resolution
    and keeps them. This preserves the original behavior.

    Args:
        dates: A datetime Series, e.g. from ``pd.to_datetime(..., errors="coerce")``.

    Returns:
        The Series with out-of-bounds datetimes replaced by ``NaT``.
    """
    return dates.where(dates.between(pd.Timestamp.min, pd.Timestamp.max))


def run_git(args: list[str], cwd: Path | None = None) -> str:
    """Run a git subcommand and return its stdout, logging stderr on failure.

    Shared by every git-shelling-out call in PUDL, so there's one place that knows
    how to invoke git and report failures consistently.

    Args:
        args: The git subcommand and arguments to run, e.g. ``["rev-parse", "HEAD"]``.
        cwd: Working directory to run the command in. Defaults to the current
            process's working directory.

    Returns:
        The command's stdout, unstripped.

    Raises:
        subprocess.CalledProcessError: If the command exits non-zero.
    """
    cmd = ["git", *args]
    try:
        return subprocess.run(  # noqa: S603
            cmd, cwd=cwd, check=True, capture_output=True, text=True
        ).stdout
    except subprocess.CalledProcessError as exc:
        logger.error(f"Command failed: {' '.join(cmd)}\n{exc.stderr}")
        raise


STABLE_TAG_REGEX = re.compile(r"v(\d{4})\.(\d{1,2})\.(\d{1,2})")
"""A stable release tag, e.g. ``v2026.12.0``, capturing its three numbers."""


class DeploymentType(Enum):
    """Deployments can be 'nightly', 'branch', or 'stable'."""

    NIGHTLY = "nightly"
    STABLE = "stable"
    BRANCH = "branch"


def get_deployment_type_from_tag(git_tag: str) -> DeploymentType:
    """Check if tag looks like a 'nightly', 'branch', or 'stable' tag."""
    if STABLE_TAG_REGEX.fullmatch(git_tag):
        deploy_type = DeploymentType.STABLE
    elif re.match(r"nightly-\d{4}-\d{2}-\d{2}", git_tag):
        deploy_type = DeploymentType.NIGHTLY
    elif re.match(r"branch-\d{4}-\d{2}-\d{2}-\d{4}-.*-.*", git_tag):
        deploy_type = DeploymentType.BRANCH
    else:
        raise RuntimeError(
            f"Git tag does not look like a stable or nightly tag. Input tag: {git_tag}"
        )
    return deploy_type


def label_map(
    df: pd.DataFrame,
    from_col: str = "code",
    to_col: str = "label",
    null_value: str | NAType = pd.NA,
) -> defaultdict[str, str | NAType]:
    """Build a mapping dictionary from two columns of a labeling / coding dataframe.

    These dataframes document the meanings of the codes that show up in much of the
    originally reported data. They're defined in :mod:`pudl.metadata.codes`.  This
    function is mostly used to build maps that can translate the hard to understand
    short codes into longer human-readable codes.

    Args:
        df: The coding / labeling dataframe. Must contain columns ``from_col``
            and ``to_col``.
        from_col: Label of column containing the existing codes to be replaced.
        to_col: Label of column containing the new codes to be swapped in.
        null_value: Default (Null) value to map to when a value which doesn't
            appear in ``from_col`` is encountered.


    Returns:
        A mapping dictionary suitable for use with :meth:`pandas.Series.map`.
    """
    return defaultdict(
        lambda: null_value,
        df.loc[:, [from_col, to_col]]
        .drop_duplicates(subset=[from_col])
        .to_records(index=False),
    )


def multi_index_stack(
    df: pd.DataFrame,
    idx_ish: list[str],
    pattern: str,
    data_cols: list[str] | str,
    match_names: list[str],
    unstack_level: list[str],
    drop_zero_rows: bool = False,
    expected_dropped_cols: int = 0,
) -> pd.DataFrame:
    """Stack multiple data columns - create categorical columns and data columns.

    Many tables are reported in a wide format, with several columns reporting
    the same type of value, but within different categories. E.g. electricity sales by
    customer class, with each customer class in a separate column, and separate sets of
    customer class columns for the dollar value of sales, and the MWh of electricity
    sold.

    This function takes those groups of columns and stacks each of them into a single
    data column creating another categorical column describing the class to which each
    record pertains.

    Args:
        df: table to edit.
        idx_ish: columns in df you want to set as index of stacked table.
        pattern: a regex pattern of the df's column names you want to stack. This
            pattern should have match groups that correspond to the levels of the
            multi-index that will be created. One of these match groups must include
            the string values of the ``data_cols``. For example, the
            ``raw_rus7__power_requirements`` table contains a set of columns which
            have sales_kwh and revenue pertaining to many different customer
            classifications. The raw columns always have many different types of
            customer_classifications at the beginning and either the sales or revenue
            at the end. So the pattern for this table is:
            ``rf"^(.+)_(sales_kwh|revenue)$"``
        data_cols: names of data columns - these are strings within the df's original
            column names that you will leave unstacked. The resulting dataframe will
            include these columns. Using the same ``raw_rus7__power_requirements``
            example, the data columns would be: ``["sales_kwh", "revenue"]``
        match_names: the assigned names of each of the match groups in the regex
            pattern - in the order they appear in the pattern. The match group's name
            we won't use is the group containing the data_cols values - this can be
            named anything but for clarity name this 'data_cols'. Using the same
            ``raw_rus7__power_requirements`` example, the ``match_names`` would be
            ``["customer_classification", "data_cols"]`` because the customer
            classification is the first match in the ``pattern`` and the data columns
            are the second match in the pattern.
        unstack_level: list of match_names to unstack. These are the names of the
            matches that get unstacked - these end up as columns in the resulting
            table. Presumably this will be all of the match_names except 'data_cols'.
        drop_zero_rows: if True, drop rows where all data_cols are 0. Function
            already drops rows where data_cols are all NaN.
        expected_dropped_cols: The number of cols we expect to be dropping during the
            stack. Defaults to zero.
    """
    og_columns = set(df.columns)
    df = df.set_index(idx_ish).filter(regex=pattern)
    if (
        col_diff := og_columns.symmetric_difference(set(df.reset_index().columns))
    ) and len(col_diff) != expected_dropped_cols:
        raise AssertionError(
            f"We are dropping {len(col_diff)} when we expected to drop {expected_dropped_cols} cols. "
            f"Dropped columns: \n{(col_diff)}"
        )
    df.columns = pd.MultiIndex.from_frame(
        df.columns.str.extract(pattern, expand=True)
    ).set_names(match_names)
    df = df.stack(level=unstack_level).reset_index()
    # remove the remaining multi-index
    df.columns = df.columns.map("".join)
    df = df.dropna(subset=data_cols, how="all")
    if drop_zero_rows:
        all_zero_mask = (df.fillna(0)[data_cols] == 0).all(axis=1)
        df = df[~all_zero_mask]
    return df


def find_new_ferc1_strings(
    table: str,
    field: str,
    strdict: dict[str, list[str]],
    ferc1_engine: sa.Engine,
) -> set[str]:
    """Identify as-of-yet uncategorized freeform strings in FERC Form 1.

    Args:
        table: Name of the FERC Form 1 DB to search.
        field: Name of the column in that table to search.
        strdict: A string cleaning dictionary. See
            e.g. :py:const:`pudl.transform.ferc1.FUEL_UNIT_STRINGS`
        ferc1_engine: SQL Alchemy DB connection engine for the FERC Form 1 DB.

    Returns:
        Any string found in the searched table + field that was not part of any of
        categories enumerated in strdict.
    """
    all_strings = set(
        pd.read_sql(f"SELECT {field} FROM {table};", ferc1_engine).pipe(  # noqa: S608
            simplify_strings, columns=[field]
        )[field]
    )
    old_strings = set.union(*[set(strings) for strings in strdict.values()])
    return all_strings.difference(old_strings)


def find_foreign_key_errors(dfs: dict[str, pd.DataFrame]) -> list[dict[str, Any]]:
    """Report foreign key violations from a dictionary of dataframes.

    The database schema to check against is generated based on the names of the
    dataframes (keys of the dictionary) and the PUDL metadata structures.

    Args:
        dfs: Keys are table names, and values are dataframes ready for loading
            into the SQLite database.

    Returns:
        A list of dictionaries, each one pertains to a single database table
        in which a foreign key constraint violation was found, and it includes
        the table name, foreign key definition, and the elements of the
        dataframe that violated the foreign key constraint.
    """
    import pudl.metadata.classes

    package = pudl.metadata.classes.Package.from_resource_ids(
        resource_ids=tuple(sorted(dfs))
    )
    errors = []
    for resource in package.resources:
        for foreign_key in resource.schema.foreign_keys:
            x = dfs[resource.name][foreign_key.fields]
            y = dfs[foreign_key.reference.resource][foreign_key.reference.fields]
            ncols = x.shape[1]
            idx = range(ncols)
            xx, yy = x.set_axis(idx, axis=1), y.set_axis(idx, axis=1)
            if ncols == 1:
                # Faster check for single-field foreign key
                invalid = ~(xx[0].isin(yy[0]) | xx[0].isna())
            else:
                invalid = ~(
                    pd.concat([yy, xx]).duplicated().iloc[len(yy) :]
                    | xx.isna().any(axis=1)
                )
            if invalid.any():
                errors.append(
                    {
                        "resource": resource.name,
                        "foreign_key": foreign_key,
                        "invalid": x[invalid],
                    }
                )
    return errors


def download_zip_url(
    url: str, save_path: pathlib.Path, chunk_size: int = 128, timeout: float = 9.05
) -> None:
    """Download and save a Zipfile locally.

    Useful for acquiring and storing non-PUDL data locally.

    Args:
        url: The URL from which to download the Zipfile
        save_path: The location to save the file.
        chunk_size: Data chunk in bytes to use while downloading.
        timeout: Time to wait for the server to accept a connection.
            See https://requests.readthedocs.io/en/latest/user/advanced/#timeouts

    Returns:
        None
    """
    # This is a temporary hack to avoid being filtered as a bot:
    headers = {
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:77.0) Gecko/20100101 Firefox/77.0",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.5",
        "DNT": "1",
        "Connection": "keep-alive",
        "Upgrade-Insecure-Requests": "1",
    }
    r = requests.get(url, stream=True, headers=headers, timeout=timeout)
    with save_path.open(mode="wb") as fd:
        for chunk in r.iter_content(chunk_size=chunk_size):
            fd.write(chunk)


def add_fips_ids(
    df: pd.DataFrame,
    geocodes: pd.DataFrame,
    state_col: str = "state",
    county_col: str | None = "county",
) -> pd.DataFrame:
    """Add State and County FIPS IDs to a dataframe.

    To just add State FIPS IDs, make county_col = None.
    """
    df = add_state_id_fips(df, geocodes, state_col)
    if county_col:
        df = add_county_fips_id(df, geocodes, county_col)
    return df


def add_state_id_fips(
    df: pd.DataFrame, geocodes: pd.DataFrame, state_col: str
) -> pd.DataFrame:
    """Add the State FIPS codes.

    Records without a state are not assigned a state FIPS code.
    """
    states = (
        geocodes.loc[geocodes["fips_level"] == "040", ["state", "state_id_fips"]]
        # Any FIPS code that appears in the Census PEP data but doesn't have a state
        # abbreviation defined in POLITICAL_SUBDIVISIONS ends up with a null state
        # abbreviation here. Pandas matches missing merge keys with each other, so if
        # the null states are kept, every record with a missing state would be assigned
        # to a mystery FIPS code (namely 74: US Minor outlying islands).
        .dropna(subset=["state"])
        .rename(columns={"state": state_col})
        .drop_duplicates()
    )
    df = df.merge(states, on=state_col, how="left", validate="m:1")
    logger.info(
        f"Assigned state FIPS codes for "
        f"{len(df[df.state_id_fips.notnull()]) / len(df):.2%} of records."
    )
    return df


def add_county_fips_id(
    df: pd.DataFrame, geocodes: pd.DataFrame, county_col: str
) -> pd.DataFrame:
    """Add the County FIPS codes to a table with State FIPS codes."""

    def _clean_area_name_col(area_name_col: pd.Series, replace_dict: dict):
        """Clean a area name column - meant for use in FIPS code adding."""
        return area_name_col.str.lower().replace(to_replace=replace_dict, regex=True)

    diacritics = {
        r"ñ": "n",
        r"'": "",
        r"ó": "o",
        r"í": "i",
        r"á": "a",
        r"ü": "u",
        r"é": "e",
        r"î": "i",
        r"è": "e",
        r"à": "a",
        r"ì": "i",
        r"å": "a",
    }
    abbrevs = {"ft. ": "fort ", "st. ": "saint ", "ste. ": "sainte "}

    county_types = {
        r" (county|city|city and borough|borough|census area|municipio|municipality|district|parish|island)$": ""
    }

    # compile the counties.
    counties = geocodes.loc[
        geocodes["fips_level"] == "050",
        ["area_name", "state_id_fips", "county_id_fips"],
    ]  # compile all of the many possible ways these county columns could show up.
    counties = pd.concat(
        [
            counties.assign(
                county_tmp=_clean_area_name_col(counties["area_name"], replace_dict)
            )
            for replace_dict in [
                {},
                diacritics | abbrevs,
                county_types,
                diacritics | abbrevs | county_types,
                county_types | {"'s": "s"},
            ]
        ]
    ).drop_duplicates()

    # see assertion note below. we keep the city records because all instances
    # of the city as county reported we've seen always note lone city as county
    # name instead of lone county. There is one exception which is Bedford.. #3531
    city_county_dupe_mask = counties.duplicated(
        ["state_id_fips", "county_tmp"], keep=False
    ) & (
        (
            counties.area_name.str.lower().str.contains("county|borough")
            & ~counties.area_name.str.lower().str.contains("bedford")
        )
        | (counties.area_name.str.lower() == "bedford city")
    )
    if len(city_county_dupes := counties[city_county_dupe_mask]) > 9:
        raise AssertionError(
            "We expect there to be 9 county records that have the same name and state "
            "but have different county fips codes. This is due to pair counties that have "
            "a city jurisdiction and a corresponding county jurisdiction (ex. Baltimore "
            "County and Baltimore City which is also a county). We found "
            f"{len(city_county_dupes)}:\n{city_county_dupes.sort_values('county_tmp')}"
        )
    counties = counties[~city_county_dupe_mask]

    df = (
        df.astype({county_col: pd.StringDtype()})
        .assign(county_tmp=lambda x: _clean_area_name_col(x[county_col], {}))
        .merge(counties, on=["state_id_fips", "county_tmp"], how="left", validate="m:1")
        .drop(columns=["county_tmp", "area_name"])
    )

    logger.info(
        f"Assigned county FIPS codes for "
        f"{len(df[df.county_id_fips.notnull()]) / len(df):.2%} of records."
    )
    return df


def clean_eia_counties(
    df: pd.DataFrame,
    fixes: pd.DataFrame,
    explode_lists_of_counties: bool,
    state_col: str = "state",
    county_col: str = "county",
) -> pd.DataFrame:
    """Replace non-standard county names with county names from US Census.

    Args:
        df: table with counties that you'd like to clean up.
        fixes: table fixes of county names in EIA with the cleaned up name that should
            match with the US Census names. This table must have with columns of:
            ["state", "eia_county", "fips_county"]
        explode_lists_of_counties: Boolean for whether you want to convert any
            instances of multiple counties separated by commas into multiple records
            using ``pandas.explode``.
        state_col: state column name - default is state.
        county_col: state column name - default is county.
    """
    df = df.copy(deep=False)
    df[county_col] = (
        df[county_col]
        .str.strip()
        # Condense multiple whitespace chars.
        .str.replace(UNICODE_WHITESPACE_REGEX, " ", regex=True)
        .str.replace(r"^St ", "St. ", regex=True)  # Standardize abbreviation.
        # Standardize abbreviation.
        .str.replace(r"^Ste ", "Ste. ", regex=True)
        # Fix ordering, remove comma
        .str.replace("Borough, Kodiak Island", "Kodiak Island Borough")
    )
    # Create new records for each county in a multi-valued record
    if explode_lists_of_counties:
        df[county_col] = (
            df[county_col]
            # Two counties
            .str.replace("Kent & New Castle", "Kent, New Castle")
            # Turn comma-separated counties into lists
            .str.replace(r",$", "", regex=True)
            .str.split(",")
        )
        df = df.explode(county_col)
    df[county_col] = df[county_col].str.strip()
    # Yellowstone county is in MT, not WY
    df.loc[(df[state_col] == "WY") & (df[county_col] == "Yellowstone"), state_col] = (
        "MT"
    )
    # Replace individual bad county names with identified correct names in fixes:
    for fix in fixes.itertuples():
        state_mask = df[state_col] == fix.state
        county_mask = df[county_col] == fix.eia_county
        # itertuples() attributes are typed as the union of all scalar types.
        df.loc[state_mask & county_mask, county_col] = fix.fips_county  # type: ignore[unsupported-operation]
    return df


def oob_to_nan(
    df: pd.DataFrame,
    cols: list[str],
    lb: float | None = None,
    ub: float | None = None,
) -> pd.DataFrame:
    """Set non-numeric values and those outside of a given range to NaN.

    Args:
        df: The dataframe containing values to be altered.
        cols: Labels of the columns whose values are to be changed.
        lb: Lower bound, below which values are set to NaN. If None, don't use a lower
            bound.
        ub: Upper bound, below which values are set to NaN. If None, don't use an upper
            bound.

    Returns:
        The altered DataFrame.
    """
    out_df = df.copy(deep=False)
    for col in cols:
        # Force column to be numeric if possible, NaN otherwise:
        out_df.loc[:, col] = pd.to_numeric(out_df[col], errors="coerce")
        if lb is not None:
            out_df.loc[out_df[col] < lb, col] = np.nan
        if ub is not None:
            out_df.loc[out_df[col] > ub, col] = np.nan

    return out_df


def oob_to_nan_with_dependent_cols(
    df: pd.DataFrame,
    cols: list[str],
    dependent_cols: list[str],
    lb: float | None = None,
    ub: float | None = None,
) -> pd.DataFrame:
    """Call :func:`oob_to_nan` and additionally nullify any derived columns.

    Set values in ``cols`` to NaN if values are non-numeric or outside of a
    given range. The corresponding values in ``dependent_cols`` are then set
    to NaN. ``dependent_cols`` should be columns derived from one or multiple
    of the columns in ``cols``.

    Args:
        df: The dataframe containing values to be altered.
        cols: Labels of the columns whose values are to be changed.
        dependent_cols: Labels of the columns whose corresponding values should also be
            nullified. Columns are derived from one or multiple of the columns in
            ``cols``.
        lb: Lower bound, below which values are set to NaN. If None, don't use a lower
            bound.
        ub: Upper bound, below which values are set to NaN. If None, don't use an upper
            bound.

    Returns:
        The altered DataFrame.
    """
    out_df = oob_to_nan(df, cols, lb, ub)
    out_df.loc[out_df[cols].isnull().any(axis=1), dependent_cols] = np.nan
    return out_df


def prep_dir(dir_path: str | pathlib.Path, clobber: bool = False) -> pathlib.Path:
    """Create (or delete and recreate) a directory.

    Args:
        dir_path: path to the directory that you are trying to clean and prepare.
        clobber: If True and dir_path exists, it will be removed and replaced with a
            new, empty directory.

    Raises:
        FileExistsError: if a file or directory already exists at dir_path.

    Returns:
        Path to the created directory.
    """
    dir_path = pathlib.Path(dir_path)
    if dir_path.exists():
        if clobber:
            shutil.rmtree(dir_path)
        else:
            raise FileExistsError(f"{dir_path} exists and clobber is {clobber}")
    dir_path.mkdir(parents=True)
    return dir_path


def is_doi(doi: str) -> bool:
    """Determine if a string is a valid digital object identifier (DOI).

    Function simply checks whether the offered string matches a regular
    expression -- it doesn't check whether the DOI is actually registered
    with the relevant authority.

    Args:
        doi: String to validate.

    Returns:
        True if doi matches the regex for valid DOIs, False otherwise.
    """
    doi_regex = re.compile(
        r"(doi:\s*|(?:https?://)?(?:dx\.)?doi\.org/)?(10\.\d+(.\d+)*/.+)$",
        re.IGNORECASE | re.UNICODE,
    )

    return bool(re.match(doi_regex, doi))


def convert_col_to_datetime(df: pd.DataFrame, date_col_name: str) -> pd.DataFrame:
    """Convert a non-datetime column in a dataframe to a datetime64[s].

    If the column isn't a datetime, it needs to be converted to a string type
    first so that integer years are formatted correctly.

    Args:
        df: Dataframe with column to convert.
        date_col_name: name of the datetime column to convert.

    Returns:
        Dataframe with the converted datetime column.
    """
    if not pd.api.types.is_datetime64_dtype(df[date_col_name]):
        logger.warning(
            f"{date_col_name} is {df[date_col_name].dtype} column. "
            "Converting to datetime64[ns]."
        )
        df[date_col_name] = pd.to_datetime(df[date_col_name].astype("string"))
    return df


def full_timeseries_date_merge(
    left: pd.DataFrame,
    right: pd.DataFrame,
    on: list[str],
    left_date_col: str = "report_date",
    right_date_col: str = "report_date",
    new_date_col: str = "report_date",
    date_on: list[str] = ["year"],
    how: Literal["inner", "outer", "left", "right", "cross"] = "inner",
    report_at_start: bool = True,
    freq: str = "MS",
    **kwargs,
) -> pd.DataFrame:
    """Merge dataframes with different date frequencies and expand to a full timeseries.

    Arguments: see arguments for ``date_merge`` and ``expand_timeseries``
    """
    out = date_merge(
        left=left,
        right=right,
        left_date_col=left_date_col,
        right_date_col=right_date_col,
        new_date_col=new_date_col,
        on=on,
        date_on=date_on,
        how=how,
        report_at_start=report_at_start,
        **kwargs,
    )
    out = expand_timeseries(
        df=out,
        date_col=new_date_col,
        freq=freq,
        key_cols=on,
    )
    return out


def _add_suffix_to_date_on(date_on):
    """Check date_on list is valid and add _temp_for_merge suffix."""
    if date_on is None:
        date_on = ["year"]
    date_on_suffix = []
    for col in date_on:
        if col not in ["year", "month", "quarter", "day"]:
            raise AssertionError(
                logger.error(f"{col} is not a valid string in date_on column list.")
            )
        date_on_suffix.append(col + "_temp_for_merge")
    return date_on_suffix


def date_merge(
    left: pd.DataFrame,
    right: pd.DataFrame,
    on: list[str],
    left_date_col: str = "report_date",
    right_date_col: str = "report_date",
    new_date_col: str = "report_date",
    date_on: list[str] | None = None,
    how: Literal["inner", "outer", "left", "right", "cross"] = "inner",
    report_at_start: bool = True,
    **kwargs,
) -> pd.DataFrame:
    """Merge two dataframes that have different report date frequencies.

    We often need to bring together data that is reported at different
    temporal granularities e.g. monthly basis versus annual basis. This function
    acts as a wrapper on a pandas merge to allow merging at different temporal
    granularities. The date columns of both dataframes are separated into
    year, quarter, month, and day columns. Then, the dataframes are merged according
    to ``how`` on the columns specified by the ``on`` and ``date_on`` argument,
    which list the new temporal columns to merge on as well any additional shared columns.
    Finally, the datetime column is reconstructed in the output dataframe and
    named according to the ``new_date_col`` parameter.

    Args:
        left: The left dataframe in the merge. Typically monthly in our use
            cases if doing a left merge E.g. ``core_eia923__monthly_generation``.
            Must contain columns specified by ``left_date_col`` and
            ``on`` argument.
        right: The right dataframe in the merge. Typically annual in our uses
            cases if doing a left merge E.g. ``core_eia860__scd_generators``.
            Must contain columns specified by ``right_date_col`` and
            ``on`` argument.
        on: The columns to merge on that are shared between both
            dataframes. Typically ID columns like ``plant_id_eia``, ``generator_id``
            or ``boiler_id``.
        left_date_col: Column in ``left`` containing datetime like data. Default is
            ``report_date``. Must be a Datetime or convertible to a Datetime using
            :func:`pandas.to_datetime`
        right_date_col: Column in ``right`` containing datetime like data. Default is
            ``report_date``. Must be a Datetime or convertible to a Datetime using
            :func:`pandas.to_datetime`.
        new_date_col: Name of the reconstructed datetime column in the output dataframe.
        date_on: The temporal columns to merge on. Values in this list
            of columns must be [``year``, ``quarter``, ``month``, ``day``].
            E.g. if a monthly reported dataframe is being merged onto a daily reported
            dataframe, then the merge would be performed on ``["year", "month"]``.
            If one of these temporal columns already exists in the dataframe it will not
            be clobbered by the merge, as the suffix "_temp_for_merge" is added when
            expanding the datetime column into year, quarter, month, and day. By default,
            ``date_on`` will just include year.
        how: How the dataframes should be merged. See :func:`pandas.DataFrame.merge`.
        report_at_start: Whether the data in the dataframe whose report date is not being
            kept in the merged output (in most cases the less frequently reported dataframe)
            is reported at the start or end of the time period e.g. January 1st
            for annual data.
        kwargs : Additional arguments to pass to :func:`pandas.DataFrame.merge`.


    Returns:
        Merged contents of left and right input dataframes.

    Raises:
        ValueError: if ``left_date_col`` or ``right_date_col`` columns are missing from their
            respective input dataframes.
        ValueError: if any of the labels referenced in ``on`` are missing from either
            the left or right dataframes.
    """

    def separate_date_cols(df, date_col_name, date_on):
        out_df = df.copy(deep=False)
        out_df.loc[:, date_col_name] = pd.to_datetime(out_df[date_col_name])
        if "year_temp_for_merge" in date_on:
            out_df.loc[:, "year_temp_for_merge"] = out_df[date_col_name].dt.year
        if "quarter_temp_for_merge" in date_on:
            out_df.loc[:, "quarter_temp_for_merge"] = out_df[date_col_name].dt.quarter
        if "month_temp_for_merge" in date_on:
            out_df.loc[:, "month_temp_for_merge"] = out_df[date_col_name].dt.month
        if "day_temp_for_merge" in date_on:
            out_df.loc[:, "day_temp_for_merge"] = out_df[date_col_name].dt.day
        return out_df

    right = convert_col_to_datetime(right, right_date_col)
    left = convert_col_to_datetime(left, left_date_col)
    date_on = _add_suffix_to_date_on(date_on)
    right = separate_date_cols(right, right_date_col, date_on)
    left = separate_date_cols(left, left_date_col, date_on)
    merge_cols = date_on + on
    out = pd.merge(left, right, on=merge_cols, how=how, **kwargs)

    suffixes = ["", ""]
    if left_date_col == right_date_col:
        suffixes = kwargs.get("suffixes", ["_x", "_y"])
    # reconstruct the new report date column and clean up columns
    left_right_date_col = [left_date_col + suffixes[0], right_date_col + suffixes[1]]
    if report_at_start:
        # keep the later of the two report dates when determining
        # the new report date for each row
        reconstructed_date = out[left_right_date_col].max(axis=1)
    else:
        # keep the earlier of the two report dates
        reconstructed_date = out[left_right_date_col].min(axis=1)
    out = out.drop(left_right_date_col + date_on, axis=1)
    out.insert(loc=0, column=new_date_col, value=reconstructed_date)
    return out


def expand_timeseries(
    df: pd.DataFrame,
    key_cols: list[str],
    date_col: str = "report_date",
    freq: str = "MS",
    fill_through_freq: Literal["year", "month", "day"] = "year",
) -> pd.DataFrame:
    """Expand a dataframe to a include a full time series at a given frequency.

    This function adds a full timeseries to the given dataframe for each group
    of columns specified by ``key_cols``. The data in the timeseries will be filled
    with the next previous chronological observation for a group of primary key columns
    specified by ``key_cols``.

    Args:
        df: The dataframe to expand. Must have ``date_col`` in columns.
        key_cols: Column names of the non-date primary key columns in the dataframe.
            The resulting dataframe will have a full timeseries expanded for each
            unique group of these ID columns that are present in the dataframe.
        date_col: Name of the datetime column being expanded into a full timeseries.
        freq: The frequency of the time series to expand the data to.
            See :mod:`pandas.tseries.offsets` and
            :func:`pandas.tseries.frequencies.to_offset` for valid frequency
            aliases.
        fill_through_freq: The frequency in which to fill in the data through. For
            example, if equal to "year" the data will be filled in through the end of
            the last reported year for each grouping of ``key_cols``. Valid frequencies
            are only "year", "month", or "day".

    Raises:
        ValueError: if ``fill_through_freq`` is not one of "year", "month" or "day".
    """
    try:
        pd.tseries.frequencies.to_offset(freq)
    except ValueError:
        logger.exception(
            f"Frequency string {freq} is not valid. \
            See Pandas Timeseries Offset Aliases docs for valid strings."
        )

    # For each group of ID columns add a dummy record with the date column
    # equal to one increment higher than the last record in the group for the
    # desired fill_through_freq.
    # This allows records to be filled through the end of the last reported period
    # and then this dummy record is dropped
    df = convert_col_to_datetime(df, date_col)
    end_dates = df.groupby(key_cols).agg({date_col: "max"})
    if fill_through_freq == "year":
        end_dates.loc[:, date_col] = pd.to_datetime(
            {
                "year": end_dates[date_col].dt.year + 1,
                "month": 1,
                "day": 1,
            }
        )
    elif fill_through_freq == "month":
        end_dates.loc[:, date_col] = end_dates[
            date_col
        ] + pd.tseries.offsets.DateOffset(months=1)
        end_dates.loc[:, date_col] = pd.to_datetime(
            {
                "year": end_dates[date_col].dt.year,
                "month": end_dates[date_col].dt.month,
                "day": 1,
            }
        )
    elif fill_through_freq == "day":
        end_dates.loc[:, date_col] = end_dates[
            date_col
        ] + pd.tseries.offsets.DateOffset(days=1)

    end_dates["drop_row"] = True
    df = (
        pd.concat([df, end_dates.reset_index()])
        .set_index(date_col)
        .groupby(key_cols)
        .resample(freq)
        .ffill()
        .reset_index()
    )
    return (
        df[df.drop_row.isnull()]
        .drop(columns="drop_row")
        .reset_index(drop=True)
        .pipe(apply_pudl_dtypes)
    )


def organize_cols(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    """Organize columns into key ID & name fields & alphabetical data columns.

    For readability, it's nice to group a few key columns at the beginning
    of the dataframe (e.g. report_year or report_date, plant_id...) and then
    put all the rest of the data columns in alphabetical order.

    Args:
        df: The DataFrame to be re-organized.
        cols: The columns to put first, in their desired output ordering.

    Returns:
        pandas.DataFrame: A dataframe with the same columns as the input
        DataFrame df, but with cols first, in the same order as they
        were passed in, and the remaining columns sorted alphabetically.
    """
    # Generate a list of all the columns in the dataframe that are not included in cols
    data_cols = sorted(c for c in df.columns.tolist() if c not in cols)
    organized_cols = cols + data_cols
    return df[organized_cols]


def simplify_strings(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    """Simplify the strings contained in a set of dataframe columns.

    Performs several operations to simplify strings for comparison and parsing purposes.
    These include removing Unicode control characters, stripping leading and trailing
    whitespace, using lowercase characters, and compacting all internal whitespace to a
    single space.

    Leaves null values unaltered. Casts other values with astype(str).

    Args:
        df: DataFrame whose columns are being cleaned up.
        columns: The labels of the string columns to be simplified.

    Returns:
        The whole DataFrame that was passed in, with the string columns cleaned up.
    """
    out_df = df.copy(deep=False)
    for col in columns:
        if col in out_df.columns:
            mask = out_df[col].notnull()
            if mask.sum() > 0:
                out_df.loc[mask, col] = (
                    out_df.loc[mask, col]
                    .astype(str)
                    .str.replace(r"[\x00-\x1f\x7f-\x9f]", "", regex=True)
                    .str.strip()
                    .str.lower()
                    .str.replace(UNICODE_WHITESPACE_REGEX, " ", regex=True)
                )
    return out_df


def cleanstrings_series(
    col: pd.Series,
    str_map: dict[str, list[str]],
    unmapped: str | NAType | None = None,
    simplify: bool = True,
) -> pd.Series:
    """Clean up the strings in a single column/Series.

    Args:
        col: A pandas Series, typically a single column of a
            dataframe, containing the freeform strings that are to be cleaned.
        str_map: A dictionary of lists of strings, in which the keys are
            the simplified canonical strings, with which each string found in
            the corresponding list will be replaced.
        unmapped: A value with which to replace any string found in col
            that is not found in one of the lists of strings in map. Typically
            the null string ''. If None, these strings will not be replaced.
        simplify: If True, strip and compact whitespace, and lowercase
            all strings in both the list of values to be replaced, and the
            values found in col. This can reduce the number of strings that
            need to be kept track of.

    Returns:
        The cleaned up Series / column, suitable for replacing the original messy column
        in a :class:`pandas.DataFrame`.
    """
    if simplify:
        col = (
            col.astype(str)
            .str.strip()
            .str.lower()
            .str.replace(UNICODE_WHITESPACE_REGEX, " ", regex=True)
        )
        for k in str_map:
            str_map[k] = [re.sub(r"\s+", " ", s.lower().strip()) for s in str_map[k]]

    for k in str_map:
        if str_map[k]:
            col = col.replace(str_map[k], k)

    if unmapped is not None:
        # Drop nulls before the setdiff: np.setdiff1d sorts its inputs, and a mix of
        # NaN/NA and strings (which pandas 3 no longer coerces away) can't be compared.
        badstrings = np.setdiff1d(col.dropna().unique(), list(str_map.keys()))
        # This call to replace can only work if there are actually some
        # leftover strings to fix -- otherwise it runs forever because we
        # are replacing nothing with nothing.
        if len(badstrings) > 0:
            # pandas-stubs' Series.replace() does not accept pd.NA as the new value.
            col = col.replace(badstrings.tolist(), unmapped)  # type: ignore[no-matching-overload]

    return col


def cleanstrings(
    df: pd.DataFrame,
    columns: list[str],
    stringmaps: list[dict[str, list[str]]],
    unmapped: str | NAType | None = None,
    simplify: bool = True,
) -> pd.DataFrame:
    """Consolidate freeform strings in several dataframe columns.

    This function will consolidate freeform strings found in ``columns`` into simplified
    categories, as defined by ``stringmaps``. This is useful when a field contains many
    different strings that are really meant to represent a finite number of categories,
    e.g. a type of fuel. It can also be used to create simplified categories that apply
    to similar attributes that are reported in various data sources from different
    agencies that use their own taxonomies.

    The function takes and returns a pandas.DataFrame, making it suitable for use with
    the :func:`pandas.DataFrame.pipe` method in a chain.

    Args:
        df: the DataFrame containing the string columns to be cleaned up.
        columns: a list of string column labels found in the column index of df. These
            are the columns that will be cleaned.
        stringmaps: a list of dictionaries. The keys of these dictionaries are strings,
            and the values are lists of strings. Each dictionary in the list corresponds
            to a column in columns. The keys of the dictionaries are the values with
            which every string in the list of values will be replaced.
        unmapped: the value with which strings not found in the stringmap dictionary
            will be replaced. Typically the null string ''. If None, then strings found
            in the columns but not in the stringmap will be left unchanged.
        simplify: If true, strip whitespace, remove duplicate whitespace, and force
            lower-case on both the string map and the values found in the columns to be
            cleaned. This can reduce the overall number of string values that need to be
            tracked.

    Returns:
        The function returns a new DataFrame containing the cleaned strings.
    """
    out_df = df.copy(deep=False)
    for col, str_map in zip(columns, stringmaps, strict=True):
        out_df[col] = cleanstrings_series(
            out_df[col], str_map, unmapped=unmapped, simplify=simplify
        )

    return out_df


def fix_int_na(
    df: pd.DataFrame,
    columns: list[str],
    float_na: float = np.nan,
    int_na: int = -1,
    str_na: str = "",
) -> pd.DataFrame:
    """Convert NA containing integer columns from float to string.

    Numpy doesn't have a real NA value for integers. When pandas stores integer data
    which has NA values, it thus upcasts integers to floating point values, using np.nan
    values for NA. However, in order to dump some of our dataframes to CSV files for use
    in data packages, we need to write out integer formatted numbers, with empty strings
    as the NA value. This function replaces np.nan values with a sentinel value,
    converts the column to integers, and then to strings, finally replacing the sentinel
    value with the desired NA string.

    This is an interim solution -- now that pandas extension arrays have been
    implemented, we need to go back through and convert all of these integer columns
    that contain NA values to Nullable Integer types like Int64.

    Args:
        df: The dataframe to be fixed. This argument allows method chaining with the
            pipe() method.
        columns: A list of DataFrame column labels indicating which columns need to be
            reformatted for output.
        float_na: The floating point value to be interpreted as NA and replaced in col.
        int_na: Sentinel value to substitute for float_na prior to conversion of the
            column to integers.
        str_na: String value to substitute for int_na after the column has been
            converted to strings.

    Returns:
        A new DataFrame, with the selected columns converted to strings that look like
        integers, compatible with the postgresql COPY FROM command.

    """
    return (
        df.replace(dict.fromkeys(columns, float_na), int_na)
        .astype(dict.fromkeys(columns, int))
        .astype(dict.fromkeys(columns, str))
        .replace({c: str(int_na) for c in columns}, str_na)
    )


def month_year_to_date(df: pd.DataFrame) -> pd.DataFrame:
    """Convert all pairs of year/month fields in a dataframe into Date fields.

    This function finds all column names within a dataframe that match the
    regular expression '_month$' and '_year$', and looks for pairs that have
    identical prefixes before the underscore. These fields are assumed to
    describe a date, accurate to the month.  The two fields are used to
    construct a new _date column (having the same prefix) and the month/year
    columns are then dropped.

    Todo:
        This function needs to be combined with convert_to_date, and improved:
        * find and use a _day$ column as well
        * allow specification of default month & day values, if none are found.
        * allow specification of lists of year, month, and day columns to be
        combined, rather than automataically finding all the matching ones.
        * Do the Right Thing when invalid or NA values are encountered.

    Args:
        The DataFrame in which to convert year/months fields to Date fields.

    Returns:
        A DataFrame in which the year/month fields have been converted into Date fields.
    """
    # Base names (the part before _month/_year) of columns that have BOTH a month and
    # a year -- otherwise there's no point in creating a Date.
    cols = df.columns.astype(str)
    months_base = cols[cols.str.endswith("_month")].str.removesuffix("_month")
    years_base = set(cols[cols.str.endswith("_year")].str.removesuffix("_year"))
    date_bases = [base for base in months_base if base in years_base]

    # Casting to float64 turns NA in nullable integer columns into NaN, which
    # to_datetime(errors="coerce") turns into NaT. (With NA present, to_datetime
    # raises on nullable integers.)
    new_dates = {
        f"{base}_date": null_dates_outside_ns_bounds(
            pd.to_datetime(
                {
                    "year": df[f"{base}_year"].astype("float64"),
                    "month": df[f"{base}_month"].astype("float64"),
                    "day": 1,
                },
                errors="coerce",
            )
        )
        for base in date_bases
    }

    # Replace the month/year fields with the new date fields.
    old_cols = [f"{base}_{part}" for base in date_bases for part in ("month", "year")]
    return df.drop(columns=old_cols).assign(**new_dates)


def convert_to_date(
    df: pd.DataFrame,
    date_col: str = "report_date",
    year_col: str = "report_year",
    month_col: str = "report_month",
    day_col: str = "report_day",
    month_na_value: int = 1,
    day_na_value: int = 1,
) -> pd.DataFrame:
    """Convert specified year, month or day columns into a datetime object.

    If the input ``date_col`` already exists in the input dataframe, then no
    conversion is applied, and the original dataframe is returned unchanged.
    Otherwise the constructed date is placed in that column, and the columns
    which were used to create the date are dropped.

    Args:
        df: dataframe to convert
        date_col: the name of the column you want in the output.
        year_col: the name of the year column in the original table.
        month_col: the name of the month column in the original table.
        day_col: the name of the day column in the original table.
        month_na_value: generated month if no month exists or if the month
            value is NA.
        day_na_value: generated day if no day exists or if the day value is NA.

    Returns:
        A DataFrame in which the year, month, day columns values have been converted
        into datetime objects.
    """
    df = df.copy(deep=False)
    if date_col in df.columns:
        return df

    year = df[year_col]

    month = (
        month_na_value
        if month_col not in df.columns
        else df[month_col].fillna(month_na_value)
    )

    day = day_na_value if day_col not in df.columns else df[day_col]

    dates = pd.to_datetime({"year": year, "month": month, "day": day})
    cols_to_drop = [x for x in [day_col, year_col, month_col] if x in df.columns]

    # In pandas 3 drop() leaves one block per column, so consolidate with a deep copy
    # before inserting the date column to avoid a PerformanceWarning on the insert
    # (and on later inserts into the returned frame).
    df = df.drop(cols_to_drop, axis="columns").copy()
    df[date_col] = dates
    return df


def remove_leading_zeros_from_numeric_strings(
    df: pd.DataFrame, col_name: str
) -> pd.DataFrame:
    """Remove leading zeros frame column values that are numeric strings.

    Sometimes an ID column (like generator_id or unit_id) will be reported with leading
    zeros and sometimes it won't. For example, in the Excel spreadsheets published by
    EIA, the same generator may show up with the ID "0001" and "1" in different years
    This function strips the leading zeros from those numeric strings so the data can
    be mapped across years and datasets more reliably.

    Alphanumeric generator IDs with leadings zeroes are not affected, as we found no
    instances in which an alphanumeric ID appeared both with and without leading zeroes.
    The ID "0A1" will stay "0A1".

    Args:
        df: A DataFrame containing the column you'd like to remove numeric leading zeros
            from.
        col_name: The name of the column you'd like to remove numeric leading zeros
            from.

    Returns:
        A DataFrame without leading zeros for numeric string values in the desired
        column.
    """
    leading_zeros = df[col_name].str.contains(r"^0+\d+$").fillna(False)
    if leading_zeros.any():
        logger.debug(f"Fixing leading zeros in {col_name} column")
        df.loc[leading_zeros, col_name] = df[col_name].str.replace(
            r"^0+", "", regex=True
        )
    else:
        logger.debug(f"Found no numeric leading zeros in {col_name}")
    return df


def standardize_na_values(df: pd.DataFrame) -> pd.DataFrame:
    """Replace common apparently NA values in numerical columns with the floating point np.nan.

    Currently replaces the empty string, any string entirely composed of whitespace,
    bare decimal points, and any string entirely composed of hyphens, all of which are
    common stand-ins for NA in spreadsheets. Note that this function should only be
    applied to columns whose true type is expected to be numeric.

    Args:
        df: The DataFrame to clean.

    Returns:
        DataFrame with regularized NA values.
    """
    # Define a regex pattern to match ill-posed NA values
    na_patterns = r"(^\.$|^\s*$|^-+$)"

    # Replace matching patterns in all object columns with np.nan
    df = df.replace(na_patterns, np.nan, regex=True)

    return df


def simplify_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Simplify column labels for use as snake_case database fields.

    All column labels will be simplified by:

    * Replacing all non-alphanumeric characters with spaces.
    * Forcing all letters to be lower case.
    * Compacting internal whitespace to a single " ".
    * Stripping leading and trailing whitespace.
    * Replacing all remaining whitespace with underscores.

    Args:
        df: The DataFrame whose column labels to simplify.

    Returns:
        A dataframe with simplified column names.
    """
    # Do nothing, if empty dataframe (e.g. mocked for tests)
    if df.shape[0] == 0:
        return df
    df.columns = (
        df.columns.str.replace(r"[^0-9a-zA-Z]+", " ", regex=True)
        .str.strip()
        .str.lower()
        .str.replace(UNICODE_WHITESPACE_REGEX, " ", regex=True)
        .str.replace(" ", "_")
    )
    return df


def drop_tables(engine: sa.Engine, clobber: bool = False) -> None:
    """Drops all tables from a SQLite database.

    Creates an sa.schema.MetaData object reflecting the structure of the
    database that the passed in ``engine`` refers to, and uses that schema to
    drop all existing tables.

    Args:
        engine: An SQL Alchemy SQLite database Engine pointing at an existing SQLite
            database to be deleted.
        clobber: Whether or not to allow a non-empty DB to be removed.

    Raises:
        AssertionError: if clobber is False and there are any tables in the database.

    Returns:
        None
    """
    md = sa.MetaData()
    with engine.connect() as conn:
        md.reflect(conn)
        insp = sa.inspect(conn)
        if len(insp.get_table_names()) > 0 and not clobber:
            raise AssertionError(
                f"Attempting to drop database at {engine} while clobber is {clobber}."
            )
        md.drop_all(conn)
        conn.exec_driver_sql("VACUUM")


def merge_dicts(lods: list[dict[Any, Any]]) -> dict[Any, Any]:
    """Merge multiple dictionaries together.

    Given any number of dicts, shallow copy and merge into a new dict, precedence goes
    to key value pairs in latter dicts within the input list.

    Args:
        lods: a list of dictionaries.

    Returns:
        A single merged dictionary.

    """
    merged = {}
    for d in lods:
        merged |= d
    return merged


def convert_cols_dtypes(
    df: pd.DataFrame,
    data_source: str | None = None,
    name: str | None = None,
) -> pd.DataFrame:
    """Convert a PUDL dataframe's columns to the correct data type.

    Boolean type conversions created a special problem, because null values in
    boolean columns get converted to True (which is bonkers!)... we generally
    want to preserve the null values and definitely don't want them to be True,
    so we are keeping those columns as objects and preforming a simple mask for
    the boolean columns.

    The other exception in here is with the ``utility_id_eia`` column. It is
    often an object column of strings. All of the strings are numbers, so it
    should be possible to convert to :func:`pandas.Int32Dtype` directly, but it
    is requiring us to convert to int first. There will probably be other
    columns that have this problem... and hopefully pandas just enables this
    direct conversion.

    Args:
        df: dataframe with columns that appear in the PUDL tables.
        data_source: the name of the datasource (eia, ferc1, etc.)
        name: name of the table; used for logging and for looking up the table's
            schema-defined field types.

    Returns:
        Input dataframe, but with column types as specified by
        :py:const:`pudl.metadata.fields.FIELD_METADATA`
    """
    # get me all of the columns for the table in the constants dtype dict
    dtypes = {
        col: dtype
        for col, dtype in get_pudl_dtypes(resource=name).items()
        if col in df.columns
    }

    # grab only the boolean columns (we only need their names)
    bool_cols = [col for col in dtypes if dtypes[col] == "boolean"]
    # grab all of the non boolean columns
    non_bool_cols = {col: dtypes[col] for col in dtypes if col not in bool_cols}
    # Grab only the string columns...
    string_cols = [col for col in dtypes if dtypes[col] == "string"]

    for col in bool_cols:
        # Bc the og bool values were sometimes coming across as actual bools or
        # strings, for some reason we need to map both types (I'm not sure
        # why!). We use na_action to preserve the og NaN's. I've also added in
        # the string version of a null value bc I am sure it will exist.
        df[col] = df[col].map(
            {
                "False": False,
                "True": True,
                False: False,
                True: True,
                "nan": pd.NA,
            }
        )

    if name:
        logger.debug(f"Converting the dtypes of: {name}")
    # unfortunately, the pd.Int32Dtype() doesn't allow a conversion from object
    # columns to this nullable int type column. `utility_id_eia` shows up as a
    # column of strings (!) of numbers so it is an object column, and therefor
    # needs to be converted beforehand.
    # we want to be able to use this dtype cleaning at many stages, and
    # sometimes this column has been converted to a float and therefore
    # we need to skip this conversion
    if "utility_id_eia" in df.columns and df.utility_id_eia.dtypes is np.dtype(
        "object"
    ):
        df = df.astype({"utility_id_eia": "float"})
    df = (
        df.astype(non_bool_cols)
        .astype(dict.fromkeys(bool_cols, "boolean"))
        .replace(to_replace="nan", value=dict.fromkeys(string_cols, pd.NA))
        .replace(to_replace="<NA>", value=dict.fromkeys(string_cols, pd.NA))
    )

    # Zip codes are highly correlated with datatype. If they datatype gets
    # converted at any point it may mess up the accuracy of the data. For
    # example: 08401.0 or 8401 are both incorrect versions of 08401 that a
    # simple datatype conversion cannot fix. For this reason, we use the
    # zero_pad_numeric_string function.
    if any("zip_code" for col in df.columns):
        zip_cols = [col for col in df.columns if "zip_code" in col]
        for col in zip_cols:
            if "4" in col:
                df.loc[:, col] = zero_pad_numeric_string(df[col], n_digits=4)
            else:
                df.loc[:, col] = zero_pad_numeric_string(df[col], n_digits=5)

    return df


def generate_rolling_avg(
    df: pd.DataFrame, group_cols: list[str], data_col: str, window: int, **kwargs
) -> pd.DataFrame:
    """Generate a rolling average.

    For a given dataframe with a ``report_date`` column, generate a monthly
    rolling average and use this rolling average to impute missing values.

    Args:
        df: Original dataframe. Must have group_cols column, a data_col column and a
            ``report_date`` column.
        group_cols: a list of columns to groupby.
        data_col: the name of the data column.
        window: rolling window argument to pass to :meth:`pandas.Series.rolling`.
        kwargs: Additional arguments to pass to :meth:`pandas.Series.rolling`.

    Returns:
        DataFrame with an additional rolling average column.
    """
    df = df.astype({"report_date": "datetime64[ns]"})
    # create a full date range for this df
    date_range = pd.DataFrame(
        pd.date_range(
            start=min(df["report_date"]),
            end=max(df["report_date"]),
            freq="MS",
            name="report_date",
        )
    ).assign(tmp=1)  # assigning a temp column to merge on
    groups = (
        df[group_cols + ["report_date"]]
        .drop_duplicates()
        .assign(tmp=1)  # assigning a temp column to merge on
    )
    # merge the date range and the groups together
    # to get the backbone/complete date range/groups
    bones = (
        date_range.merge(groups)
        .drop(columns="tmp")  # drop the temp column
        .merge(df, on=group_cols + ["report_date"])
        .groupby(by=group_cols + ["report_date"])
        .mean(numeric_only=True)
        .sort_index()
    )
    # with the aggregated data, get a rolling average
    bones[f"{data_col}_rolling"] = bones.groupby(by=group_cols)[data_col].transform(
        lambda x: x.rolling(window=window, center=True, **kwargs).mean()
    )
    return bones.reset_index()


def fillna_w_rolling_avg(
    df_og: pd.DataFrame,
    group_cols: list[str],
    data_col: str,
    window: int = 12,
    **kwargs,
) -> pd.DataFrame:
    """Fill NA values with a rolling average.

    Imputes null values from a dataframe using a rolling monthly average.

    Args:
        df_og: Original dataframe. Must have ``group_cols`` columns, a ``data_col``
            column and a ``report_date`` column.
        group_cols: a list of columns to groupby.
        data_col: the name of the data column we're trying to fill.
        window: rolling window to pass to :meth:`pandas.Series.rolling`.
        kwargs: Additional arguments to pass to :meth:`pandas.Series.rolling`.

    Returns:
        pandas.DataFrame: dataframe with nulls filled in.
    """
    df_og = df_og.astype({"report_date": "datetime64[ns]"})
    df_roll = generate_rolling_avg(df_og, group_cols, data_col, window, **kwargs)
    df_roll[data_col] = df_roll[data_col].fillna(df_roll[f"{data_col}_rolling"])
    df_new = df_og.merge(
        df_roll[group_cols + ["report_date", data_col]],
        how="left",
        on=group_cols + ["report_date"],
        suffixes=("", "_rollfilled"),
    )
    df_new[data_col] = df_new[data_col].fillna(df_new[f"{data_col}_rollfilled"])
    return df_new.drop(columns=f"{data_col}_rollfilled")


def groupby_agg_label_unique_source_or_mixed(x: pd.Series) -> str | NAType:
    """Get either the unique source in a group or return mixed.

    Custom function for groupby.agg. Written specifically for
    aggregating records with fuel_cost_per_mmbtu_source.
    """
    sources = [source for source in x.tolist() if isinstance(source, str)]
    if len(sources) > 1:
        source = "mixed"
    elif len(sources) == 1:
        source = sources[0]
    else:
        source = pd.NA
    return source


def count_records(
    df: pd.DataFrame, cols: list[str], new_count_col_name: str
) -> pd.DataFrame:
    """Count the number of unique records in group in a dataframe.

    Args:
        df: dataframe you would like to groupby and count.
        cols: list of columns to group and count by.
        new_count_col_name: the name that will be assigned to the column that will
            contain the count.

    Returns:
        DataFrame containing only ``cols`` and ``new_count_col_name``.
    """
    return (
        df.assign(count_me=1)
        .groupby(cols, observed=True)
        .count_me.count()
        .reset_index()
        .rename(columns={"count_me": new_count_col_name})
    )


def cleanstrings_snake(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    """Clean the strings in a columns in a dataframe with snake case.

    Args:
        df: original dataframe.
        cols: list of columns in to apply snake case to.
    """
    for col in cols:
        df.loc[:, col] = (
            df[col]
            .astype(pd.StringDtype())
            .str.strip()
            .str.lower()
            .str.replace(UNICODE_WHITESPACE_REGEX, "_", regex=True)
        )
    return df


def zero_pad_numeric_string(col: pd.Series, n_digits: int) -> pd.Series:
    """Clean up fixed-width leading zero padded numeric (e.g. ZIP, FIPS) codes.

    Often values like ZIP and FIPS codes are stored as integers, or get
    converted to floating point numbers because there are NA values in the
    column. Sometimes other non-digit strings are included like Canadian
    postal codes mixed in with ZIP codes, or IMP (imported) instead of a
    FIPS county code. This function attempts to manage these irregularities
    and produce either fixed-width leading zero padded strings of digits
    having a specified length (n_digits) or NA.

    * Convert the Series to a nullable string.
    * Remove any decimal point and all digits following it.
    * Remove any non-digit characters.
    * Replace any empty strings with NA.
    * Replace any strings longer than n_digits with NA.
    * Pad remaining digit-only strings to n_digits length.
    * Replace (invalid) all-zero codes with NA.

    Args:
        col: The Series to clean. May be numeric, string, object, etc.
        n_digits: the desired length of the output strings.

    Returns:
        A Series of nullable strings, containing only all-numeric strings
        having length n_digits, padded with leading zeroes if necessary.
    """
    out_col = (
        col.astype("string")
        # Remove decimal points and any digits following them.
        # This turns floating point strings into integer strings
        .replace(r"[\.]+\d*", "", regex=True)
        # Remove any whitespace
        .replace(r"\s+", "", regex=True)
        # Replace anything that's not entirely digits with NA
        # pandas-stubs' Series.replace() does not accept pd.NA as the new value.
        .replace(r"[^\d]+", pd.NA, regex=True)  # type: ignore[no-matching-overload]
        # Set any string longer than n_digits to NA
        .replace(f"[\\d]{{{n_digits + 1},}}", pd.NA, regex=True)
        # Pad the numeric string with leading zeroes to n_digits length
        .str.zfill(n_digits)
        # All-zero ZIP & FIPS codes are invalid.
        # Also catches empty strings that were zero padded.
        # pandas-stubs' Scalar type does not include pd.NA
        .replace({n_digits * "0": pd.NA})  # type: ignore[bad-assignment]
    )
    if not out_col.str.match(f"^[\\d]{{{n_digits}}}$").all():
        raise ValueError(
            f"Failed to generate zero-padded numeric strings of length {n_digits}."
        )
    return out_col


def iterate_multivalue_dict(**kwargs):
    """Make dicts from dict with main dict key and one value of main dict.

    If kwargs is {'form;: 'gas_distribution', 'years': [2019, 2020]}, it will yield these results:
        {'form': 'gas_distribution', 'years': 2019}
        {'form': 'gas_distribution', 'years': 2020}
    """
    single_valued = {
        k: v for k, v in kwargs.items() if not (isinstance(v, list | tuple))
    }

    # Transform multi-valued {k: vlist} into {k1: [{k1: v1}, {k1: v2}, ...], k2: [...], ...}
    multi_valued = {
        k: [{k: v} for v in vlist]
        for k, vlist in kwargs.items()
        if (isinstance(vlist, list | tuple))
    }

    for value_assignments in itertools.product(*multi_valued.values()):
        result = dict(single_valued)
        for k_v in value_assignments:
            result.update(k_v)
        yield result


def dedupe_on_category(
    dedup_df: pd.DataFrame, base_cols: list[str], category_name: str, sorter: list[str]
) -> pd.DataFrame:
    """Deduplicate a df using a sorted category to retain preferred values.

    Use a sorted category column to retain your preferred values when a
    dataframe is deduplicated.

    Args:
        dedup_df: the dataframe with the records to deduplicate.
        base_cols: list of columns which must not be duplicated.
        category_name: name of the categorical column to order values for deduplication.
        sorter: sorted list of categorical values found in the ``category_name`` column.

    Returns:
        The deduplicated dataframe.
    """
    dedup_df[category_name] = dedup_df[category_name].astype(
        pd.CategoricalDtype(categories=sorter, ordered=True)
    )

    # Sort by category_name as a tiebreaker: rows tied on base_cols would
    # otherwise resolve to whichever value happens to come first in
    # dedup_df, which isn't guaranteed to be stable across upstream row
    # order.
    return dedup_df.sort_values(category_name).drop_duplicates(
        subset=base_cols, keep="first"
    )


def dedupe_and_drop_nas(
    dedup_df: pd.DataFrame,
    primary_key_cols: list[str],
) -> pd.DataFrame:
    """Deduplicate a df by comparing primary key columns and dropping null rows.

    When a primary key appears twice in a dataframe, and one record is all null other
    than the primary keys, drop the null row.

    Args:
        dedup_df: the dataframe with the records to deduplicate.
        primary_key_cols: list of columns which must not be duplicated.

    Returns:
        The deduplicated dataframe.
    """
    dupes = dedup_df.loc[dedup_df.duplicated(subset=primary_key_cols, keep=False)]
    dupe_groups = dupes.groupby(primary_key_cols)
    if (dupe_groups.nunique() > 1).any().any():  # noqa: PD101
        raise AssertionError(
            f"Duplicate records with disagreeing data: {dupes[dupes.set_index(primary_key_cols).index.duplicated(keep=False)]}"
        )
    deduped = dupe_groups.first().reset_index()
    # replace the duplicated rows with the deduped versions
    return pd.concat(
        [dedup_df.drop_duplicates(subset=primary_key_cols, keep=False), deduped],
        ignore_index=True,
    )


def drop_records_with_null_in_column(
    df: pd.DataFrame, column: str, num_of_expected_nulls: int
) -> pd.DataFrame:
    """Drop a prescribed number of records with null values in a column.

    Args:
        df: table with column to check.
        column: name of column with potential null values.
        num_of_expected_nulls: the number of records with null values in the column

    Raises:
        AssertionError: If there are more nulls in the df then the
            num_of_expected_nulls.
    """
    # ensure there isn't more than the expected number of nulls before dropping
    if len(null_records := df[df[column].isnull()]) > num_of_expected_nulls:
        raise AssertionError(
            f"Expected {num_of_expected_nulls} or less records with a null values {column} but found {len(null_records)}"
        )
    df = df.dropna(subset=[column])
    return df


def standardize_percentages_ratio(
    frac_df: pd.DataFrame,
    mixed_cols: list[str],
    years_to_standardize: list[int],
) -> pd.DataFrame:
    """Standardize year-to-year changes in mixed percentage/ratio reporting in a column.

    When a column uses both 0-1 and 0-100 scales to describe percentages, standardize
    the years using 0-100 scales to 0-1 ratios/fractions.

    Args:
        frac_df: the dataframe with the columns to standardize.
        mixed_cols: list of columns which should get standardized to the 0-1 scale.
        years_to_standardize: range of dates over which the standardization should occur.

    Returns:
        The standardized dataframe.
    """
    logger.info(f"Standardizing ratios and percentages for {mixed_cols}")
    for col in mixed_cols:
        # Coerce to float64. pandas 3's read_excel leaves some of these mixed
        # columns as strings; pd.to_numeric still raises loudly on genuinely
        # non-numeric junk, preserving the original guard's intent. Working in float
        # also avoids a lossy in-place division on an integer column below.
        try:
            frac_df[col] = pd.to_numeric(frac_df[col]).astype("float64")
        except (ValueError, TypeError) as err:
            raise AssertionError(
                f"{col}: Standardization method requires numeric dtype."
            ) from err
        if "report_year" in frac_df:
            dates = (frac_df.report_year >= min(years_to_standardize)) & (
                frac_df.report_year <= max(years_to_standardize)
            )
        elif "report_date" in frac_df:
            dates = (frac_df.report_date.dt.year >= min(years_to_standardize)) & (
                frac_df.report_date.dt.year <= max(years_to_standardize)
            )
        else:
            raise AssertionError(
                "Standardization requires a report_year or report_date column."
            )
        frac_df.loc[dates, col] = frac_df.loc[dates, col] / 100
        if frac_df[col].max() > 1:
            raise AssertionError(
                f"{col}: Values >100pct observed: {frac_df.loc[frac_df[col] > 1][col].unique()}"
            )
    return frac_df


def calc_capacity_factor(
    df: pd.DataFrame,
    freq: AggregationFreq,
    min_cap_fact: float | None = None,
    max_cap_fact: float | None = None,
) -> pd.DataFrame:
    """Calculate capacity factor.

    Capacity factor is calculated from the capacity, the net generation over a
    time period and the hours in that same time period. The dates from that
    dataframe are pulled out to determine the hours in each period based on
    the frequency. The number of hours is used in calculating the capacity
    factor. Then records with capacity factors outside the range specified by
    ``min_cap_fact`` and ``max_cap_fact`` are dropped.

    Args:
        df: table with required inputs for capacity factor (``report_date``,
            ``net_generation_mwh`` and ``capacity_mw``).
        freq: String describing time frequency at which to aggregate the reported data,
            such as ``MS`` (month start) or ``YS`` (annual start).
        min_cap_fact: Lower bound, below which values are set to NaN. If None, don't use
            a lower bound. Default is None.
        max_cap_fact: Upper bound, below which values are set to NaN.  If None, don't
            use an upper bound. Default is None.

    Returns:
        Modified version of the input DataFrame with an additional ``capacity_factor``
        column.
    """
    # get a unique set of dates to generate the number of hours
    dates = df["report_date"].drop_duplicates()
    dates_to_hours = pd.DataFrame(
        data={
            "report_date": dates,
            "hours": dates.apply(
                lambda d: (
                    (
                        pd.date_range(d, periods=2, freq=freq)[1]
                        - pd.date_range(d, periods=2, freq=freq)[0]
                    )
                    / pd.Timedelta(hours=1)
                )
            ),
        }
    )

    df = (
        # merge in the hours for the calculation
        df.merge(dates_to_hours, on=["report_date"])
        # actually calculate capacity factor wooo!
        .assign(
            capacity_factor=lambda x: x.net_generation_mwh / (x.capacity_mw * x.hours)
        )
        # Replace unrealistic capacity factors with NaN
        .pipe(oob_to_nan, ["capacity_factor"], lb=min_cap_fact, ub=max_cap_fact)
        .drop(["hours"], axis=1)
    )
    return df


def weighted_average(
    df: pd.DataFrame, data_col: str, weight_col: str, by: list[str]
) -> pd.DataFrame:
    """Generate a weighted average.

    Args:
        df: A DataFrame containing, at minimum, the columns specified in the other
            parameters data_col and weight_col.
        data_col: column name of data column to average
        weight_col: column name to weight on
        by: List of columns to group by when calculating the weighted average value.

    Returns:
        A table with ``by`` columns as the index and the weighted ``data_col``.
    """
    df["_data_times_weight"] = df[data_col] * df[weight_col]
    df["_weight_where_notnull"] = df[weight_col].where(df[data_col].notnull())
    g = df.groupby(by, observed=True)
    result = g["_data_times_weight"].sum(min_count=1) / g["_weight_where_notnull"].sum(
        min_count=1
    )
    del df["_data_times_weight"], df["_weight_where_notnull"]
    return result.to_frame(name=data_col)  # .reset_index()


def sum_and_weighted_average_agg(
    df_in: pd.DataFrame,
    by: list[str],
    sum_cols: list[str],
    wtavg_dict: dict[str, str],
) -> pd.DataFrame:
    """Aggregate dataframe by summing and using weighted averages.

    Many times we want to aggregate a data table using the same groupby columns but with
    different aggregation methods. This function combines two of our most common
    aggregation methods (summing and applying a weighted average) into one function.
    Because pandas does not have a built-in weighted average method for groupby we use
    :func:``weighted_average``.

    Args:
        df_in: input table to aggregate. Must have columns in ``id_cols``, ``sum_cols``
            and keys from ``wtavg_dict``.
        by: columns to group/aggregate based on. These columns will be passed as an
            argument into grouby as ``by`` arg.
        sum_cols: columns to sum.
        wtavg_dict: dictionary of columns to average (keys) and columns to weight by
           (values).

    Returns:
        table with join of columns from ``by``, ``sum_cols`` and keys of ``wtavg_dict``.
        Primary key of table will be ``by``.
    """
    logger.debug(f"grouping by {by}")
    # we are keeping the index here for easy merging of the weighted cols below
    df_out = df_in.groupby(by=by, as_index=True, observed=True)[sum_cols].sum(
        min_count=1
    )
    for data_col, weight_col in wtavg_dict.items():
        df_out.loc[:, data_col] = weighted_average(
            df_in, data_col=data_col, weight_col=weight_col, by=by
        )[data_col]
    return df_out.reset_index()


def get_eia_ferc_acct_map() -> pd.DataFrame:
    """Get map of EIA technology_description/pm codes <> ferc accounts.

    Returns:
        pandas.DataFrame: table which maps the combination of EIA's technology
            description and prime mover code to FERC Uniform System of Accounts
            (USOA) accounting names. Read more about USOA
            `here
            <https://www.ferc.gov/enforcement-legal/enforcement/accounting-matters>`__
            The output table has the following columns: ``['technology_description',
            'prime_mover_code', 'ferc_acct_name']``
    """
    eia_ferc_acct_map = pd.read_csv(
        PUDL_PACKAGE_DATA_PATH / "glue" / "ferc_acct_to_pm_tech_map.csv"
    )
    return eia_ferc_acct_map


def dedupe_n_flatten_list_of_lists(mega_list: list) -> list:
    """Flatten a list of lists and remove duplicates."""
    return list({item for sublist in mega_list for item in sublist})


def flatten_list(xs: Iterable) -> Generator:
    """Flatten an irregular (arbitrarily nested) list of lists (or sets).

    Inspiration from
    `here <https://stackoverflow.com/questions/2158395/flatten-an-irregular-arbitrarily-nested-list-of-lists>`__
    """
    for x in xs:
        if isinstance(x, Iterable) and not isinstance(x, str | bytes):
            yield from flatten_list(x)
        else:
            yield x


def convert_df_to_excel_file(df: pd.DataFrame, **kwargs) -> pd.ExcelFile:
    """Convert a :class:`pandas.DataFrame` into a :class:`pandas.ExcelFile`.

    Args:
        df: The DataFrame to convert.
        kwargs: Additional arguments to pass into :meth:`pandas.to_excel`.

    Returns:
        The contents of the input DataFrame, represented as an ExcelFile.
    """
    bio = BytesIO()
    with pd.ExcelWriter(bio, engine="xlsxwriter") as writer:
        df.to_excel(writer, **kwargs)
    bio.seek(0)
    return pd.ExcelFile(bio, engine="calamine")


def get_asset_keys(
    assets: list[AssetsDefinition], exclude_asset_specs: bool = True
) -> set[AssetKey]:
    """Get a set of asset keys from a list of asset definitions.

    Args:
        assets: list of asset definitions.
        exclude_asset_specs: exclude AssetSpecs in the returned list.
            Some selection operations don't allow AssetSpec keys.

    Returns:
        A set of asset keys.
    """
    asset_keys: set[AssetKey] = set()
    for asset in assets:
        if isinstance(asset, AssetSpec):
            if not exclude_asset_specs:
                asset_keys.add(asset.key)
        else:
            asset_keys.update(asset.keys)
    return asset_keys


def get_asset_group_keys(
    asset_group: str, all_assets: list[AssetsDefinition]
) -> list[str]:
    """Get a list of asset names in a given asset group.

    Args:
        asset_group: the name of the asset group.
        all_assets: the collection of assets to select the group from.

    Return:
        A list of asset names in the asset_group.
    """
    asset_keys = AssetSelection.groups(asset_group).resolve(all_assets)
    return [asset.to_python_identifier() for asset in list(asset_keys)]


def convert_col_to_bool(
    df: pd.DataFrame, col_name: str, true_values: list, false_values: list
) -> pd.DataFrame:
    """Turn a column into a boolean while preserving NA values.

    You don't have to specify NA as true or false - it will preserve it's NA-ness unless
    you add it to one of the input true/false lists.

    Args:
        df: The dataframe containing the column you want to change.
        col_name: The name of the column you want to turn into a boolean (must be an
            existing column, not a new column name).
        true_values: The list of values in col_name that you want to be marked as True.
        false_values: The list of values appearing in col_name that you want to be
            False.

    Raises:
        AssertionError: if there are non-NA values in col_name that aren't specified in
            true_values or false_values.
        AssertionError: if there are values that appear in both true_values and
            false_values.

    Returns:
        pd.DataFrame: The original dataframe with col_name as a boolean column.
    """
    # Make sure inputs are valid
    if unspecified_values := [
        x for x in df[col_name].dropna().unique() if x not in true_values + false_values
    ]:
        raise AssertionError(
            "Found values besides NA that are not categorized as True or False: "
            f"{unspecified_values}"
        )
    if [x for x in true_values if x in false_values]:
        raise AssertionError(
            "Duplicate values in true and false! You can only pick one."
        )
    # Set values as true or value. Astype boolean should preserve NA values.
    # This is easier than building an input dictionary for pandas map or replace
    # functions.
    df = df.copy(deep=False)
    # Build the boolean column as a whole rather than assigning True/False into the
    # existing (possibly string) column, which pandas 3 rejects as a lossy setitem.
    bool_col = pd.Series(pd.NA, index=df.index, dtype="boolean")
    bool_col[df[col_name].isin(true_values)] = True
    bool_col[df[col_name].isin(false_values)] = False
    df[col_name] = bool_col

    return df


def fix_boolean_columns(
    df: pd.DataFrame,
    boolean_columns_to_fix: list[str],
    inplace: bool = False,
) -> pd.DataFrame:
    """Fix standard issues with boolean columns.

    Most boolean columns have either "Y" for True or "N" for False. A subset of the
    columns have "X" values which represents a False value. A subset of the columns
    have "U" values, presumably for "Unknown," which must be set to null in order to
    convert the columns to datatype Boolean. Other data sources may use a 1/0 system
    instead, with 1 as True and 0 as False.

    If running with ``inplace=True``, will run in-place versions of the fill and
    replace operations instead of returning a copy of the data frame. This mode is
    useful for memory-intensive data frames, but be aware that upstream processes
    retaining a reference to the data will see the changes made here.
    """
    fillna_cols = dict.fromkeys(boolean_columns_to_fix, pd.NA)
    # Annotated loosely because pandas-stubs' Scalar type does not include pd.NA
    boolean_replace_cols: dict[str, Any] = {
        col: {"Y": True, "N": False, "X": False, "U": pd.NA, 1: True, 0: False}
        for col in boolean_columns_to_fix
    }
    if inplace:
        df.fillna(fillna_cols, inplace=True)  # noqa: PD002
        df.replace(to_replace=boolean_replace_cols, inplace=True)  # noqa: PD002
        return df
    return df.fillna(fillna_cols).replace(to_replace=boolean_replace_cols)


MergeValidate = Literal[
    "1:1",
    "1:m",
    "m:1",
    "m:m",
    "one_to_one",
    "one_to_many",
    "many_to_one",
    "many_to_many",
]
"""Mirrors the ``validate`` literal accepted by :meth:`pandas.DataFrame.merge`."""


def scale_by_ownership(
    gens: pd.DataFrame,
    own_eia860: pd.DataFrame,
    scale_cols: list,
    validate: MergeValidate = "1:m",
) -> pd.DataFrame:
    """Generate proportional data by ownership %s.

    Why do we have to do this at all? Sometimes generators are owned by
    many different utility owners that own slices of that generator. EIA
    reports which portion of each generator is owned by which utility
    relatively clearly in their ownership table. On the other hand, in
    FERC1, sometimes a partial owner reports the full plant-part, sometimes
    they report only their ownership portion of the plant-part. And of
    course it is not labeled in FERC1. Because of this, we need to compile
    all of the possible ownership slices of the EIA generators.

    In order to accumulate every possible version of how a generator could
    be reported, this method generates two records for each generator's
    reported owners: one of the portion of the plant part they own and one
    for the plant-part as a whole. The portion records are labeled in the
    ``ownership_record_type`` column as "owned" and the total records are labeled as
    "total".

    In this function we merge in the ownership table so that generators
    with multiple owners then have one record per owner with the
    ownership fraction (in column ``fraction_owned``). Because the ownership
    table only contains records for generators that have multiple owners,
    we assume that all other generators are owned 100% by their operator.
    Then we generate the "total" records by duplicating the "owned" records
    but assigning the ``fraction_owned`` to be 1 (i.e. 100%).

    Arguments:
        gens: table with records at the generator level and generator attributes
            to be scaled by ownership, must have columns ``plant_id_eia``,
            ``generator_id``, and ``report_date``
        own_eia860: the denormalized :ref:`out_eia860__yearly_ownership` table. If
            ``gens`` contains ``utility_id_pudl`` or ``utility_name_eia`` columns,
            the owner's PUDL utility ID and EIA utility name are swapped in
            alongside the owner's ``utility_id_eia``.
        scale_cols: a list of columns in the generator table to slice by ownership
            fraction
        validate: how to validate merging the ownership table onto the
            generators table
    Returns:
        Table of generator records with ``scale_cols`` sliced by ownership fraction
        such that there is a "total" and "owned" record for each generator owner.
        The "owned" records have the generator's data scaled to the ownership
        percentage (e.g. if a 200 MW generator has a 75% stake owner and a 25%
        stake owner, this will result in two "owned" records with 150 MW and 50 MW).
        The "total" records correspond to the full plant for every owner (e.g. using
        the same 2-owner 200 MW generator as above, each owner will have a
        records with 200 MW).
    """
    # Map columns in gens which describe the operator utility to the columns in
    # own_eia860 which describe the same attribute of the owner utility. Every
    # column in this map gets swapped for the owner's version, so that the
    # records of jointly owned generators describe their owners rather than all
    # inheriting the operator's IDs and name. See:
    # https://github.com/catalyst-cooperative/pudl/issues/5430
    operator_owner_col_map = {"utility_id_eia": "owner_utility_id_eia"}
    # In the denormalized ownership table, utility_id_pudl describes the owner.
    if "utility_id_pudl" in gens.columns and "utility_id_pudl" in own_eia860.columns:
        operator_owner_col_map["utility_id_pudl"] = "owner_utility_id_pudl"
        own_eia860 = own_eia860.rename(
            columns={"utility_id_pudl": "owner_utility_id_pudl"}
        )
    if (
        "utility_name_eia" in gens.columns
        and "owner_utility_name_eia" in own_eia860.columns
    ):
        operator_owner_col_map["utility_name_eia"] = "owner_utility_name_eia"

    # grab the ownership table, and reduce it to only the columns we need
    own860 = own_eia860[
        [
            "plant_id_eia",
            "generator_id",
            "report_date",
            "fraction_owned",
        ]
        + list(operator_owner_col_map.values())
    ].pipe(convert_cols_dtypes, "eia")
    # we're left merging BC we've removed the retired gens, which are
    # reported in the ownership table
    gens = gens.merge(
        own860,
        how="left",
        on=["plant_id_eia", "generator_id", "report_date"],
        validate=validate,
    )
    # gens that don't show up in the ownership table are assumed to be owned
    # 100% by their operator, so the operator's utility columns carry over
    unowned = gens.owner_utility_id_eia.isna()
    gens["fraction_owned"] = gens["fraction_owned"].fillna(value=1)
    for operator_col, owner_col in operator_owner_col_map.items():
        gens[owner_col] = gens[owner_col].where(~unowned, gens[operator_col])
    # swap in the owner as the utility
    gens = (
        gens.assign(ownership_record_type="owned")
        .drop(columns=list(operator_owner_col_map))
        .rename(columns={v: k for k, v in operator_owner_col_map.items()})
    )

    # duplicate all of these "owned" records, assign 1 to all of the
    # fraction_owned column to indicate 100% ownership, and add these new
    # "total" records to the "owned"
    gens = pd.concat(
        [
            gens,
            gens.assign(fraction_owned=1, ownership_record_type="total"),
        ]
    )
    # Scaling by a fractional ownership share is inherently fractional, so the scaled
    # columns are always float64. We deliberately assign with ``gens[scale_cols] =``
    # rather than ``gens.loc[:, scale_cols] =``: ``.loc`` writes into the existing
    # columns in place and so keeps their dtype, and pandas 3 raises when that would
    # put float results into an integer column. Plain ``[]`` assignment replaces the
    # columns wholesale, letting their dtype change. The explicit cast before the
    # multiply makes the output dtype independent of the input dtype.
    gens[scale_cols] = (
        gens[scale_cols]
        .astype("float64")
        .multiply(gens["fraction_owned"], axis="index")
    )
    return gens


def assert_cols_areclose(
    df: pd.DataFrame,
    a_cols: list[str],
    b_cols: list[str],
    mismatch_threshold: float,
    message: str,
):
    """Check if two column sets of a dataframe are close to each other.

    Ignores NANs and raises if there are too many mismatches.
    """
    # we use df.loc, so if we use a debugger in here we can see the actual data
    # instead of just whether or not there are matches.
    mismatch = df.loc[
        ~np.ma.filled(
            np.isclose(
                np.ma.masked_where(np.isnan(df[a_cols]), df[a_cols]),
                np.ma.masked_where(np.isnan(df[b_cols]), df[b_cols]),
                equal_nan=True,
            )
        )
    ]
    mismatch_ratio = len(mismatch) / len(df)
    if mismatch_ratio > mismatch_threshold:
        raise AssertionError(
            f"{message} Mismatch ratio {mismatch_ratio:.01%} > "
            f"threshold {mismatch_threshold:.01%}."
        )


class TableDiff(NamedTuple):
    """Represent a diff between two versions of the same table."""

    deleted: pd.DataFrame
    added: pd.DataFrame
    changed: pd.DataFrame
    old_df: pd.DataFrame
    new_df: pd.DataFrame


def diff_wide_tables(
    primary_key: Iterable[str], old: pd.DataFrame, new: pd.DataFrame
) -> TableDiff:
    """Diff values across multiple iterations of the same wide table.

    We often have tables with many value columns; a straightforward comparison of two
    versions of the same table will show you that two rows are different, but
    won't show which of the many values changed.

    So we melt the table based on some sort of primary key columns then diff
    the old and new values.
    """
    primary_key = list(primary_key)
    old_melted = old.melt(id_vars=primary_key, var_name="field").set_index(
        primary_key + ["field"]
    )
    new_melted = new.melt(id_vars=primary_key, var_name="field").set_index(
        primary_key + ["field"]
    )
    old_aligned, new_aligned = old_melted.align(new_melted)
    comparison = old_aligned.compare(new_aligned, result_names=("old", "new"))
    if comparison.empty:
        return TableDiff(
            deleted=pd.DataFrame(),
            added=pd.DataFrame(),
            changed=pd.DataFrame(),
            old_df=old,
            new_df=new,
        )

    old_values = comparison[("value", "old")]
    new_values = comparison[("value", "new")]
    added = comparison[old_values.isna() & new_values.notna()]
    deleted = comparison[old_values.notna() & new_values.isna()]
    changed = comparison[old_values.notna() & new_values.notna()]
    return TableDiff(
        deleted=deleted, added=added, changed=changed, old_df=old, new_df=new
    )


def retry(
    func: Callable,
    retry_on: tuple[type[BaseException], ...],
    max_retries=5,
    base_delay_sec=1,
    **kwargs,
):
    """Retry a function with a short sleep between each try.

    Sleeps twice as long before each retry as the last one, e.g. 1/2/4/8/16
    seconds.

    Args:
        func: the function to retry
        retry_on: the errors to catch.
        base_delay_sec: how much time to sleep for the first retry.
        kwargs: keyword arguments to pass to the wrapped function. Pass non-kwargs as
            kwargs too.
    """
    for try_count in range(max_retries):
        delay = 2**try_count * base_delay_sec
        try:
            return func(**kwargs)
        except retry_on as e:
            logger.info(
                f"{e}: retry in {delay}s. {try_count}/{max_retries} retries used."
            )
            time.sleep(delay)
    return func(**kwargs)


def get_parquet_table_polars(
    table_name: str,
    partitions: dict | None = None,
    paths: PudlPaths | None = None,
) -> pl.LazyFrame:
    """Read a table from a parquet file and return as a polars LazyFrame.

    Args:
        table_name: Name of the table to read.
        partitions: Optional dictionary of partitions to filter the data. See
            :class:`ParquetData` definition for details.
        paths: optional :class:`PudlPaths`. By default, the default
            :class:`PudlPaths` will be used.

    Returns:
        A polars LazyFrame representing the table.
    """
    # Get the Parquet file path
    if partitions is None:
        resolved_paths = PudlPaths() if paths is None else paths
        parquet_path = resolved_paths.parquet_path(table_name)
    else:
        parquet_data = ParquetData(table_name=table_name, partitions=partitions)
        # Points to a directory of parquet files when there partitions is non None
        parquet_path = parquet_data.parquet_path

    return pl.scan_parquet(parquet_path)


def _fix_residual_dtypes(df: pd.DataFrame, resource: Resource) -> pd.DataFrame:
    """Fix the two dtype gaps ``dtype_backend="numpy_nullable"`` can't get right.

    Integer and datetime columns already come back from a
    ``dtype_backend="numpy_nullable"`` read matching their pandas targets (see
    ``FIELD_DTYPES_PANDAS``) directly. Two gaps remain, neither fixable by
    ``dtype_backend`` alone:

    * "number" columns come back as pandas' nullable ``Float64``, but PUDL's target
      is plain (non-nullable) ``float64`` -- unlike integers, floats can already
      represent missing values natively via ``NaN``, so PUDL doesn't use the
      nullable dtype for them.
    * "date" columns (Arrow ``date32``) always come back as plain ``object`` holding
      Python ``datetime.date`` scalars, since pandas has no native nullable
      date-only dtype.
    """
    fixes = {
        field.name: field.to_pandas_dtype()
        for field in resource.schema.fields
        if field.type in ("number", "date") and field.name in df.columns
    }
    return df.astype(fixes) if fixes else df


def get_parquet_table(
    table_name: str,
    columns: list[str] | None = None,
    filters: list[tuple[str, str, Any]]
    | list[list[tuple[str, str, Any]]]
    | None = None,
    paths: PudlPaths | None = None,
) -> pd.DataFrame | gpd.GeoDataFrame:
    """Read a table from Parquet files with optional column selection and filtering.

    This function provides a general-purpose interface for reading PUDL tables from
    Parquet files. It supports selective column reading for performance and optional
    filters for data subsetting.

    Args:
        table_name: Name of the table to read.
        columns: List of columns to read. If None, all columns are read.
        filters: Optional filters to apply when reading the Parquet file. See the
            :func:`pyarrow.parquet.read_table` documentation for details on filter
            syntax. If None, no filters are applied.

    Returns:
        DataFrame with the requested data, with PUDL schema validation applied.

    Raises:
        FileNotFoundError: If the Parquet file for the table doesn't exist.
        ValueError: If the table_name is not a valid PUDL resource.
    """
    # Import here to avoid circular imports
    from pudl.metadata.classes import Resource

    resource = Resource.from_id(table_name)
    if columns is None:
        columns = resource.get_field_names()
    # Get the schema for validation
    pyarrow_schema = resource.to_pyarrow()

    # Get the Parquet file path
    resolved_paths = PudlPaths() if paths is None else paths
    parquet_path = resolved_paths.parquet_path(table_name)

    is_geospatial = any(resource.get_field(col).type == "geometry" for col in columns)

    full_read = set(columns) == set(resource.get_field_names())

    if is_geospatial:
        df = gpd.read_parquet(
            path=parquet_path,
            columns=columns,
            filters=filters,
            schema=pyarrow_schema,
            use_threads=True,
            memory_map=True,
        )
        # geopandas' reader has no equivalent to pandas' dtype_backend, so this
        # branch still needs enforce_schema's full re-cast (which also runs the
        # primary-key check for a full read).
        df = (
            resource.enforce_schema(df)
            if full_read
            else apply_pudl_dtypes(df, resource=resource.name)
        )
    else:  # not geospatial -- the normal case
        df = pd.read_parquet(
            path=parquet_path,
            columns=columns,
            filters=filters,
            schema=pyarrow_schema,
            use_threads=True,
            memory_map=True,
            dtype_backend="numpy_nullable",
        )
        if not full_read:
            # For specific columns, apply PUDL dtypes including resource-level overrides
            df = apply_pudl_dtypes(df, resource=resource.name)
        else:
            # dtype_backend="numpy_nullable" already gets every column to PUDL's target
            # dtype except for the few gaps _fix_residual_dtypes covers -- enforce_schema's
            # full re-cast of every column, including enum fields, is redundant here: pandas'
            # Categorical reconstructs a constrained dtype's full category list (even unused
            # ones) straight from the Parquet dictionary page, with no PUDL-metadata-driven
            # re-derivation needed. See tests/unit/helpers_test.py's
            # test_constrained_categorical_cross_backend_parquet_roundtrip.
            df = _fix_residual_dtypes(df, resource)
            if errors := resource.check_primary_key(df):
                raise ValueError(
                    f"{resource.name}: " + "\n".join(str(error) for error in errors)
                )

    return df


def standardize_phone_column(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    """Standardize phone numbers in the specified columns of the DataFrame.

    US numbers: ###-###-####
    International numbers with the international code at the beginning.
    Numbers with extensions will be appended with "x#".
    Non-numeric entries will be returned as np.nan. Entries with fewer than
    10 digits will be returned with no hyphens.

    Args:
        df: The DataFrame to modify.
        columns: A list of the names of the columns that need to be standardized.

    Returns:
        The modified DataFrame with standardized phone numbers in the same column.
    """
    # Define a regex pattern to identify and separate extensions
    extension_pattern = r"[xX](\d+)$"

    # Standardize each specified column
    for column in columns:
        # Convert column to string type for consistent processing
        df[column] = df[column].astype("string")

        # Remove ".0" from the end of phone numbers, if present
        df[column] = df[column].str.replace(r"\.0$", "", regex=True)

        # Separate phone number from extension, if present
        phone_main = df[column].str.extract(r"^(.*?)(?:[xX].*)?$")[0]
        extension = df[column].str.extract(extension_pattern)[0]

        # Remove non-digit characters from the main phone number
        phone_main = phone_main.str.replace(r"[^\d]", "", regex=True)

        # Handle numbers with exactly 10 digits (US format)
        df[column] = phone_main.where(
            phone_main.str.len() != 10,
            phone_main.str.slice(0, 3)
            + "-"
            + phone_main.str.slice(3, 6)
            + "-"
            + phone_main.str.slice(6, 10),
        )

        # For numbers with an extension, append it back
        df[column] = df[column].where(extension.isna(), df[column] + "x" + extension)

        # Replace invalid or empty phone numbers with NaN
        # A single regex catches empty and all-zero strings; na=True catches nulls
        # without mixing boolean dtypes, which pandas 3 can't combine when NA is present.
        invalid_mask = phone_main.str.fullmatch(r"0*", na=True)
        df[column] = df[column].mask(invalid_mask, pd.NA)

    return df


class ParquetData(BaseModel):
    """Wrap table data offloaded as parquet file(s) on disk.

    Writing data to disk as parquet files enables the use of highly efficient
    processing/transforms with tools like Polars or duckdb. This class provides
    helpers for managing paths to parquet data on disk.
    """

    table_name: str
    """Name of the table corresponding to the parquet data."""

    partitions: dict[str, Any] = Field(default_factory=dict)
    """Optional dictionary of partition values indicating what data is being offloaded to disk.

    If passed ``{'years': 1995}`` then this class will produce a parquet file at the
    path ``PudlPaths().parquet_path() / table_name / 1995.parquet``.  if passed
    ``{'years': 1995, 'states': 'CA'}`` then this class will produce a parquet file at
    the path ``PudlPaths().parquet_path() / table_name / 1995_ca.parquet``.  If
    partitions is empty, then the parquet file will be written
    ``PudlPaths().parquet_path() / table_name / {table_name}.parquet``.
    """

    @property
    def parquet_directory(self) -> Path:
        """Get path to directory for writing/reading parquet files."""
        parquet_path = PudlPaths().parquet_path() / self.table_name
        parquet_path.mkdir(exist_ok=True, parents=True)
        return parquet_path

    @property
    def parquet_path(self) -> Path:
        """Get name of an individual parquet file corresponding to a single partition of data."""
        if self.partitions != {}:
            filename = "_".join(map(str, self.partitions.values())) + ".parquet"
        else:
            filename = f"{self.table_name}.parquet"
        return self.parquet_directory / filename


def persist_table_as_parquet(
    table_data: pd.DataFrame | pl.LazyFrame | duckdb.DuckDBPyRelation,
    table_name: str,
    partitions: dict[str, Any] | None = None,
    use_native_duckdb_writer: bool = False,
    allow_enum_columns: bool = False,
) -> ParquetData:
    """Write data from DataFrame or LazyFrame to disk as a parquet file.

    Offloading data to disk allows Polars and duckdb to perform highly efficient
    transforms.

    The file is compressed with :data:`pudl.PARQUET_COMPRESSION` at
    :data:`pudl.PARQUET_COMPRESSION_LEVEL`.

    Args:
        table_data: Tabular data to write to disk.
        table_name: Table name used to construct path to/name of parquet file.
        partitions: Optional partition dimension values indicating the data to be
            written.
        use_native_duckdb_writer: Only used when ``table_data`` is a
            ``DuckDBPyRelation``. If ``True``, use DuckDB's own multi-threaded
            ``write_parquet()`` instead of the default Arrow-based batch writer.
            This is faster, but flattens any ENUM columns down to plain strings,
            losing the dictionary/Categorical type that the default writer
            preserves for consistency with PUDL's pandas/Polars writers -- only
            set this when ``table_data`` is known not to contain ENUM columns
            (e.g. it's a raw-extraction relation with no metadata ``Resource``
            declaring an intended categorical type), or when that dtype loss is
            acceptable (see ``allow_enum_columns``).
        allow_enum_columns: Only used when ``use_native_duckdb_writer`` is
            ``True``. If ``True``, skips the ENUM-column check above and writes
            with the native writer regardless, flattening any ENUM column to a
            plain string.

    Raises:
        TypeError: If ``table_data`` isn't a ``pd.DataFrame``, ``pl.LazyFrame``, or
            ``duckdb.DuckDBPyRelation``.
        ValueError: If ``use_native_duckdb_writer`` is ``True``, ``table_data``
            contains an ENUM column, and ``allow_enum_columns`` is ``False``.
    """
    # Create ParquetData class to get path to write parquet file
    parquet_data = ParquetData(table_name=table_name, partitions=partitions or {})
    compression_options: dict[str, Any] = {
        "compression": pudl.PARQUET_COMPRESSION,
        "compression_level": pudl.PARQUET_COMPRESSION_LEVEL,
    }
    if isinstance(table_data, pd.DataFrame):
        table_data.to_parquet(parquet_data.parquet_path, **compression_options)
    elif isinstance(table_data, pl.LazyFrame):
        table_data.sink_parquet(
            parquet_data.parquet_path, engine="streaming", **compression_options
        )
    elif isinstance(table_data, duckdb.DuckDBPyRelation):
        # DuckDB's own to_parquet() writer flattens ENUM columns down to plain
        # Arrow `string` in the file's schema -- it still dictionary-encodes them
        # at the physical Parquet page level (no space penalty), but loses the
        # logical-type signal that lets pandas/Polars reconstitute a categorical
        # column on read, unlike files written by either of those two backends.
        # Converting to Arrow first preserves it correctly: DuckDB's Arrow export
        # maps ENUM to a real `dictionary<values=string, indices=...>` type, which
        # pandas and Polars both recognize. to_arrow_reader() is a genuine
        # streaming, batched RecordBatchReader (not a single materialized Table),
        # so writing it out batch-by-batch keeps memory bounded to one batch at a
        # time -- necessary for our largest DuckDB-produced tables.
        #
        # This is measurably slower than DuckDB's native to_parquet() (~7-10x on
        # core_ferceqr__transactions' largest quarterly partition, 58.9M rows):
        # DuckDB's own writer runs its internal engine across all CPU cores, while
        # pyarrow's ParquetWriter writes single-threaded regardless of batch size
        # or pyarrow's global thread-pool settings. Accepted deliberately -- this
        # data is processed rarely and quarters are written in parallel, so the
        # wall-clock cost of any one partition writing more slowly matters less
        # than getting correct, cross-backend-readable categorical dtypes.
        if use_native_duckdb_writer:
            if not allow_enum_columns:
                enum_cols = [
                    col
                    for col, dtype in zip(
                        table_data.columns, table_data.types, strict=True
                    )
                    if str(dtype).startswith("ENUM")
                ]
                if enum_cols:
                    raise ValueError(
                        f"use_native_duckdb_writer=True was requested for {table_name}, "
                        f"but it has ENUM column(s) {enum_cols} that would silently lose "
                        "their dictionary type. Use the default Arrow-based writer "
                        "instead, or pass allow_enum_columns=True if that loss is "
                        "acceptable for this table."
                    )
            # DuckDB's write_parquet() has no compression_level parameter, unlike
            # the pandas/Polars/pyarrow writers above and below.
            table_data.write_parquet(
                str(parquet_data.parquet_path),
                compression=compression_options["compression"],
            )
        else:
            row_group_size = 100_000
            reader = table_data.to_arrow_reader(batch_size=row_group_size)
            with pq.ParquetWriter(
                str(parquet_data.parquet_path), reader.schema, **compression_options
            ) as writer:
                # DuckDB can emit very small batches, and every write_batch() call produces
                # its own row group. Thousands of tiny row groups bloat the file and the
                # metadata that readers must hold in memory. This block will accumulate
                # batches into a buffer, then write to the final parquet file once we've
                # reached the desired row_group_size
                buffered: list[pa.RecordBatch] = []
                buffered_rows = 0
                for batch in reader:
                    buffered.append(batch)
                    buffered_rows += batch.num_rows
                    # Write batches parquet all at once
                    if buffered_rows >= row_group_size:
                        writer.write_table(
                            pa.Table.from_batches(buffered, schema=reader.schema)
                        )
                        buffered, buffered_rows = [], 0
                # If there are any unwritten batches still in the buffer, write them now
                if buffered:
                    writer.write_table(
                        pa.Table.from_batches(buffered, schema=reader.schema)
                    )
    else:
        raise TypeError(
            "table_data must be of type pd.DataFrame, pl.LazyFrame or duckdb.DuckDBPyRelation."
            f" Got {type(table_data)}."
        )
    return parquet_data


def lf_from_parquet(
    parquet_data: ParquetData, use_all_partitions: bool = False
) -> pl.LazyFrame:
    """Scan parquet file(s) from disk and return Polars LazyFrame.

    Args:
        parquet_data: Points to parquet data on disk.
        use_all_partitions: If true read the entire directory of parquet files.
            Otherwise only read data from the partition specified in parquet_data.
    """
    if use_all_partitions:
        return pl.scan_parquet(parquet_data.parquet_directory)
    return pl.scan_parquet(parquet_data.parquet_path)


def df_from_parquet(
    parquet_data: ParquetData, use_all_partitions: bool = False
) -> pd.DataFrame:
    """Read data from a set of parquet files and return a pandas DataFrame.

    Args:
        parquet_data: Points to parquet data on disk.
        use_all_partitions: If true read the entire directory of parquet files.
            Otherwise only read data from the partition specified in parquet_data.
    """
    if use_all_partitions:
        return pd.read_parquet(parquet_data.parquet_directory)
    return pd.read_parquet(parquet_data.parquet_path)


def duckdb_connect(**overrides: str) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection with resource caps taken from the environment.

    A DuckDB connection defaults to using every CPU core and ~80% of system RAM.
    That is fine for one connection at a time, but PUDL runs many DuckDB-backed
    assets concurrently -- most acutely the FERC EQR partition backfill, where a
    dozen-plus partition runs each open their own connection. Left at the
    defaults, N connections collectively oversubscribe the machine's cores and
    can exhaust its memory (a load average in the hundreds, then an OOM).

    ``PUDL_DUCKDB_THREADS``, ``PUDL_DUCKDB_MEMORY_LIMIT`` (e.g. ``"6GB"``), and
    ``PUDL_DUCKDB_TEMP_DIRECTORY`` cap a single connection. When
    ``memory_limit`` is hit DuckDB spills to ``temp_directory`` rather than
    failing, so a too-low limit only slows a run down. All three are unset
    outside the batch jobs, so local and CI single-asset runs keep DuckDB's
    defaults. Explicit *overrides* win over the environment.
    """
    config: dict[str, Any] = {
        key: value
        for env_var, key in (
            ("PUDL_DUCKDB_THREADS", "threads"),
            ("PUDL_DUCKDB_MEMORY_LIMIT", "memory_limit"),
            ("PUDL_DUCKDB_TEMP_DIRECTORY", "temp_directory"),
        )
        if (value := os.environ.get(env_var))
    } | dict(overrides)
    conn = duckdb.connect(config=config) if config else duckdb.connect()
    # Disable DuckDB's progress bar, which is very noisy in non-interactive logs.
    conn.execute("PRAGMA disable_progress_bar")
    return conn


@contextmanager
def duckdb_relation_from_parquet(
    parquet_data: ParquetData, use_all_partitions: bool = False
) -> Generator[tuple[duckdb.DuckDBPyRelation, duckdb.DuckDBPyConnection]]:
    """Create a duckdb relation to read from parquet files.

    This method is intended to be used as a context manager to keep the duckdb
    connection open while the relation is in use.

    Args:
        parquet_data: Points to parquet data on disk.
        use_all_partitions: If true read the entire directory of parquet files.
            Otherwise only read data from the partition specified in parquet_data.
    """
    # Reading a whole directory can mean globbing thousands of small files (e.g. the
    # per-filing FERC EQR raw tables). DuckDB 2.0's asynchronous read-ahead holds
    # each prefetched file open, which needed ~1,000 simultaneous file handles and
    # failed with "Too many open files". Read-ahead only helps with remote storage,
    # so disable it for these local reads.
    overrides = {"read_ahead_depth": "0"} if use_all_partitions else {}
    with duckdb_connect(**overrides) as conn:
        if use_all_partitions:
            yield conn.read_parquet(f"{parquet_data.parquet_directory}/*.parquet"), conn
        else:
            yield conn.read_parquet(str(parquet_data.parquet_path)), conn


_DUCKDB_INTEGER_TYPES = frozenset(
    {
        "TINYINT",
        "SMALLINT",
        "INTEGER",
        "INT",
        "BIGINT",
        "HUGEINT",
        "UTINYINT",
        "USMALLINT",
        "UINTEGER",
        "UBIGINT",
        "UHUGEINT",
    }
)


def _read_typed_csv_rejecting_narrowing(
    conn: duckdb.DuckDBPyConnection, csv_path: Path, column_types: dict[str, str]
) -> duckdb.DuckDBPyRelation:
    """Read a CSV with explicit column types, without silently rounding bad data.

    DuckDB's CSV reader raises a ``ConversionException`` when a value can't be
    converted to its declared type at all (e.g. text into ``DOUBLE``), so those
    mismatches already fail loudly. But for integer types it silently rounds
    fractional values (e.g. ``"10.5"`` -> ``11``) instead of erroring, which would
    let a caller's incorrect ``column_types`` mapping corrupt data unnoticed.

    To catch that case, integer-typed columns are read as ``DOUBLE`` first, then cast
    down to the declared integer type. The check for a nonzero fractional part is
    fused into that same cast expression via DuckDB's ``error()`` function, so a bad
    value raises during the same scan that produces the output, rather than requiring
    a separate pass that would re-read the CSV from disk a second time.

    Args:
        conn: Open DuckDB connection to read with.
        csv_path: Path to the CSV file on disk.
        column_types: Mapping of cleaned column name to DuckDB type, as returned by
            a ``duckdb_extract_zipped_csv`` ``column_types`` callable.

    Returns:
        A DuckDB relation with the given column names and types.

    Raises:
        duckdb.InvalidInputException: If an integer-typed column contains a
            fractional value that DuckDB would otherwise silently round.
    """
    integer_cols = {
        col: dtype
        for col, dtype in column_types.items()
        if dtype.upper() in _DUCKDB_INTEGER_TYPES
    }
    if not integer_cols:
        return conn.read_csv(
            str(csv_path), header=True, auto_detect=False, columns=column_types
        )

    read_types = {
        col: ("DOUBLE" if col in integer_cols else dtype)
        for col, dtype in column_types.items()
    }
    relation = conn.read_csv(
        str(csv_path), header=True, auto_detect=False, columns=read_types
    )

    def _narrowing_expr(col: str, dtype: str) -> str:
        # Calling DuckDB's error() from inside the CAST raises during the same
        # scan that produces the output, instead of requiring a separate
        # pre-check pass that would re-read the CSV from disk a second time.
        message = (
            f"{csv_path.name}: column {col!r} was declared as {dtype} but "
            "contains a fractional value that DuckDB's CSV reader would "
            "silently round."
        ).replace("'", "''")
        return (
            f'CAST(CASE WHEN "{col}" IS NOT NULL AND "{col}" != TRUNC("{col}") '
            f"THEN error('{message}') ELSE \"{col}\" END AS {dtype}) "
            f'AS "{col}"'
        )

    projection = ", ".join(
        _narrowing_expr(col, integer_cols[col]) if col in integer_cols else f'"{col}"'
        for col in column_types
    )
    return relation.project(projection)


def duckdb_extract_zipped_csv(
    dataset: str,
    partitions: dict[str, Any],
    pages: Iterable[str],
    datastore,
    zip_path: Path = Path(),
    column_types: Callable[[list[str]], dict[str, str]] | None = None,
) -> Generator[tuple[str, duckdb.DuckDBPyRelation]]:
    """Extract data from zipped CSV page(s) in a data archive.

    A common pattern for raw PUDL data is a set of zipfiles with one zipfile per
    partition, and one or more CSV files within each zipfile. This function provides
    a highly efficient way to extract data from archives that conform to this pattern
    using duckdb. This function is a generator, which will yield a duckdb relation for
    each CSV file within a zipfile, allowing the caller to perform transforms using
    the relation before writing to disk with the ``offload_table`` function.

    ``column_types``, when provided, allows the caller to avoid using DuckDB's CSV
    column type auto-detection entirely in favor of providing an explicit schema. This
    is useful because header/type sniffing is the dominant cost for very wide CSVs. When
    omitted, the function falls back to DuckDB's normal auto-detection.

    Args:
        dataset: Name of dataset (required to get archive from datastore).
        partitions: Partitions of resource to extract data from.
        pages: List of csv files to extract from archive.
        datastore: Instance of PUDL datastore to get raw data.
        zip_path: Base path within zipfile that points to where CSV files are stored.
            If not explicitly set, assume CSV files are at the top level of the
            zipfile.
        column_types: Optional callable that takes the raw header row (as read
            directly from the CSV, before any cleaning) and returns a mapping of
            cleaned column name to DuckDB type.

    Yields:
        A ``(page, relation)`` tuple for each requested page, where ``page`` is the
        CSV filename and ``relation`` is a DuckDB relation over its contents.
    """
    pages = list(pages)
    with (
        duckdb_connect() as conn,
        datastore.get_zipfile_resource(dataset=dataset, **partitions) as zf,
        tempfile.TemporaryDirectory() as tmp_dir,
    ):
        tmp_dir = Path(tmp_dir)
        # Only extract the members we actually need -- some archives (e.g. vcerare's
        # 2024 vintage) bundle other files we never read, like a ~475 MB parquet file
        # and __MACOSX/ junk.
        zf.extractall(tmp_dir, members=[str(zip_path / page) for page in pages])

        for page in pages:
            csv_path = tmp_dir / zip_path / page
            if column_types is None:
                yield page, conn.read_csv(str(csv_path))
            else:
                with csv_path.open(newline="") as f:
                    header_row = next(csv.reader(f))
                yield (
                    page,
                    _read_typed_csv_rejecting_narrowing(
                        conn, csv_path, column_types(header_row)
                    ),
                )


def normalize_year_fragments(
    raw_year: pd.Series,
    min_valid_year: int,
    max_valid_year: int,
    base_century: int = 2000,
) -> pd.Series:
    """Normalize year fragments into 4-digit years using a rolling-century rule.

    This helper accepts a Series of string years that are either 2-digit (e.g. ``"05"``
    or ``"95"``) or 4-digit (e.g. ``"2008"``) and returns integer 4-digit years.

    Two-digit years are interpreted using a rolling-century rule anchored to
    ``base_century``. By default ``base_century=2000``, so this logic is geared toward
    20th/21st century data: two-digit values are first mapped into 2000-2099, and then
    shifted back 100 years when they exceed ``max_valid_year``.

    For example, with ``base_century=2000`` and ``max_valid_year=2026``:

    * ``"05"`` -> ``2005``
    * ``"95"`` -> ``1995``

    Args:
        raw_year: Series of string-like year tokens extracted from raw date text.
        min_valid_year: Lower year bound used to avoid mapping to past years.
        max_valid_year: Upper year bound used to avoid mapping to future years.
        base_century: Century anchor for two-digit years. Must be divisible by 100.
            Defaults to 2000.

    Returns:
        A Series of integer-like 4-digit year values.

    Raises:
        ValueError: If the valid year range is too wide to apply the rolling-century
            logic, or if any resulting year falls outside the valid range.
    """
    if min_valid_year > max_valid_year:
        raise ValueError(
            f"Expected min_valid_year <= max_valid_year, got {min_valid_year=} and {max_valid_year=}."
        )
    if base_century % 100 != 0:
        raise ValueError(
            f"Expected base_century to be divisible by 100, got {base_century=}."
        )
    if max_valid_year - min_valid_year >= 100:
        raise ValueError(
            "For normalization by rolling century to work the valid year range must be less than 100 years."
            f" Got min_valid_year={min_valid_year} and max_valid_year={max_valid_year}."
        )
    raw_year = raw_year.astype("string")
    invalid_shape = ~raw_year.str.fullmatch(r"\d{2}|\d{4}")
    if invalid_shape.any():
        bad = raw_year[invalid_shape].dropna().drop_duplicates().tolist()
        raise ValueError(
            f"Expected only 2- or 4-digit year fragments, found invalid values: {bad}"
        )
    year = pd.to_numeric(raw_year, errors="raise")
    two_digit = raw_year.str.len().eq(2)
    # Start by mapping all 2-digit years into the configured base century.
    year = year.where(~two_digit, base_century + year)
    # If that creates a future year, shift to the prior century.
    year = year.where(~(two_digit & year.gt(max_valid_year)), year - 100)
    if year.lt(min_valid_year).any() or year.gt(max_valid_year).any():
        bad = (
            raw_year[year.lt(min_valid_year) | year.gt(max_valid_year)]
            .dropna()
            .drop_duplicates()
            .tolist()
        )
        raise ValueError(
            f"Year out of expected range ({min_valid_year}-{max_valid_year}) in values: {bad}"
        )
    return year


def _valid_until(changes: pd.DataFrame, series_cols: list[str]) -> pd.Series:
    """Find the date until which each changelog record is valid.

    A record is valid until the next record in the same series begins, so the intervals
    ``[report_date, valid_until_date)`` are half-open. A series' last record has no
    successor, and was still in force when the entity was last reported, so it is valid
    until one month past the entity's last report date (``report_date_max``). Every
    series' last record therefore ends on the same date. The month is fixed, and
    assumes monthly reporting.

    Args:
        changes: One row per kept changelog record, with ``report_date`` and
            ``report_date_max`` columns, sorted by ``report_date`` within each series.
        series_cols: Columns identifying a series (the groups within which records
            succeed one another).

    Returns:
        The ``valid_until_date`` for each row of ``changes``.
    """
    next_report_date = changes.groupby(series_cols, dropna=False)["report_date"].shift(
        -1
    )
    return next_report_date.fillna(changes["report_date_max"] + pd.DateOffset(months=1))


def make_changelog(df_all: pd.DataFrame, id_cols: list[str]) -> pd.DataFrame:
    """Make a changelog table with unique instances of values over time.

    Three nested groupings of the input are used, each identified by its own columns:

    * An *entity* is the thing the data describes, identified by ``id_cols`` (e.g. a
      plant, or a generator).
    * A *series* is one tracked quantity of an entity: the ``id_cols`` plus
      ``column_name``, if present (as in the "tall" forensics tables, where many
      different columns and values share one entity ID). In a wide table with no
      ``column_name``, every column is tracked together, so each entity has a single
      series and a change to any column starts a new record.
    * A *snapshot* is a series as reported on one ``report_date``: the set of distinct
      records reported for it on that date. This is usually just one record, but
      conflicting reports of the same thing can yield several.

    A report date is kept in the changelog if it is the first for its series, or if its
    snapshot differs from the snapshot on the series' *previous* report date. Comparing
    only with the previous date (rather than with every earlier one) means a value that
    changes and later reverts (``OP`` -> ``OA`` -> ``OP``) gets a new record for the
    reversion, so the changelog never claims that an outdated value is still in force.
    Missing values compare as equal to each other.

    Each kept record is valid over the half-open interval ``[report_date,
    valid_until_date)``: ``valid_until_date`` is the first date it is *no longer* in
    force, which is the ``report_date`` of the next kept record in the same series.
    A series' last record has no successor, and was still in force when the entity was
    last reported, so its ``valid_until_date`` is one month past the entity's
    last ``report_date`` (``report_date_max``). The month is fixed, and assumes monthly
    reporting.

    The output is fully sorted, so it doesn't depend on the order of the input rows.

    Args:
        df_all: Records to summarize. Must contain ``report_date`` and the columns in
            ``id_cols``. May contain ``column_name`` and ``record_value``.
        id_cols: Columns identifying an entity, not including ``report_date``, e.g.
            ``["plant_id_eia", "generator_id"]``.

    Returns:
        The records at which a series' snapshot changed, with the entity's last report
        date in ``report_date_max`` and the end of the record's validity in
        ``valid_until_date``.
    """
    series_cols = id_cols + (["column_name"] if "column_name" in df_all else [])
    snapshot_cols = series_cols + ["report_date"]

    # Identical rows within a snapshot carry no information.
    records = df_all.drop_duplicates()

    # Give each distinct combination of values an integer ID (missing values are
    # equal to each other) so that a snapshot can be represented as a set of IDs.
    value_cols = [c for c in records if c not in snapshot_cols]
    records = records.assign(
        _value_id=records.groupby(value_cols, dropna=False, sort=False).ngroup()
    )

    # One row per series and report date, in date order within each series.
    snapshots = (
        records.groupby(snapshot_cols, dropna=False)["_value_id"]
        .agg(frozenset)
        .rename("snapshot")
        .reset_index()
        .assign(
            report_date_max=lambda df: df.groupby(id_cols)["report_date"].transform(
                "max"
            )
        )
    )

    # Keep the first date of each series, and any date whose snapshot differs from the
    # previous date's snapshot in that series (the shift of a first date is NaN).
    previous_snapshot = snapshots.groupby(series_cols, dropna=False)["snapshot"].shift()
    changes = snapshots[snapshots["snapshot"] != previous_snapshot].copy()
    changes["valid_until_date"] = _valid_until(changes, series_cols)

    # Rows sharing a snapshot are ordered by record_value, so output is deterministic.
    sort_cols = snapshot_cols + (["record_value"] if "record_value" in df_all else [])

    return (
        # Bring the full records back for the dates that were kept.
        records.merge(
            changes[snapshot_cols + ["report_date_max", "valid_until_date"]],
            on=snapshot_cols,
        )
        .drop(columns="_value_id")
        .sort_values(
            sort_cols,
            kind="stable",
            # record_value holds values of many types (floats, timestamps, strings,
            # ...) from different columns, which can't be ordered against each other,
            # so sort on their string representation instead.
            key=lambda col: col.astype("string") if col.name == "record_value" else col,
        )
    )


def parse_address(addr: str):
    """Parse a U.S. address into components."""
    try:
        if pd.isna(addr):
            return (addr, None, None, None)
        tagged, addr_type = usaddress.tag(addr)

        parsed: defaultdict[str, str | None] = defaultdict(str)
        for key, val in tagged.items():
            parsed[key] = val.strip() if val else None

        # Concatenate street parts into one column
        # Handle occupancy a special way, as both parts should only get parsed it
        # the first exists.
        occupancy = (
            f"{parsed.get('OccupancyType')} {parsed.get('OccupancyIdentifier')}"
            if pd.notna(parsed.get("OccupancyType"))
            else None
        )

        street_parts = [
            parsed.get("AddressNumber", ""),
            parsed.get("StreetNamePreDirectional", ""),
            parsed.get("StreetName", ""),
            parsed.get("StreetNamePostType", ""),
            parsed.get("StreetNamePostDirectional"),
            parsed.get("OccupancyType", ""),
            occupancy,  # Only add if occupancy type exists
        ]
        street_address = " ".join([p for p in street_parts if pd.notna(p)]).strip()

        return (
            None if street_address == "" else street_address,
            parsed.get("PlaceName", None),
            parsed.get("StateName", None),
            parsed.get("ZipCode", None),
        )
    # usaddress's bundled type stubs omit the RepeatedLabelError exception class.
    except usaddress.RepeatedLabelError:  # type: ignore[missing-attribute]
        logger.warning(f"Could not parse {addr}")
        return (addr, None, None, None)


def listify(x: Any) -> list[Any]:
    """Listify an input that is sometimes a list and sometimes not."""
    return x if isinstance(x, list) else [x]  # noqa: E731


def env_var_is_true(env_var: str) -> bool:
    """Check that environment variable is a 'truthy' value.

    Check will pass if the variable is one of (all values are case insensitive):
    - 'true'
    - '1'
    - 'yes'
    - 'on'
    """
    return os.getenv(env_var, default="false").lower() in ["true", "1", "yes", "on"]
