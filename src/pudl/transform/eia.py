"""Code for transforming EIA data that pertains to more than one EIA Form.

This module helps normalize EIA datasets and infers additional connections
between EIA entities (i.e. utilities, plants, units, generators...). This
includes:

- compiling a master list of plant, utility, boiler, and generator IDs that
  appear in any of the EIA 860 or 923 tables.
- inferring more complete boiler-generator associations.
- differentiating between static and time varying attributes associated with
  the EIA entities, storing the static fields with the entity table, and the
  variable fields in an annual table.

The boiler generator association inference (bga) takes the associations
provided by the EIA 860, and expands on it using several methods which can be
found in [`pudl.transform.eia._boiler_generator_assn`][].
"""

from collections import namedtuple
from collections.abc import Mapping
from functools import partial
from typing import Protocol

import networkx as nx
import numpy as np
import pandas as pd
import timezonefinder
from dagster import (
    AssetIn,
    AssetOut,
    AssetsDefinition,
    Field,
    Output,
    asset,
    multi_asset,
)

import pudl.logging_helpers
from pudl import PUDL_PACKAGE_DATA_PATH
from pudl.helpers import (
    add_fips_ids,
    clean_eia_counties,
    convert_cols_dtypes,
    make_changelog,
    sum_na,
)
from pudl.metadata.classes import PUDL_PACKAGE
from pudl.metadata.dtypes import apply_pudl_dtypes, get_pudl_dtypes
from pudl.metadata.enums import APPROXIMATE_TIMEZONES
from pudl.metadata.resources import ENTITIES, EiaEntity, HarvestableEntity
from pudl.settings import EiaDataConfig

logger = pudl.logging_helpers.get_logger(__name__)
HARVESTABLE_ASSETS = (
    "_core_eia860__boiler_cooling",
    "_core_eia860__boiler_emissions_control_equipment_assn",
    "_core_eia923__boiler_fuel",
    "_core_eia860__boiler_generator_assn",
    "_core_eia860__boiler_stack_flue",
    "_core_eia860__boilers",
    "_core_eia923__coalmine",
    "_core_eia860__emissions_control_equipment",
    "_core_eia923__energy_storage",
    "_core_eia923__fuel_receipts_costs",
    "_core_eia923__generation",
    "_core_eia923__generation_fuel",
    "_core_eia923__generation_fuel_nuclear",
    "_core_eia860__generators",
    "_core_eia860__generators_energy_storage",
    "_core_eia860__generators_wind",
    "_core_eia860__generators_solar",
    "_core_eia860__generators_multifuel",
    "_core_eia860__ownership",
    "_core_eia860__plants",
    "_core_eia860__utilities",
)


EIA_FIPS_COUNTY_FIXES: pd.DataFrame = pd.DataFrame(
    [
        ("AK", "Akiachak", "Bethel Census Area"),
        ("AK", "Aleutian Islands", "Aleutians East"),
        ("AK", "Aleutians Ea", "Aleutians East"),
        ("AK", "Aleutians East Boro", "Aleutians East Borough"),
        ("AK", "Aleutians We", "Aleutians West Census Area"),
        ("AK", "Aleutians West (unorganized)", "Aleutians West Census Area"),
        ("AK", "Angoon", "Hoonah-Angoon"),
        ("AK", "Borough, Kodiak Island", "Kodiak Island Borough"),
        ("AK", "Chilkat Vall", "Hoonah-Angoon Census Area"),
        ("AK", "Chilkat Valley", "Hoonah-Angoon Census Area"),
        ("AK", "Chuathbaluk", "Bethel Census Area"),
        ("AK", "Copper Basin", "Valdez-Cordova Census Area"),
        ("AK", "Cordova", "Valdez-Cordova"),
        ("AK", "Crooked Creek", "Bethel Census Area"),
        ("AK", "Delta - No County", "Southeast Fairbanks Census Area"),
        ("AK", "Elfin Cove", "Hoonah-Angoon Census Area"),
        ("AK", "FRBS North Star", "Fairbanks North Star Borough"),
        ("AK", "Galena", "Yukon-Koyukuk Census Area"),
        ("AK", "Hoonah", "Hoonah-Angoon"),
        ("AK", "Kake", "Prince of Wales-Hyder Census Area"),
        ("AK", "Kasaan", "Prince of Wales-Hyder Census Area"),
        ("AK", "Kenai Penins", "Kenai Peninsula"),
        ("AK", "Ketchikan Ga", "Ketchikan Gateway Borough"),
        ("AK", "Ketchikan Gateway Bo", "Ketchikan Gateway Borough"),
        ("AK", "Klukwan", "Hoonah-Angoon Census Area"),
        ("AK", "Kodiak Isla", "Kodiak Island Borough"),
        ("AK", "Kodiak Islan", "Kodiak Island"),
        ("AK", "Kodiak Island Boroug", "Kodiak Island Borough"),
        ("AK", "Kuskokwim Bay", "Bethel Census Area"),
        ("AK", "Kwigillingok", "Bethel Census Area"),
        ("AK", "LARSEN BAY", "Kodiak Island Borough"),
        ("AK", "Lake & Peninsula Bor", "Lake and Peninsula Borough"),
        ("AK", "Lake & Peninsula Borough", "Lake and Peninsula"),
        ("AK", "Lake and Pen", "Lake and Peninsula"),
        ("AK", "Larsen Bay", "Kodiak Island Borough"),
        ("AK", "Matanuska Su", "Matanuska-Susitna Borough"),
        ("AK", "Matanuska Susitna", "Matanuska-Susitna"),
        ("AK", "Matanuska Susitna Borough", "Matanuska-Susitna"),
        ("AK", "NW Arctic Borough", "Northwest Arctic"),
        ("AK", "Nenana", "Yukon-Koyukuk Census Area"),
        ("AK", "Nenana - No County", "Yukon-Koyukuk Census Area"),
        ("AK", "Nenena - No County", "Yukon-Koyukuk Census Area"),
        ("AK", "Northwest Ar", "Northwest Arctic Borough"),
        ("AK", "Northwest Arctic Bor", "Northwest Arctic Borough"),
        ("AK", "Notin", "Hoonah-Angoon Census Area"),
        ("AK", "Prince Wales", "Prince of Wales-Hyder"),
        ("AK", "Prince of Wa", "Prince of Wales-Hyder Census Area"),
        ("AK", "Prince of Wale", "Prince of Wales-Hyder"),
        ("AK", "Prince of Wales", "Prince of Wales-Hyder Census Area"),
        ("AK", "Prince Of Wales", "Prince of Wales-Hyder Census Area"),
        ("AK", "Prince of Wales Ketchikan", "Prince of Wales-Hyder"),
        (
            "AK",
            "Prince of Wales-Outer Ketchika",
            "Prince of Wales-Hyder Census Area",
        ),
        ("AK", "Red Devil", "Bethel Census Area"),
        ("AK", "Skagway Hoonah Angoon", "Hoonah-Angoon"),
        ("AK", "Skagway Yaku", "Skagway"),
        ("AK", "Skagway-Hoonah-Angoon", "Hoonah-Angoon Census Area"),
        ("AK", "Skagway-Yakutat", "Skagway"),
        ("AK", "Sleetmute", "Bethel Census Area"),
        ("AK", "Southeast Fa", "Southeast Fairbanks Census Area"),
        ("AK", "Stony River", "Bethel Census Area"),
        ("AK", "Tanana", "Yukon-Koyukuk Census Area"),
        ("AK", "Tenakee Springs", "Hoonah-Angoon Census Area"),
        ("AK", "Valdez Cordo", "Valdez-Cordova"),
        ("AK", "Valdez Cordova", "Valdez-Cordova"),
        ("AK", "Wrangell Pet", "Wrangell"),
        ("AK", "Wrangell Petersburg", "Wrangell"),
        ("AK", "Wrangell-Petersburg", "Petersburg Census Area"),
        ("AK", "Yukon Koyuku", "Yukon-Koyukuk"),
        ("AK", "Yukon Koyukuk", "Yukon-Koyukuk"),
        ("AK", "Yukon-Koyuku", "Yukon-Koyukuk"),
        ("AL", "De Kalb", "DeKalb"),
        ("AR", "Hot Springs", "Hot Spring County"),
        ("AR", "Saint Franci", "St. Francis"),
        ("AZ", "Maricopa (see footnote)", "Maricopa"),
        ("AZ", "Nogales", "Santa Cruz"),
        ("CA", "San Bernadino", "San Bernardino"),
        ("CA", "San Bernardi", "San Bernardino"),
        ("CA", "San Francisc", "San Francisco County"),
        ("CA", "San Luis Obi", "San Luis Obispo County"),
        ("CA", "Santa Barbar", "Santa Barbara County"),
        ("CT", "Shelton", "Fairfield"),
        ("DC", "District of", "District of Columbia"),
        ("FL", "Dade", "Miami-Dade"),
        ("FL", "De Soto", "DeSoto"),
        ("FL", "Miami Dade", "Miami-Dade"),
        ("FL", "St. Loucie", "St. Lucie"),
        ("FL", "St. Lucic", "St. Lucie"),
        ("GA", "Chattahooche", "Chattahoochee"),
        ("GA", "De Kalb", "DeKalb"),
        ("GA", "Glasscock", "Glascock County"),
        ("GA", "Hillsborough", "Hart"),
        ("IA", "Hardin -remove", "Hardin County"),
        ("IA", "Harris", "Harrison"),
        ("IA", "Humbolt", "Humboldt"),
        ("IA", "Kossuh", "Kossuth"),
        ("IA", "Louisa-remove", "Louisa County"),
        ("IA", "Lousia", "Louisa"),
        ("IA", "O Brien", "O'Brien"),
        ("IA", "Pottawattami", "Pottawattamie"),
        ("IA", "Poweshick", "Poweshiek"),
        ("IA", "Union-remove", "Union County"),
        ("ID", "Marshall", "Custer County"),
        ("IL", "Burke", "Christian"),
        ("IL", "Carol", "DuPage County"),
        ("IL", "De Kalb", "DeKalb County"),
        ("IL", "DeWitt", "De Witt"),
        ("IL", "Dewitt", "De Witt"),
        ("IL", "Du Page", "DuPage"),
        ("IL", "Green", "Greene"),
        ("IL", "JoDavies", "Jo Daviess"),
        ("IL", "La Salle", "LaSalle"),
        ("IL", "McCoupin", "Macoupin"),
        ("IL", "Kankakii", "Kankakee"),  # 860 only
        ("IN", "De Kalb", "DeKalb County"),
        ("IN", "De Kalb County", "DeKalb County"),
        ("IN", "La Porte", "LaPorte"),
        ("IN", "Putman", "Putnam"),
        ("IN", "Pyke", "Pike"),
        ("IN", "Sulliva", "Sullivan"),
        ("KS", "Leaveworth", "Leavenworth"),
        ("KY", "Hawkins", "Hopkins County"),
        ("KY", "LAURE", "Larue County"),
        ("KY", "Spenser", "Spencer"),
        ("KY", "Sullivan", "Union County"),
        ("KY", "West Mccraken", "Mccracken"),  # 860 only
        ("KY", "WOLE", "Wolfe County"),
        ("LA", "Burke", "Iberia"),
        ("LA", "Bolivar", "Tangipahoa"),
        ("LA", "DeSoto", "De Soto"),
        ("LA", "East Baton R", "East Baton Rouge Parish"),
        ("LA", "East Felicia", "East Feliciana Parish"),
        ("LA", "Jefferson Da", "Jefferson Davis"),
        ("LA", "Morehouse Pa", "Morehouse Parish"),
        ("LA", "Pointe Coupe", "Pointe Coupee"),
        ("LA", "Saint Helina", "St. Helena Parish"),
        ("LA", "Saint Tamman", "St. Tammany Parish"),
        ("LA", "West Baton R", "West Baton Rouge"),
        ("LA", "West Feleciana", "West Feliciana"),
        ("LA", "West Felicia", "West Feliciana Parish"),
        ("MA", "North Essex", "Essex"),
        ("MD", "Baltimore Ci", "Baltimore City"),
        ("MD", "Balto. City", "Baltimore City"),
        ("MD", "Prince Georg", "Prince George's County"),
        ("MD", "Prince Geroges", "Prince George's County"),  # 860 only
        ("MD", "Worchester", "Worcester"),
        ("MI", "Antim", "Antrim"),
        ("MI", "Graitiot", "Gratiot County"),
        ("MI", "Grand Traver", "Grand Traverse"),
        ("MI", "Missauke", "Missaukee County"),
        ("MN", "Fairbault", "Faribault"),
        ("MN", "La Qui Parle", "Lac qui Parle County"),
        ("MN", "Lac Qui Parl", "Lac Qui Parle"),
        ("MN", "Lake of The", "Lake of the Woods"),
        ("MN", "Olmstead", "Olmsted County"),
        ("MN", "Ottertail", "Otter Tail"),
        ("MN", "Yellow Medic", "Yellow Medicine"),
        ("MO", "Cape Girarde", "Cape Girardeau"),
        ("MO", "De Kalb", "DeKalb"),
        ("MO", "Paris", "Monroe County"),
        ("MO", "Saint Charle", "St. Charles County"),
        ("MO", "Saint Franco", "St. Francois County"),
        ("MO", "Sainte Genev", "Ste. Genevieve County"),
        ("MS", "Clark", "Clarke"),
        ("MS", "De Soto", "DeSoto"),
        ("MS", "Henderson", "Harrison"),
        ("MS", "Homoshitto", "Amite"),
        ("MS", "Jefferson Da", "Jefferson Davis"),
        ("MT", "Anaconda-Dee", "Deer Lodge"),
        ("MT", "Butte-Silver", "Silver Bow"),
        ("MT", "Golden Valle", "Golden Valley"),
        ("MT", "Lewis and Cl", "Lewis and Clark"),
        ("NC", "Cherokee (NP&L)", "Cherokee County"),
        ("NC", "Clay (NP&L)", "Clay County"),
        ("NC", "Gilford", "Guilford"),
        ("NC", "Graham (NP&L)", "Graham County"),
        ("NC", "Hartford", "Hertford"),
        ("NC", "Jackson (NP&L)", "Jackson County"),
        ("NC", "Macon (NP&L)", "Macon County"),
        ("NC", "North Hampton", "Northampton"),
        ("NC", "Stanley", "Stanly County"),
        ("NC", "Swain (NP&L)", "Swain County"),
        ("ND", "Golden Valle", "Golden Valley County"),
        ("ND", "La Moure", "LaMoure"),
        ("ND", "Remsey", "Ramsey County"),
        ("NH", "Hillsboro", "Hillsborough County"),
        ("NH", "New Hampshire", "Coos"),
        ("NH", "Plaquemines", "Coos"),
        ("NV", "Carson City city", "Carson City"),
        ("NY", "Saint Lawren", "St. Lawrence County"),
        ("NY", "Westcherster", "Westchester"),
        ("NY", "West Chester", "Westchester"),
        ("OH", "Cochocton", "Coshocton County"),
        ("OH", "Columbian", "Columbiana County"),
        ("OH", "Tuscarawa", "Tuscarawas County"),
        ("OK", "Cimmaron", "Cimarron"),
        ("OK", "MuCurtain", "McCurtain County"),
        ("OR", "Unioin", "Union"),
        ("PA", "Northumberla", "Northumberland"),
        ("PR", "Aquadilla", "Aguadilla"),
        ("PR", "Cupey", "San Juan"),
        ("PR", "Sabana Grand", "Sabana Grande"),
        ("PR", "San Sebastia", "San Sebastian"),
        ("PR", "Trujillo Alt", "Trujillo Alto"),
        ("RI", "Portsmouth", "Newport"),
        ("SD", "Pierce", "Hughes County"),
        ("SD", "Valley Springs", "Minnehaha County"),
        ("TN", "Davison", "Davidson"),
        ("TX", "Collingswort", "Collingsworth"),
        ("TX", "De Witt", "DeWitt"),
        ("TX", "Hayes", "Hays"),
        ("TX", "San Augustin", "San Augustine"),
        ("TX", "LaSalle", "La Salle"),
        ("VA", "Albermarle", "Albemarle County"),
        ("VA", "Alexandria C", "Alexandria City"),
        ("VA", "Charlottesvi", "Charlottesville City"),
        ("VA", "Chesapeake C", "Chesapeake City"),
        ("VA", "City of Manassas", "Manassas City"),
        ("VA", "City of Suff", "Suffolk City"),
        ("VA", "City of Suffolk", "Suffolk city"),
        ("VA", "Clifton Forg", "Alleghany"),
        ("VA", "Clifton Forge", "Alleghany"),
        ("VA", "Colonial Hei", "Colonial Heights City"),
        ("VA", "Covington Ci", "Covington City"),
        ("VA", "Fredericksbu", "Fredericksburg City"),
        ("VA", "Hopewell Cit", "Hopewell City"),
        ("VA", "Isle of Wigh", "Isle of Wight"),
        ("VA", "King and Que", "King and Queen"),
        ("VA", "Lexington Ci", "Lexington City"),
        ("VA", "Manasas Park", "Manassas Park city"),
        ("VA", "Manassas Cit", "Manassas City"),
        ("VA", "Manassas Par", "Manassas Park City"),
        ("VA", "Northumberla", "Northumberland"),
        ("VA", "Petersburg C", "Petersburg City"),
        ("VA", "Poquoson Cit", "Poquoson City"),
        ("VA", "Portsmouth C", "Portsmouth City"),
        ("VA", "Prince Edwar", "Prince Edward"),
        ("VA", "Prince Georg", "Prince George"),
        ("VA", "Prince Willi", "Prince William"),
        ("VA", "Richmond Cit", "Richmond City"),
        ("VA", "Staunton Cit", "Staunton City"),
        ("VA", "Virginia", "Virginia Beach city"),
        ("VA", "Virginia Bea", "Virginia Beach City"),
        ("VA", "Waynesboro C", "Waynesboro City"),
        ("VA", "Winchester C", "Winchester City"),
        ("WA", "Wahkiakurn", "Wahkiakum"),
        ("WV", "Greenbriar", "Greenbrier County"),
    ],
    columns=["state", "eia_county", "fips_county"],
)
"""Table of fixes to county names to make them more aligned with census names.

This set of fixes was developed for EIA-861 for
[`core_eia861__yearly_service_territory`][] and was expanded (slightly) to cover
the remaining non-conforming EIA-860 and EIA-923 county names.
"""


def find_timezone(
    *,
    lng: float,
    lat: float,
    state: str | None = None,
    strict: bool = True,
    tz_finder: timezonefinder.TimezoneFinder,
) -> str | None:
    """Find the timezone associated with the a specified input location.

    Note that this function requires named arguments. The names are lng, lat,
    and state.  lng and lat must be provided, but they may be NA. state isn't
    required, and isn't used unless lng/lat are NA or timezonefinder can't find
    a corresponding timezone.

    Timezones based on states are imprecise, so it's far better to use lng/lat
    if possible. If `strict` is True, state will not be used.
    More on state-to-timezone conversion here:
    https://en.wikipedia.org/wiki/List_of_time_offsets_by_U.S._state_and_territory

    Args:
        lng (int or float in [-180,180]): Longitude, in decimal degrees
        lat (int or float in [-90, 90]): Latitude, in decimal degrees
        state (str): Abbreviation for US state or Canadian province
        strict (bool): Raise an error if no timezone is found?
        tz_finder: A `timezonefinder.TimezoneFinder` instance. Required, since
            constructing one is expensive and callers should reuse a single instance.

    Returns:
        str: The timezone (as an IANA string) for that location.

    Todo:
        Update docstring.
    """
    try:
        tz = tz_finder.timezone_at(lng=lng, lat=lat)
    # Invalid coordinates (NaN, out of range) raise ValueError or OverflowError, and
    # missing values (None, pd.NA) raise TypeError.
    except (OverflowError, ValueError, TypeError) as err:
        # If we're being strict, only use lng/lat, not state
        if strict:
            raise ValueError(
                f"Can't find timezone for: lng={lng}, lat={lat}, state={state}"
            ) from err
        tz = APPROXIMATE_TIMEZONES.get(state, None)
    return tz


def occurrence_consistency(
    entity_idx: list[str],
    compiled_df: pd.DataFrame,
    col: str,
    cols_to_consit: list[str],
    strictness: float = 0.7,
) -> pd.DataFrame:
    """Find the occurrence of entities & the consistency of records.

    We need to determine how consistent a reported value is in the records
    across all of the years or tables that the value is being reported, so we
    want to compile two key numbers: the number of occurrences of the entity and
    the number of occurrences of each reported record for each entity. With that
    information we can determine if the reported records are strict enough.

    Args:
        entity_idx: a list of the id(s) for the entity. Ex: for a plant
            entity, the entity_idx is ['plant_id_eia']. For a generator entity,
            the entity_idx is ['plant_id_eia', 'generator_id'].
        compiled_df: a dataframe with every instance of the
            column we are trying to harvest.
        col: the column name of the column we are trying to harvest.
        cols_to_consit: a list of the columns to determine consistency.
            This either the [entity_id] or the [entity_id, 'report_date'],
            depending on whether the entity is static or annual.
        strictness: How consistent do you want the column records to
            be? The default setting is .7 (so 70% of the records need to be
            consistent in order to accept harvesting the record).

    Returns:
        A transformed version of compiled_df with NaNs removed and with new columns with
        information about the consistency of the reported values.
    """
    # select only the columns you want and drop the NaNs
    # we want to drop the NaNs because
    col_df = compiled_df[entity_idx + ["report_date", col]]
    if get_pudl_dtypes(field_namespace="eia")[col] == "string":
        nan_str_mask = (col_df[col] == "nan").fillna(False)
        col_df.loc[nan_str_mask, col] = pd.NA
    col_df = col_df.dropna()

    if len(col_df) == 0:
        col_df["is_candidate"] = pd.NA
        col_df["consistent_rate"] = pd.NA
        col_df["entity_occurrences"] = pd.NA
        return col_df
    # determine how many times each entity occurs in col_df
    occur = (
        col_df.assign(entity_occurrences=1)
        .groupby(by=cols_to_consit, observed=True)[["entity_occurrences"]]
        .count()
        .reset_index()
    )

    # add the occurrences into the main dataframe
    col_df = col_df.merge(occur, on=cols_to_consit)

    # determine how many instances of each of the records in col exist
    consist_df = (
        col_df.assign(record_occurrences=1)
        .groupby(by=cols_to_consit + [col], observed=True)[["record_occurrences"]]
        .count()
        .reset_index()
    )
    # now in col_df we have # of times an entity occurred across the tables
    # and we are going to merge in the # of times each value occurred for each
    # entity record. When we merge the consistency in with the occurrences, we
    # can determine if the records are more than 70% consistent across the
    # occurrences of the entities.
    col_df = col_df.merge(consist_df, how="outer")
    # change all of the fully consistent records to True
    col_df["consistent_rate"] = (
        col_df["record_occurrences"] / col_df["entity_occurrences"]
    )
    col_df["is_candidate"] = col_df["consistent_rate"] > strictness
    # Sort by col as a tiebreaker: values exactly tied on consistent_rate
    # (e.g. a column harvested with strictness=0, where every distinct value
    # is a candidate) would otherwise resolve to whichever value happens to
    # come first in compiled_df, which isn't guaranteed to be stable across
    # pandas/numpy versions or upstream row order.
    col_df = col_df.sort_values(["consistent_rate", col], ascending=[False, True])
    return col_df


def _lat_long(
    dirty_df: pd.DataFrame,
    clean_df: pd.DataFrame,
    entity_id_df: pd.DataFrame,
    entity_idx: list[str],
    col: str,
    cols_to_consit: list[str],
    round_to: int = 2,
) -> pd.DataFrame:
    """Harvests more complete lat/long in special cases.

    For all of the entities were there is not a consistent enough reported record for
    latitude and longitude, this function reduces the precision of the reported lat/long
    by rounding down the reported records in order to get more complete set of
    consistent records.

    Args:
        dirty_df: dataframe with entity records having inconsistently reported lat/long.
        clean_df: dataframe with entity records having consistently reported lat/long.
        entity_id_df: a dataframe with a complete set of possible entity ids.
        entity_idx: a list of the id(s) for the entity. Ex: for a plant entity, the
            entity_idx is ['plant_id_eia']. For a generator entity, the entity_idx is
            ['plant_id_eia', 'generator_id'].
        col: the column name of the column we are trying to harvest.
        cols_to_consit: a list of the columns to determine consistency. This either the
            [entity_id] or the [entity_id, 'report_date'], depending on whether the
            entity is static or annual.
        round_to: The number of decimal places we want to preserve while rounding down.

    Returns:
        DataFrame with all of the entity ids. Some will have harvested records from the
        clean_df. Some will have harvested records that were found after rounding. Some
        will have NaNs if no consistently reported records were found.
    """
    # grab the dirty plant records, round and get a new consistency
    ll_df = dirty_df.round(decimals={col: round_to})
    logger.debug(f"Dirty {col} records: {len(ll_df)}")
    ll_df["table"] = "special_case"
    ll_df = occurrence_consistency(entity_idx, ll_df, col, cols_to_consit)
    # grab the clean plants
    ll_clean_df = clean_df.dropna()
    # find the new clean plant records by selecting the True consistent records
    ll_df = ll_df[ll_df["is_candidate"]].drop_duplicates(subset=entity_idx)
    logger.debug(f"Clean {col} records: {len(ll_df)}")
    # add the newly cleaned records
    ll_clean_df = pd.concat([ll_clean_df, ll_df])
    # merge onto the plants df w/ all plant ids
    ll_clean_df = entity_id_df.merge(ll_clean_df, how="outer")
    return ll_clean_df


def _last_operating_date(
    dirty_df: pd.DataFrame,
    clean_df: pd.DataFrame,
    entity_id_df: pd.DataFrame,
    entity_idx: list[str],
    col: str,
    cols_to_consit: list[str],
) -> pd.DataFrame:
    """When there's no consistent generator operating date, take the last reported one.

    For all of the entities where there is not a consistent enough reported
    operating date, this function keeps the most recently reported date.

    Args:
        dirty_df: a dataframe with entity records that have inconsistently reported
            operating dates.
        clean_df: a dataframe with entity records that have consistently reported
            operating dates.
        entity_id_df: a dataframe with a complete set of possible entity ids
        entity_idx: a list of the id(s) for the entity. Ex: for a plant entity, the
            entity_idx is ['plant_id_eia']. For a generator entity, the entity_idx is
            ['plant_id_eia', 'generator_id'].
        col: the column name of the column we are trying to harvest.
        cols_to_consit: a list of the columns to determine consistency.  This either the
            [entity_id] or the [entity_id, 'report_date'], depending on whether the
            entity is static or annual.

    Returns:
        A dataframe with all of the entity ids. Some will have harvested records from
        the clean_df. Some will have NA values if no consistently reported records were
        found.
    """
    # take the last reported date for each unharvested generator.
    grouped = (
        dirty_df.sort_values("report_date").groupby(by=entity_idx)[col].agg(["last"])
    )

    logger.info(
        f"Taking the last generator operating date reported for {len(grouped)} generators."
    )
    op_df = dirty_df.merge(grouped, on=entity_idx)

    op_df["last"] = op_df["last"].fillna(
        op_df[col]
    )  # If no value reported in last time slot, keep original.
    op_df = op_df.drop(columns=col).rename(columns={"last": col})

    # Group all records within the same rounded time period and assign them the max
    # value within that time period.
    op_df["table"] = "special_case"
    op_df = occurrence_consistency(entity_idx, op_df, col, cols_to_consit)
    # grab the clean plants
    op_clean_df = clean_df.dropna()
    # find the new clean plant records by selecting the True consistent records
    op_df = op_df[op_df["is_candidate"]].drop_duplicates(subset=entity_idx)
    logger.info(f"Rescued dates for {col} records: {len(op_df)}")
    logger.info(
        f"Rescued last {col} for the following units ({entity_idx}): "
        f"{
            sorted(
                op_df[entity_idx].apply(
                    lambda row: '_'.join(row.to_numpy().astype(str)), axis=1
                )
            )
        }"
    )
    # add the newly cleaned records
    op_clean_df = pd.concat([op_clean_df, op_df])
    # assert all generator operating dates are not null
    assert op_clean_df.generator_operating_date.notnull().all()
    # merge onto the plants df w/ all plant ids
    op_clean_df = entity_id_df.merge(op_clean_df, how="outer")
    return op_clean_df


def _add_timezone(plants_entity: pd.DataFrame) -> pd.DataFrame:
    """Add plant IANA timezone based on lat/lon or state if lat/lon is unavailable.

    Args:
        plants_entity: Plant entity table, including columns named "latitude",
            "longitude", and optionally "state"

    Returns:
        A DataFrame containing the same table, with a "timezone" column added.
        Timezone may be missing if lat / lon is missing or invalid.
    """
    # Takes 300ms. Used to be at module level so we wouldn't have to initialize every time, but that makes import time slow.
    tz_finder = timezonefinder.TimezoneFinder()

    plants_entity["timezone"] = plants_entity.apply(
        lambda row: find_timezone(
            lng=row["longitude"],
            lat=row["latitude"],
            state=row["state"],
            strict=False,
            tz_finder=tz_finder,
        ),
        axis=1,
    )
    return plants_entity


def _add_additional_epacems_plants(plants_entity: pd.DataFrame) -> pd.DataFrame:
    """Adds the info for plants that have IDs in the CEMS data but not EIA data.

    The columns loaded are plant_id_eia, plant_name, state, latitude, and
    longitude. Note that a side effect will be resetting the index on
    plants_entity, if onecexists. If that's a problem, modify the code below.

    Note that some of these plants disappear from the CEMS before the
    earliest EIA data PUDL processes, so if PUDL eventually ingests older
    data, these may be redundant.

    The set of additional plants is every plant that appears in the hourly CEMS
    data (1995-2017) that never appears in the EIA 923 or 860 data (2009-2017
    for EIA 923, 2011-2017 for EIA 860).

    Args:
        plants_entity: The plant entity table to which we will append additional plants.

    Returns:
        The same plants_entity table, with the addition of some missing EPA CEMS plants.
    """
    # Add the plant IDs that are missing and update the values for the others
    # The data we're reading is a CSV in pudl/metadata/
    # SQL would call this whole process an upsert
    # See also: https://github.com/pandas-dev/pandas/issues/22812
    cems_df = pd.read_csv(
        PUDL_PACKAGE_DATA_PATH / "epacems" / "additional_epacems_plants.csv",
        index_col=["plant_id_eia"],
        usecols=[
            "plant_id_eia",
            "plant_name_eia",
            "state",
            "latitude",
            "longitude",
        ],
    )
    plants_entity = plants_entity.set_index("plant_id_eia")
    cems_unmatched = cems_df.loc[~cems_df.index.isin(plants_entity.index)]
    # update will replace columns and index values that add rows or affect
    # non-matching columns. It also requires an index, so we set and reset the
    # index as necessary. Also, it only works in-place, so we can't chain.
    plants_entity.update(cems_df, overwrite=True)
    return pd.concat([plants_entity, cems_unmatched]).reset_index()


def _compile_all_entity_records(
    entity: HarvestableEntity, clean_dfs: dict[str, pd.DataFrame]
) -> pd.DataFrame:
    """Compile all of the entity records from each table they appear in.

    Comb through each of the dataframes in clean_dfs to pull out every instance of the
    entity id.
    """
    # we know these columns must be in the dfs
    id_cols = ENTITIES[entity]["id_cols"]
    static_cols = ENTITIES[entity]["static_cols"]
    annual_cols = ENTITIES[entity]["annual_cols"]
    # A dictionary of columns representing additional data to be harvested,
    # whose names should map to an ID, static, or annual column name.
    mapped_schemas = ENTITIES[entity].get("mapped_schemas")
    base_cols = id_cols + ["report_date"]

    # empty list for dfs to be added to for each table below
    dfs = []
    # for each df in the dict of transformed dfs
    for table_name, transformed_df in clean_dfs.items():
        # inside of main() we are going to be adding items into
        # clean_dfs with the name 'annual'. We don't want to harvest
        # from our newly harvested tables.
        # if the df contains the desired columns the grab those columns
        if set(base_cols).issubset(transformed_df.columns):
            logger.debug(f"        {table_name}...")
            df = transformed_df
            # we know these columns must be in the dfs
            cols = []
            # check whether the columns are in the specific table
            for column in static_cols + annual_cols:
                if column in df.columns:
                    cols.append(column)
            df = df[(base_cols + cols)]
            df = df.dropna(subset=id_cols)
            # add a column with the table name so we know its origin
            df["table"] = table_name
            dfs.append(df)
        # check if there are columns that should be renamed and harvested
        # as an additional table
        # for map_col_dict in mapped_schemas: iterate through map_cols_dict
        if mapped_schemas:
            for i, map_cols_dict in enumerate(mapped_schemas):
                base_cols_to_add = set(base_cols) - set(map_cols_dict.values())
                if base_cols_to_add.union(set(map_cols_dict.keys())).issubset(
                    transformed_df.columns
                ):
                    mapped_df = transformed_df[
                        list(base_cols_to_add) + list(map_cols_dict.keys())
                    ]
                    mapped_df = mapped_df.rename(columns=map_cols_dict)
                    mapped_df = mapped_df.dropna(subset=id_cols)
                    mapped_df["table"] = table_name + f"_mapped_{i}"
                    dfs.append(mapped_df)

    # add those records to the compilation
    compiled_df = pd.concat(dfs, axis=0, ignore_index=True, sort=True)
    # strip the month and day from the date so we can have annual records
    # pandas-stubs types the .dt accessor result as Properties, which lacks .year
    compiled_df["report_date"] = compiled_df["report_date"].dt.year  # type: ignore[missing-attribute]
    # convert the year back into a date_time object
    year = compiled_df["report_date"]
    compiled_df["report_date"] = pd.to_datetime({"year": year, "month": 1, "day": 1})

    logger.debug("    Casting harvested IDs to correct data types")
    # most columns become objects (ack!), so assign types
    compiled_df = apply_pudl_dtypes(compiled_df, field_namespace="eia")
    return compiled_df


def _manage_strictness(col: str, special_case_strictness: Mapping[str, float]) -> float:
    """Manage the strictness level for each column.

    Args:
        col: name of column
        special_case_strictness: dictionary of column names (keys) and strictness
            values. The default strictness for harvesting consistent records is
            0.7. If any column you want to have a different consistency requirement,
            add it into this special case dictionary.
    """
    strictness_default = 0.7
    return special_case_strictness.get(col, strictness_default)


class SpecialCaseHarvester(Protocol):
    """The call signature of a function that harvests an entity column specially.

    Any extra, per-column harvester-specific arguments should be bound in the
    [`SPECIAL_CASE_HARVESTERS`][pudl.transform.eia.SPECIAL_CASE_HARVESTERS] dispatch
    mapping using [`functools.partial`][].
    """

    def __call__(
        self,
        dirty_df: pd.DataFrame,
        clean_df: pd.DataFrame,
        entity_id_df: pd.DataFrame,
        entity_idx: list[str],
        col: str,
        cols_to_consit: list[str],
    ) -> pd.DataFrame:
        """Return `entity_id_df` with harvested values for `col`."""
        ...


SPECIAL_CASE_HARVESTERS: dict[str, SpecialCaseHarvester] = {
    "latitude": partial(_lat_long, round_to=1),
    "longitude": partial(_lat_long, round_to=1),
    "generator_operating_date": _last_operating_date,
}
"""Columns that get special harvesting treatment, and the function that does it."""


def harvest_entity_tables(  # noqa: C901
    entity: HarvestableEntity,
    clean_dfs: dict[str, pd.DataFrame],
    special_case_strictness: Mapping[str, float] = {},
    debug: bool = False,
) -> tuple:
    """Compile consistent records for various entities.

    For each entity (plants, generators, boilers, utilities), this function
    finds all the harvestable columns from any table that they show up
    in. It then determines how consistent the records are and keeps the values
    that are mostly consistent. It compiles those consistent records into
    one normalized table.

    There are a few things to note here. First being that we are not expecting
    the outcome here to be perfect! We choose to pull the most consistent
    record as reported across all the EIA tables and years, but we also
    required a "strictness" level of 70% (this is currently a hard coded
    argument for [`occurrence_consistency`][pudl.transform.eia.occurrence_consistency]).
    That means at least 70% of the records must be the same for us to use that value. So
    if values for an entity haven't been reported 70% consistently, then it will show up
    as a null value. We built in the ability to add special cases for columns where we
    want to apply a different method to, but the only ones we added was for latitude and
    longitude because they are by far the dirtiest.

    We have determined which columns should be considered "static" or "annual".
    These can be found in constants in the `entities` dictionary. Static means
    That is should not change over time. Annual means there is annual
    variability. This distinction was made in part by testing the consistency
    and in part by an understanding of how the entities and columns relate in
    the real world.

    Args:
        entity: An [`EiaEntity`][pudl.metadata.resources.EiaEntity] (plants, generators,
            boilers, or utilities) or [`RusEntity`][pudl.metadata.resources.RusEntity].
        clean_dfs: A dictionary of table names (keys) and clean dfs (values).
        special_case_strictness: dictionary of column names (keys) and strictness
            values. The default strictness for harvesting consistent records is
            0.7. If any column you want to have a different consistency requirement,
            add it into this special case dictionary.
        debug: if True, log when columns are inconsistent, but don't raise an error.

    Returns:
        entity_df (the harvested entity table), annual_df (the annual entity table),
        col_dfs (a dictionary of dataframes, one per harvested column, with information)
        about their consistency and the values which were harvested)

    Raises:
        AssertionError: If the consistency of any record value is <90% (when
            debug=False)

    Todo:
        * Return to role of debug.
        * Determine what to do with null records
        * Determine how to treat mostly static records
    """
    # we know these columns must be in the dfs
    id_cols = ENTITIES[entity]["id_cols"]
    static_cols = ENTITIES[entity]["static_cols"]
    annual_cols = ENTITIES[entity]["annual_cols"]

    logger.debug("    compiling plants for entity tables from:")

    compiled_df = _compile_all_entity_records(entity, clean_dfs)

    # compile annual ids
    annual_id_df = compiled_df[["report_date"] + id_cols].drop_duplicates()
    annual_id_df = annual_id_df.sort_values(["report_date"] + id_cols, ascending=False)

    # create the annual and entity dfs
    entity_id_df = annual_id_df.drop(["report_date"], axis=1).drop_duplicates(
        subset=id_cols
    )

    entity_df = entity_id_df
    annual_df = annual_id_df
    consistency = pd.DataFrame(
        columns=["column", "consistent_ratio", "wrongos", "total"]
    )
    col_dfs = {}
    # determine how many times each of the columns occur
    for col in static_cols + annual_cols:
        if col in static_cols:
            cols_to_consit = id_cols
        elif col in annual_cols:
            cols_to_consit = id_cols + ["report_date"]
        else:
            raise AssertionError(f"{col} is neither a static nor an annual column.")

        strictness = _manage_strictness(col, special_case_strictness)
        col_df = occurrence_consistency(
            id_cols, compiled_df, col, cols_to_consit, strictness=strictness
        )

        # pull the correct values out of the df and merge w/ the plant ids
        col_correct_df = col_df[col_df["is_candidate"]].drop_duplicates(
            subset=(cols_to_consit + ["is_candidate"])
        )

        # we need this to be an empty df w/ columns bc we are going to use it
        if col_correct_df.empty:
            col_correct_df = pd.DataFrame(columns=col_df.columns)

        if col in static_cols:
            clean_df = entity_id_df.merge(col_correct_df, on=id_cols, how="left")
            clean_df = clean_df[id_cols + [col]]
            entity_df = entity_df.merge(clean_df, on=id_cols)
        else:
            clean_df = annual_id_df.merge(
                col_correct_df, on=(id_cols + ["report_date"]), how="left"
            )
            clean_df = clean_df[id_cols + ["report_date", col]]
            annual_df = annual_df.merge(clean_df, on=(id_cols + ["report_date"]))

        # get the still dirty records by using the cleaned ids w/null values
        # we need the plants that have no 'correct' value so
        # we can't just use the col_df records when the consistency is not True
        dirty_df = col_df.merge(clean_df[clean_df[col].isnull()][id_cols])

        if harvester := SPECIAL_CASE_HARVESTERS.get(col):
            clean_df = harvester(
                dirty_df,
                clean_df,
                entity_id_df,
                id_cols,
                col,
                cols_to_consit,
            )
            if col in static_cols:
                clean_df = clean_df[id_cols + [col]]
                entity_df = entity_df.drop(columns=[col]).merge(clean_df, on=id_cols)
            elif col in annual_cols:
                raise AssertionError(
                    "Method currently not configured to work with annual values."
                )

        if debug:
            # save the column name in a new column and standardize the col name
            # this will make it easier to compare all the of col_df's
            col_df["column_name"] = col
            col_df = col_df.rename(columns={col: "record_value"})
            col_dfs[col] = col_df
        # this next section is used to print and test whether the harvested
        # records are consistent enough
        total = len(col_df.drop_duplicates(subset=cols_to_consit))
        # if the total is 0, the ratio will error, so assign null values.
        if total == 0:
            ratio = np.nan
            wrongos = np.nan
            logger.debug(f"       Zero records found for {col}")
        else:
            ratio = (
                len(
                    col_df[(col_df["is_candidate"])].drop_duplicates(
                        subset=cols_to_consit
                    )
                )
                / total
            )
            wrongos = (1 - ratio) * total
            logger.debug(
                f"       Ratio: {ratio:.3}  "
                f"Wrongos: {wrongos:.5}  "
                f"Total: {total}   {col}"
            )
            if ratio < 0.9:
                if debug:
                    logger.error(f"{col} has low consistency: {ratio:.3}.")
                else:
                    raise AssertionError(
                        f"Harvesting of {col} is too inconsistent at {ratio:.3}."
                    )
        # add to a small df to be used in order to print out the ratio of
        # consistent records
        consistency = pd.concat(
            [
                consistency,
                pd.DataFrame(
                    {
                        "column": [col],
                        "consistent_ratio": [ratio],
                        "wrongos": [wrongos],
                        "total": [total],
                    }
                ),
            ],
            ignore_index=True,
        )
    mcs = consistency["consistent_ratio"].mean()
    logger.info(f"Average consistency of static {entity.value} values is {mcs:.2%}")

    return entity_df, annual_df, col_dfs


@multi_asset(
    ins={
        table_name: AssetIn()
        for table_name in [
            "_core_eia860__boiler_generator_assn",
            "_core_eia923__generation",
            "_core_eia860__generators",
            "_core_eia923__boiler_fuel",
        ]
    },
    outs={
        "core_eia860__assn_boiler_generator": AssetOut(
            io_manager_key="parquet_io_manager"
        ),
        # Private: the unit_id_pudl of every generator linked into a unit, including
        # boilerless ones that core_eia860__assn_boiler_generator's own primary key
        # (which includes boiler_id) can't represent. Consumed by harvested_entity to
        # populate unit_id_pudl on core_eia860__scd_generators. Not independently
        # published, so it skips parquet_io_manager and the schema/Resource
        # registration that requires.
        "_core_eia860__generator_unit_ids": AssetOut(),
    },
    config_schema={
        "debug": Field(
            bool,
            default_value=False,
            description=(
                "If True, debugging columns will be added to boiler_generator_assn."
            ),
        ),
    },
    required_resource_keys={"global_data_config"},
)
def _boiler_generator_assn(context, **clean_dfs) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Creates a set of more complete boiler generator associations.

    Creates a unique `unit_id_pudl` for each collection of boilers and generators
    within a plant that have ever been associated with each other, based on the boiler
    generator associations reported in EIA860, or on a shared EIA-reported
    `unit_id_eia` ("Unit Code") even where no boiler association exists at all --
    e.g. the boilerless combustion turbines of a combined cycle plant. See
    [`_assign_unit_ids_from_bga_graph`][pudl.transform.eia._assign_unit_ids_from_bga_graph]
    for the graph logic. Unfortunately, this information is not complete for years
    before 2014, as the gas turbine portion of combined cycle power plants in those
    earlier years were not reporting their fuel consumption, or existence as part of the
    plants.

    For years 2014 and on, EIA860 contains a `unit_id_eia` value, allowing the
    combined cycle plant components to be associated with each other. For many plants not
    listed in the reported boiler generator associations, it is nonetheless possible to
    associate boilers and generators on a one-to-one basis, as they use identical
    strings to describe the units.

    In the end, between the reported BGA table, the string matching, and the
    `unit_id_eia` values, it's possible to create a nearly complete mapping of the
    generation units, at least for 2014 and later.

    Args:
        clean_dfs: a dictionary of clean EIA dataframes that have passed through the
            early transform steps.

    Returns:
        A tuple of two dataframes: the boiler generator associations (matching
        `core_eia860__assn_boiler_generator`'s schema), and the `unit_id_pudl`
        of every generator linked into a unit, including boilerless generators (for
        `_core_eia860__generator_unit_ids`, consumed by `harvested_entity`).
    """
    debug = context.op_config["debug"]
    eia_data_config: EiaDataConfig = context.resources.global_data_config.pudl.eia

    # Do some final data formatting and assign appropriate types:
    clean_dfs = {
        table_name: (
            convert_cols_dtypes(df, data_source="eia")
            .pipe(_restrict_years, eia_data_config)
            .pipe(PUDL_PACKAGE.encode)
        )
        for table_name, df in clean_dfs.items()
    }

    # compile and scrub all the parts
    logger.info("Inferring complete EIA boiler-generator associations.")
    logger.debug(f"{clean_dfs.keys()=}")

    # grab the core_eia923__monthly_generation table, group annually, generate a new tag
    gen_eia923 = clean_dfs["_core_eia923__generation"]
    gen_eia923 = (
        gen_eia923.set_index(pd.DatetimeIndex(gen_eia923.report_date))
        .groupby([pd.Grouper(freq="YS"), "plant_id_eia", "generator_id"])
        .net_generation_mwh.sum()
        .reset_index()
        .assign(missing_from_923=False)
    )

    # compile all of the generators
    gens = pd.merge(
        gen_eia923,
        clean_dfs["_core_eia860__generators"],
        on=["plant_id_eia", "report_date", "generator_id"],
        how="outer",
    )

    gens = gens[
        [
            "plant_id_eia",
            "report_date",
            "generator_id",
            "unit_id_eia",
            "net_generation_mwh",
            "missing_from_923",
        ]
    ].drop_duplicates()

    # create the beginning of a bga compilation w/ the generators as the
    # background
    bga_compiled_1 = pd.merge(
        gens,
        clean_dfs["_core_eia860__boiler_generator_assn"],
        on=["plant_id_eia", "generator_id", "report_date"],
        how="outer",
    )

    # Create a set of bga's that are linked, directly from bga8
    bga_assn = bga_compiled_1[bga_compiled_1["boiler_id"].notnull()]
    bga_assn.loc[:, "bga_source"] = "eia860_org"

    # Create a set of bga's that were not linked directly through bga8
    bga_unassn = bga_compiled_1[bga_compiled_1["boiler_id"].isnull()]
    bga_unassn = bga_unassn.drop(["boiler_id"], axis=1)

    # Side note: there are only 6 generators that appear in bga8 that don't
    # appear in gens9 or gens8 (must uncomment-out the og_tag creation above)
    # bga_compiled_1[bga_compiled_1['og_tag'].isnull()]

    bf_eia923 = clean_dfs["_core_eia923__boiler_fuel"].assign(
        total_heat_content_mmbtu=lambda x: x.fuel_consumed_units * x.fuel_mmbtu_per_unit
    )
    bf_eia923 = (
        bf_eia923.set_index(pd.DatetimeIndex(bf_eia923.report_date))
        .groupby([pd.Grouper(freq="YS"), "plant_id_eia", "boiler_id"])
        .agg({"total_heat_content_mmbtu": sum_na})
        .reset_index()
        .drop_duplicates(subset=["plant_id_eia", "report_date", "boiler_id"])
    )

    # Create a list of boilers that were not in bga8
    bf9_bga = bf_eia923.merge(
        bga_compiled_1,
        on=["plant_id_eia", "boiler_id", "report_date"],
        how="outer",
        indicator=True,
    )
    bf9_not_in_bga = bf9_bga[bf9_bga["_merge"] == "left_only"]
    bf9_not_in_bga = bf9_not_in_bga.drop(["_merge"], axis=1)

    # Match the unassociated generators with unassociated boilers
    # This method is assuming that some the strings of the generators and the
    # boilers are the same
    bga_unassn = bga_unassn.merge(
        bf9_not_in_bga[["plant_id_eia", "boiler_id", "report_date"]],
        how="left",
        left_on=["report_date", "plant_id_eia", "generator_id"],
        right_on=["report_date", "plant_id_eia", "boiler_id"],
    )
    bga_unassn["bga_source"] = np.where(
        bga_unassn.boiler_id.notnull(), "string_assn", pd.NA
    )

    bga_compiled_2 = pd.concat([bga_assn, bga_unassn]).fillna(
        {"missing_from_923": True}
    )

    # Connect the gens and boilers in units
    bga_compiled_units = bga_compiled_2.loc[bga_compiled_2["unit_id_eia"].notnull()]
    bga_gen_units = bga_compiled_units.drop(["boiler_id"], axis=1)
    bga_boil_units = bga_compiled_units[
        ["plant_id_eia", "report_date", "boiler_id", "unit_id_eia"]
    ]
    bga_boil_units = bga_boil_units.dropna(subset=["boiler_id"])

    # merge the units with the boilers
    bga_unit_compilation = bga_gen_units.merge(
        bga_boil_units,
        how="outer",
        on=["plant_id_eia", "report_date", "unit_id_eia"],
        indicator=True,
    )
    # label the bga_source
    bga_unit_compilation.loc[
        bga_unit_compilation["bga_source"].isnull(), "bga_source"
    ] = "unit_connection"
    bga_unit_compilation = bga_unit_compilation.drop(["_merge"], axis=1)
    bga_non_units = bga_compiled_2[bga_compiled_2["unit_id_eia"].isnull()]

    # combine the unit compilation and the non units
    bga_compiled_3 = pd.concat([bga_non_units, bga_unit_compilation])

    bga_compiled_3 = bga_compiled_3[
        [
            "plant_id_eia",
            "report_date",
            "generator_id",
            "boiler_id",
            "unit_id_eia",
            "bga_source",
            "boiler_generator_assn_type_code",
            "steam_plant_type_code",
            "net_generation_mwh",
            "missing_from_923",
            "data_maturity",
        ]
    ]

    # label plants that have 'bad' generator records (generators that have MWhs
    # in gens9 but don't have connected boilers) create a df with just the bad
    # plants by searching for the 'bad' generators
    bad_plants = bga_compiled_3[
        (bga_compiled_3["boiler_id"].isnull())
        & (bga_compiled_3["net_generation_mwh"] > 0)
    ].drop_duplicates(subset=["plant_id_eia", "report_date"])
    bad_plants = bad_plants[["plant_id_eia", "report_date"]]

    # merge the 'bad' plants back into the larger frame
    bga_compiled_3 = bga_compiled_3.merge(
        bad_plants,
        how="outer",
        on=["plant_id_eia", "report_date"],
        indicator=True,
    )

    # use the indicator to create labels
    bga_compiled_3["plant_w_bad_generator"] = np.where(
        bga_compiled_3["_merge"] == "both", True, False
    )
    # Note: At least one gen has reported MWh in 923, but could not be
    # programmatically mapped to a boiler

    # we don't need this one anymore
    bga_compiled_3 = bga_compiled_3.drop(["_merge"], axis=1)

    # create a label for generators that are unmapped but in 923
    bga_compiled_3["unmapped_but_in_923"] = np.where(
        (bga_compiled_3.boiler_id.isnull())
        & ~bga_compiled_3.missing_from_923
        & (bga_compiled_3.net_generation_mwh == 0),
        True,
        False,
    )

    # create a label for generators that are unmapped
    bga_compiled_3["unmapped"] = np.where(
        bga_compiled_3.boiler_id.isnull(), True, False
    )
    bga_out = bga_compiled_3.drop("net_generation_mwh", axis=1)
    bga_out.loc[bga_out.unit_id_eia.isnull(), "unit_id_eia"] = pd.NA

    bga_w_units = _assign_unit_ids_from_bga_graph(bga_out)

    bga_out = (
        pd.merge(
            left=bga_out,
            right=bga_w_units,
            how="left",
            on=["plant_id_eia", "generator_id", "boiler_id"],
        )
        .astype({"unit_id_pudl": pd.Int64Dtype()})
        .pipe(apply_pudl_dtypes, resource="core_eia860__assn_boiler_generator")
    )

    # If we're NOT debugging, drop additional forensic information and bad BGAs
    if not debug:
        bga_out = (
            bga_out[
                ~bga_out.missing_from_923
                & ~bga_out.plant_w_bad_generator
                & ~bga_out.unmapped_but_in_923
                & ~bga_out.unmapped
            ]
            .drop(
                [
                    "missing_from_923",
                    "plant_w_bad_generator",
                    "unmapped_but_in_923",
                    "unmapped",
                ],
                axis=1,
            )
            .drop_duplicates(
                subset=[
                    "report_date",
                    "plant_id_eia",
                    "boiler_id",
                    "generator_id",
                ]
            )
        )

    # The unit_id_pudl of every generator that was linked into a unit, including
    # boilerless ones that don't survive the filter above (or never had a boiler_id
    # to key a row on in the first place) -- see _core_eia860__generator_unit_ids
    # in the outs= above. Unlinked generators have no unit_id_pudl and are dropped.
    generator_unit_ids = (
        bga_w_units[["plant_id_eia", "generator_id", "unit_id_pudl"]]
        .dropna(subset=["unit_id_pudl"])
        .drop_duplicates()
        .astype({"unit_id_pudl": pd.Int64Dtype()})
    )

    return bga_out, generator_unit_ids


def _assign_unit_ids_from_bga_graph(bga_out: pd.DataFrame) -> pd.DataFrame:
    """Assign a `unit_id_pudl` to each linked generator via graph connectivity.

    For each plant, builds one graph -- combining all years of data at once --
    connecting generators to each other via two kinds of link:

    * A boiler they've ever been associated with in common (an indirect link, via
      a shared boiler node).
    * A raw EIA-reported `unit_id_eia` ("Unit Code") that they share with at least
      one other generator at the same plant, connecting the generators directly to
      each other. This is what lets generators with no boiler at all -- e.g. the
      boilerless combustion turbines of a combined cycle plant -- end up in the same
      unit as their siblings. See
      [#5778](https://github.com/catalyst-cooperative/pudl/issues/5778).

    Only generators with at least one of these links become graph nodes. A
    generator with neither -- no boiler, and no unit code shared with another
    generator -- is left with a null `unit_id_pudl`, since we have no evidence of
    which unit it belongs to.

    Units are numbered deterministically within each plant, regardless of the
    order of the input rows. Units containing a boiler come first, ordered by the
    smallest boiler-linked generator they contain, which reproduces the numbering
    of the original boiler-only graph. Units made up only of boilerless generators
    are numbered after them, so adding them never renumbers a pre-existing unit.

    Also logs (but does not raise on) a `unit_id_pudl` spanning more than one
    EIA-reported `unit_id_eia` code.

    Args:
        bga_out: must contain `plant_id_eia`, `generator_id`, `boiler_id`,
            and `unit_id_eia` columns, one row per generator (`boiler_id` and
            `unit_id_eia` may be null).

    Returns:
        One row per (`plant_id_eia`, `generator_id`, `boiler_id`) pair found
        in `bga_out`, with its assigned `unit_id_pudl` (null for unlinked
        generators) -- suitable for a left-merge back onto `bga_out`.
    """
    # Sort up front so that nothing below depends on the order of the input rows.
    nodes = (
        bga_out[["plant_id_eia", "generator_id", "boiler_id", "unit_id_eia"]]
        .drop_duplicates()
        .sort_values(["plant_id_eia", "generator_id", "boiler_id", "unit_id_eia"])
    )
    nodes["generators"] = (
        "p"
        + nodes.plant_id_eia.astype(int).astype(str)
        + "_g"
        + nodes.generator_id.astype(pd.StringDtype())
    )

    # Boiler-generator links: only defined where a boiler_id was reported.
    boiler_rows = nodes.dropna(subset=["boiler_id"]).copy()
    boiler_rows["boilers"] = (
        "p"
        + boiler_rows.plant_id_eia.astype(int).astype(str)
        + "_b"
        + boiler_rows.boiler_id.astype(pd.StringDtype())
    )

    # Unit-code links: only defined where a unit_id_eia was reported.
    code_rows = nodes.dropna(subset=["unit_id_eia"])

    unit_id_rows = []
    # We want to start our unit_id counter anew for each plant:
    for pid, plant_nodes in nodes.groupby("plant_id_eia"):
        graph = nx.MultiGraph()

        plant_boiler_rows = boiler_rows[boiler_rows.plant_id_eia == pid]
        for gen_node, boiler_node in zip(
            plant_boiler_rows["generators"], plant_boiler_rows["boilers"], strict=True
        ):
            graph.add_edge(gen_node, boiler_node)

        # Connect generators that share a raw EIA "Unit Code". Chaining each group
        # to its first member is enough to merge them into one connected component;
        # a full pairwise connection isn't needed. A unit code reported for only one
        # generator links it to nothing, so it adds no edge (and no node).
        plant_code_rows = code_rows[code_rows.plant_id_eia == pid]
        for _, code_group in plant_code_rows.groupby("unit_id_eia"):
            gen_nodes = sorted(code_group["generators"].unique())
            for left, right in zip(gen_nodes[:-1], gen_nodes[1:], strict=True):
                graph.add_edge(left, right)

        gen_node_to_id = dict(
            zip(plant_nodes["generators"], plant_nodes["generator_id"], strict=True)
        )
        # NOTE: .agg(set) gets silently coerced back into pyarrow-backed lists by
        # the StringDtype machinery here; .apply(set) keeps real python sets.
        gen_to_codes = plant_code_rows.groupby("generator_id")["unit_id_eia"].apply(set)

        # Each connected component is a generation unit. Order them so that units
        # with a boiler come first, each keyed by its smallest boiler-linked
        # generator (matching the old boiler-only graph's numbering), followed by
        # boilerless-only units keyed by their smallest generator.
        boiler_nodes = set(plant_boiler_rows["boilers"])
        boiler_linked_gen_nodes = set(plant_boiler_rows["generators"])
        keyed_components = []
        for component in nx.connected_components(graph):
            boiler_linked = component & boiler_linked_gen_nodes
            key_gens = boiler_linked or (component - boiler_nodes)
            keyed_components.append(((not boiler_linked, min(key_gens)), component))
        keyed_components.sort(key=lambda keyed: keyed[0])

        for unit_id, (_, component) in enumerate(keyed_components, start=1):
            codes_in_unit = set()
            for node in sorted(component):
                generator_id = gen_node_to_id.get(node)
                if generator_id is None:
                    continue  # a boiler node, not a generator
                unit_id_rows.append(
                    {
                        "plant_id_eia": pid,
                        "generator_id": generator_id,
                        "unit_id_pudl": unit_id,
                    }
                )
                codes_in_unit |= gen_to_codes.get(generator_id, set())
            # Check whether the PUDL unit we've inferred conflicts with the
            # unit_id_eia values that were reported to EIA for its generators.
            if len(codes_in_unit) > 1:
                logger.warning(
                    f"Multiple EIA unit codes:"
                    f"plant_id_eia={pid}, "
                    f"unit_id_pudl={unit_id}, "
                    f"unit_id_eia={sorted(codes_in_unit)}"
                )

    unit_ids_by_generator = pd.DataFrame(
        unit_id_rows, columns=["plant_id_eia", "generator_id", "unit_id_pudl"]
    )

    return pd.merge(
        bga_out[["plant_id_eia", "generator_id", "boiler_id"]].drop_duplicates(),
        unit_ids_by_generator,
        how="left",
        on=["plant_id_eia", "generator_id"],
        validate="m:1",
    )


def _restrict_years(
    df: pd.DataFrame,
    eia_data_config: EiaDataConfig | None = None,
) -> pd.DataFrame:
    """Restricts eia years for boiler generator association.

    Raises:
        ValueError: If the EIA data config doesn't include both EIA-860 and EIA-923.
    """
    if eia_data_config is None:
        eia_data_config = EiaDataConfig()

    if eia_data_config.eia860 is None or eia_data_config.eia923 is None:
        raise ValueError(
            "Restricting boiler generator association years requires both EIA-860 "
            "and EIA-923 to be included in the EIA data configuration."
        )
    bga_years = set(eia_data_config.eia860.years) & set(eia_data_config.eia923.years)
    # pandas-stubs types the .dt accessor result as Properties, which lacks .year
    df = df[df.report_date.dt.year.isin(bga_years)]  # type: ignore[missing-attribute]
    return df


def map_balancing_authority_names_to_codes(df: pd.DataFrame) -> pd.DataFrame:
    """Build a map of the BA names to their most frequently associated BA codes.

    We know there are some inconsistent pairings of codes and names so we grab the most
    consistently reported combo, making the assumption that the most consistent pairing
    is most likely to be the correct.

    Args:
        df: a data table with columns `balancing_authority_code_eia` and
            `balancing_authority_name_eia`

    Returns:
        a table with a unique index of `balancing_authority_name_eia` and a column of
        `balancing_authority_code`.
    """
    return (
        # count the unquie combos of BA code and name's.
        df.assign(count=1)
        .groupby(
            by=["balancing_authority_name_eia", "balancing_authority_code_eia"],
            observed=True,
        )[["count"]]
        .count()
        .reset_index()
        # then sort so the most common is at the top.
        .sort_values(by=["count"], ascending=False)
        # then drop duplicates on the BA name
        .drop_duplicates(["balancing_authority_name_eia"])
        .set_index("balancing_authority_name_eia")
        .drop(columns=["count"])
    )


def fillna_balancing_authority_codes_via_names(
    df: pd.DataFrame,
) -> pd.DataFrame:
    """Fill null balancing authority (BA) codes via a map of the BA names to codes.

    There are a handful of missing `balancing_authority_code_eia`'s that are easy to
    map given the balancing_authority_name_eia. This function fills in null BA codes
    using the BA names. The map of the BA names to codes is generated via
    [`map_balancing_authority_names_to_codes`][pudl.transform.eia.map_balancing_authority_names_to_codes].

    Args:
        df: a data table with columns `balancing_authority_code_eia` and
            `balancing_authority_name_eia`
    """
    pre_len = len(df[df.balancing_authority_code_eia.notnull()])

    # Identify the most common mapping from a BA name to a BA code:
    ba_name_to_code_map = map_balancing_authority_names_to_codes(df)

    null_ba_code_mask = (
        df.balancing_authority_code_eia.isnull()
        & df.balancing_authority_name_eia.notnull()
        & df.balancing_authority_name_eia.isin(ba_name_to_code_map.index)
    )
    # For each row with a missing BA code, identify the likely code based on its
    # associated BA name. Here the argument to map() is a Series containing
    # balancing_authority_code that's indexed by balancing_authority_name.
    ba_codes = df.loc[null_ba_code_mask, "balancing_authority_name_eia"].map(
        ba_name_to_code_map.balancing_authority_code_eia
    )
    # Fill in the null BA codes
    df.loc[null_ba_code_mask, "balancing_authority_code_eia"] = ba_codes

    post_len = len(df[df.balancing_authority_code_eia.notnull()])
    logger.info(f"filled {post_len - pre_len} balancing authority codes using names.")
    return df


def fix_balancing_authority_codes_with_state(
    plants: pd.DataFrame, plants_entity: pd.DataFrame
) -> pd.DataFrame:
    """Fix selective balancing_authority_code_eia's based on states.

    There are some known errors in the `balancing_authority_code_eia` column that we
    can identify and fix based on the state where the plant is located. Where we update
    the `balancing_authority_code_eia` column, we also update the
    `balancing_authority_name_eia` column using the name generated by
    [`map_balancing_authority_names_to_codes`][pudl.transform.eia.map_balancing_authority_names_to_codes].

    This function should only be applied
    post-[`harvest_entity_tables`][pudl.transform.eia.harvest_entity_tables]. The
    `state` column is a "static" entity column so the first step in this function is
    merging the static and annually varying plants together. Then we fix known errors in
    the BA codes:

    * reported PACE, but state is OR or CA, code should be PACW
    * reported PACW, but state is UT, code should be PACE

    Args:
        plants: annually harvested plant table with columns: `plant_id_eia`,
            `report_date` and `balancing_authority_code_eia`.
        plants_entity: static harvested plant table with columns: `plant_id_eia` and
            `state`.

    Returns:
        plants table that has the same set of columns and rows, with cleaned
        `balancing_authority_code_eia` column and an updated corresponding
        `balancing_authority_name_eia` column.
    """
    # Identify the most common mapping from a BA name to a BA code:
    ba_name_to_code_map = map_balancing_authority_names_to_codes(plants)
    ba_name_to_code_map = ba_name_to_code_map.reset_index()

    # Prior to 2013, there are no BA codes or names. Running a pre-2013 subset of data
    # through the transform will thus return an empty ba_name_to_code_map.
    if (
        not ba_name_to_code_map.empty
        and plants.balancing_authority_code_eia.isin(["PACW", "PACE"]).any()
    ):
        logger.info("Spot fixing incorrect PACW/PACE BA codes and names.")

        plants = plants.merge(
            plants_entity[["plant_id_eia", "state"]],  # only merge in state, drop later
            on=["plant_id_eia"],
            how="left",
            validate="m:1",
        )
        BACodeFix = namedtuple(
            "BACodeFix",
            ["ba_code_found", "ba_code_fix", "ba_name_fix", "states"],
        )
        fixes = [
            BACodeFix(
                "PACE",
                "PACW",
                ba_name_to_code_map.loc[
                    ba_name_to_code_map.balancing_authority_code_eia == "PACW",
                    "balancing_authority_name_eia",
                ].tolist()[0],
                ["OR", "CA"],
            ),
            BACodeFix(
                "PACW",
                "PACE",
                ba_name_to_code_map.loc[
                    ba_name_to_code_map.balancing_authority_code_eia == "PACE",
                    "balancing_authority_name_eia",
                ].tolist()[0],
                ["UT"],
            ),
        ]
        for fix in fixes:
            plants.loc[
                (plants.balancing_authority_code_eia == fix.ba_code_found)
                & (plants.state.isin(fix.states)),
                [
                    "balancing_authority_code_eia",
                    "balancing_authority_name_eia",
                ],
            ] = [fix.ba_code_fix, fix.ba_name_fix]
        plants = plants.drop(columns=["state"])

    return plants


def harvested_entity_asset_factory(
    entity: EiaEntity, io_manager_key: str | None = None
) -> AssetsDefinition:
    """Create an asset definition for the harvested entity tables."""

    @multi_asset(
        ins={table_name: AssetIn() for table_name in HARVESTABLE_ASSETS}
        | {
            "_core_censuspep__yearly_geocodes": AssetIn(),
            "_core_eia860__generator_unit_ids": AssetIn(),
        },
        outs={
            f"core_eia__entity_{entity.value}": AssetOut(
                # the pm-esc entity has no static entity columns, so
                # we don't publish this table
                io_manager_key=(
                    io_manager_key
                    if entity != EiaEntity.PRIME_MOVER_ENERGY_SOURCES
                    else "io_manager"
                )
            ),
            f"core_eia{'860' if entity.value != EiaEntity.PRIME_MOVER_ENERGY_SOURCES else '923'}__scd_{entity.value}": AssetOut(
                io_manager_key=io_manager_key
            ),
            f"_core_eia__forensics_entity_resolution_{entity.value}": AssetOut(
                io_manager_key=io_manager_key
            ),
        },
        required_resource_keys={"global_data_config"},
        name=f"harvested_{entity.value}_eia",
    )
    def harvested_entity(context, **clean_dfs):
        """Harvesting IDs & consistent static attributes for EIA entity."""
        logger.info(f"Harvesting IDs & consistent static attributes for EIA {entity}")
        _core_censuspep__yearly_geocodes = clean_dfs["_core_censuspep__yearly_geocodes"]
        _core_eia860__generator_unit_ids = clean_dfs["_core_eia860__generator_unit_ids"]
        clean_dfs = {
            df_name: PUDL_PACKAGE.encode(clean_dfs[df_name]).pipe(
                convert_cols_dtypes, "eia"
            )
            for df_name in HARVESTABLE_ASSETS
        }
        if entity == EiaEntity.UTILITIES:
            # Remove location columns that are associated with plants, not utilities:
            for df_name, df in clean_dfs.items():
                if "plant_id_eia" in df.columns:
                    plant_location_cols = [
                        "street_address",
                        "city",
                        "state",
                        "zip_code",
                    ]
                    logger.info(f"Removing {plant_location_cols} from {df_name} table.")
                    clean_dfs[df_name] = df.drop(
                        columns=plant_location_cols, errors="ignore"
                    )
        # the longitude column is very different in the ytd 860M data (it appears
        # to have an additional decimal point) bc it shows up in the generator
        # table but it is a plant level data point, it mucks up the consistency
        eia_data_config: EiaDataConfig = context.resources.global_data_config.pudl.eia
        if eia_data_config.eia860 is None:
            raise ValueError(
                "Harvesting EIA entities requires EIA-860 to be included in the EIA "
                "data configuration."
            )
        special_case_strictness = {
            "plant_name_eia": 0,
            "utility_name_eia": 0,
            "longitude": 0 if eia_data_config.eia860.eia860m else 0.7,
            "prime_mover_code": 0,
            # ensure we always get a county name.
            # after harvesting we clean the county names and add fips
            "county": 0,
        }

        entity_df, annual_df, _col_dfs = harvest_entity_tables(
            entity,
            clean_dfs,
            special_case_strictness=special_case_strictness,
            debug=True,
        )

        if entity == EiaEntity.PLANTS:
            # Post-processing specific to the plants entity tables
            entity_df = (
                _add_additional_epacems_plants(entity_df)
                .pipe(_add_timezone)
                # Ensure that we have the canonical US Census county names:
                .pipe(
                    clean_eia_counties,
                    fixes=EIA_FIPS_COUNTY_FIXES,
                    explode_lists_of_counties=False,
                )
                # Add FIPS IDs based on county & state names:
                .pipe(
                    add_fips_ids,
                    _core_censuspep__yearly_geocodes,
                    county_col="county",
                )
            )
            annual_df = fillna_balancing_authority_codes_via_names(annual_df).pipe(
                fix_balancing_authority_codes_with_state,
                plants_entity=entity_df,
            )

        if entity == EiaEntity.GENERATORS:
            # Attach each generator's unit_id_pudl -- including boilerless
            # generators, which core_eia860__assn_boiler_generator's own primary
            # key (which includes boiler_id) can't represent. See
            # _core_eia860__generator_unit_ids and _assign_unit_ids_from_bga_graph.
            annual_df = pd.merge(
                annual_df,
                _core_eia860__generator_unit_ids,
                on=["plant_id_eia", "generator_id"],
                how="left",
                validate="m:1",
            )

        # Take all of the column inputs and make them into one big forensics changelog
        # table
        logger.debug("Concatenating all of the column inputs for {entity.value}")
        out_all = pd.concat(
            [df for harvested_col_name, df in _col_dfs.items()], axis="index"
        ).reset_index(drop=True)
        logger.debug("Making changelog out of all forensics inputs for {entity.value}")
        forensics = make_changelog(out_all, ENTITIES[entity]["id_cols"])

        return (
            Output(output_name=f"core_eia__entity_{entity.value}", value=entity_df),
            Output(
                output_name=f"core_eia{'860' if entity.value != EiaEntity.PRIME_MOVER_ENERGY_SOURCES else '923'}__scd_{entity.value}",
                value=annual_df,
            ),
            Output(
                output_name=f"_core_eia__forensics_entity_resolution_{entity.value}",
                value=forensics,
            ),
        )

    return harvested_entity


harvested_entities = [
    harvested_entity_asset_factory(entity, io_manager_key="parquet_io_manager")
    for entity in EiaEntity
]


def finished_eia_asset_factory(
    table_name: str, _core_table_name: str, io_manager_key: str | None = None
) -> AssetsDefinition:
    """An asset factory for finished EIA tables.

    Args:
        table_name: the name of the harvest table.
        _core_table_name: the name of the unharvested input table
        io_manager_key: the name of the IO Manager of the final asset.

    Returns:
        A harvested EIA asset.
    """

    @asset(
        ins={_core_table_name: AssetIn()},
        name=table_name,
        io_manager_key=io_manager_key,
    )
    def finished_eia_asset(**kwargs) -> pd.DataFrame:
        """Enforce PUDL DB schema on a cleaned EIA dataframe."""
        res = PUDL_PACKAGE.get_resource(table_name)
        return (
            PUDL_PACKAGE.encode(kwargs[_core_table_name])
            .pipe(convert_cols_dtypes, data_source="eia")
            .pipe(res.enforce_schema)
        )

    return finished_eia_asset


finished_eia_assets = [
    finished_eia_asset_factory(
        table_name, _core_table_name, io_manager_key="parquet_io_manager"
    )
    for table_name, _core_table_name in {
        "core_eia923__monthly_boiler_fuel": "_core_eia923__boiler_fuel",
        "core_eia923__entity_coalmine": "_core_eia923__coalmine",
        "core_eia923__monthly_energy_storage": "_core_eia923__energy_storage",
        "core_eia923__fuel_receipts_costs": "_core_eia923__fuel_receipts_costs",
        "core_eia923__monthly_generation": "_core_eia923__generation",
        "core_eia923__monthly_generation_fuel": "_core_eia923__generation_fuel",
        "core_eia923__monthly_generation_fuel_nuclear": "_core_eia923__generation_fuel_nuclear",
        "core_eia860__scd_ownership": "_core_eia860__ownership",
        "core_eia860__scd_emissions_control_equipment": "_core_eia860__emissions_control_equipment",
        "core_eia860__assn_yearly_boiler_emissions_control_equipment": "_core_eia860__boiler_emissions_control_equipment_assn",
        "core_eia860__assn_boiler_cooling": "_core_eia860__boiler_cooling",
        "core_eia860__assn_boiler_stack_flue": "_core_eia860__boiler_stack_flue",
        "core_eia860__scd_generators_wind": "_core_eia860__generators_wind",
        "core_eia860__scd_generators_solar": "_core_eia860__generators_solar",
        "core_eia860__scd_generators_energy_storage": "_core_eia860__generators_energy_storage",
        "core_eia860__scd_generators_multifuel": "_core_eia860__generators_multifuel",
    }.items()
]
