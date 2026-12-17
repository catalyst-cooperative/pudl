"""Extract and transform glue tables between FERC Form 1 and EIA 860/923.

FERC1 and EIA report on many of the same plants and utilities, but have no embedded
connection. We have combed through the FERC and EIA plants and utilities to generate
id's which can connect these datasets. The resulting fields in the PUDL tables are
``plant_id_pudl`` and ``utility_id_pudl``, respectively. This was done by hand in a
spreadsheet which is in the ``package_data/glue`` directory. When mapping plants, we
considered a plant a co-located collection of electricity generation equipment. If a
coal plant was converted to a natural gas unit, our aim was to consider this the same
plant.  This module simply reads in the mapping spreadsheet and converts it to a
dictionary of dataframes.

Because these mappings were done by hand and for every one of FERC Form 1's thousands of
reported plants, we know there are probably some incorrect or incomplete mappings. If
you see a ``plant_id_pudl`` or ``utility_id_pudl`` mapping that you think is incorrect,
please open an issue on our Github!

Note that the PUDL IDs may change over time. They are not guaranteed to be stable. If
you need to find a particular plant or utility reliably, you should use its
``plant_id_eia``, ``utility_id_eia``, or ``utility_id_ferc1``.

Another note about these id's: these id's map our definition of plants, which is not the
most granular level of plant unit. The generators are typically the smaller, more
interesting unit. FERC does not typically report in units (although it sometimes does),
but it does often break up gas units from coal units. EIA reports on the generator and
boiler level. When trying to use these PUDL id's, consider the granularity that you
desire and the potential implications of using a co-located set of plant infrastructure
as an id.
"""

import pandas as pd
import sqlalchemy as sa

import pudl.helpers
import pudl.logging_helpers
from pudl import PUDL_PACKAGE_DATA_PATH
from pudl.helpers import simplify_strings
from pudl.metadata.classes import Package
from pudl.metadata.dtypes import apply_pudl_dtypes
from pudl.transform.classes import (
    InvalidRows,
    StringNormalization,
    normalize_strings_multicol,
)
from pudl.transform.ferc1 import Ferc1AbstractTableTransformer, TableIdFerc1
from pudl.transform.params.ferc1 import FERC1_STRING_NORM

logger = pudl.logging_helpers.get_logger(__name__)

PUDL_ID_MAP_XLSX = PUDL_PACKAGE_DATA_PATH / "glue" / "pudl_id_mapping.xlsx"
"""Path to the PUDL ID mapping sheet with the plant map."""

UTIL_ID_PUDL_MAP_CSV = PUDL_PACKAGE_DATA_PATH / "glue" / "utility_id_pudl.csv"
"""Path to the PUDL utility ID mapping CSV."""

UTIL_ID_PUDL_DISCONNECTED_CSV = (
    PUDL_PACKAGE_DATA_PATH / "glue" / "utility_id_pudl_disconnected_baseline.csv"
)
"""Path to the baseline of PUDL utility IDs known to have disconnected records."""

UTIL_ID_FERC_MAP_CSV = PUDL_PACKAGE_DATA_PATH / "glue" / "utility_id_ferc1.csv"
"""Path to the PUDL-assign FERC1 utility ID mapping CSV."""

MIN_PLANT_CAPACITY_MW: float = 5.0
MAX_LOST_PLANTS_EIA: int = 50
MAX_LOST_UTILS_EIA: int = 10


#####################################
# Stored Maps of plants and utilities
#####################################
def get_plant_map() -> pd.DataFrame:
    """Read in the manual FERC to EIA plant mapping data."""
    return pd.read_excel(
        PUDL_ID_MAP_XLSX,
        sheet_name="plants_output",
        na_values="",
        keep_default_na=False,
        converters={
            "plant_id_pudl": int,
            "plant_name_pudl": str,
            "utility_id_ferc1": int,
            "utility_name_ferc1": str,
            "plant_name_ferc1": str,
            "plant_id_eia": int,
            "plant_name_eia": str,
            "utility_name_eia": str,
            "utility_id_eia": int,
        },
        engine="calamine",
    ).pipe(
        simplify_strings,
        [
            "plant_name_pudl",
            "plant_name_ferc1",
            "plant_name_eia",
            "utility_name_ferc1",
            "utility_name_eia",
        ],
    )


def find_disconnected_pudl_ids(utility_map: pd.DataFrame) -> list[int]:
    """Find PUDL utility IDs whose records are not all linked to each other.

    Several FERC and EIA utilities may share a ``utility_id_pudl``, but the records of
    one PUDL utility are normally chained together by shared ``utility_id_ferc1`` or
    ``utility_id_eia`` values. A PUDL ID whose records form more than one group, with no
    FERC or EIA ID in common, may be two unrelated utilities that were accidentally
    given the same ID. This doesn't use the utility names.

    Records are linked across PUDL IDs only if a FERC or EIA ID is mapped to more than
    one PUDL ID, which :func:`get_utility_map_pudl` already rules out.

    Args:
        utility_map: The utility ID mapping, with ``utility_id_pudl``,
            ``utility_id_ferc1`` and ``utility_id_eia`` columns.

    Returns:
        The sorted PUDL utility IDs with more than one group of linked records.
    """
    utility_map = utility_map.reset_index(drop=True)
    parent = list(range(len(utility_map)))

    def find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    for id_col in ["utility_id_ferc1", "utility_id_eia"]:
        for positions in utility_map.groupby(id_col).indices.values():
            for position in positions[1:]:
                parent[find(position)] = find(positions[0])

    n_groups = pd.Series([find(i) for i in parent]).groupby(
        utility_map["utility_id_pudl"].to_numpy()
    )
    n_groups = n_groups.nunique()
    return sorted(int(pudl_id) for pudl_id in n_groups[n_groups > 1].index)


def get_baseline_disconnected_pudl_ids() -> set[int]:
    """Get the PUDL utility IDs that are known to have disconnected records.

    These are the exceptions to the check in :func:`get_utility_map_pudl`. Most are
    deliberate manual consolidations of related utilities, but they are a baseline, not
    a guarantee that each was reviewed. Remove an ID from the baseline once it is fixed.
    """
    return set(pd.read_csv(UTIL_ID_PUDL_DISCONNECTED_CSV).utility_id_pudl)


def get_utility_map_pudl() -> pd.DataFrame:
    """Read in the manual FERC to EIA utility mapping data."""
    utility_map = (
        pd.read_csv(UTIL_ID_PUDL_MAP_CSV)
        .convert_dtypes()
        .assign(
            utility_name_pudl=lambda x: x.utility_name_eia.fillna(x.utility_name_ferc1)
        )
    )

    # Ensure that none of the utility IDs are mapped to more than one unique PUDL ID
    duplicated_ferc_ids = utility_map.groupby("utility_id_ferc1").filter(
        lambda x: (x["utility_id_pudl"] != x["utility_id_pudl"].iloc[0]).any()
    )
    duplicated_eia_ids = utility_map.groupby("utility_id_eia").filter(
        lambda x: (x["utility_id_pudl"] != x["utility_id_pudl"].iloc[0]).any()
    )
    assert duplicated_ferc_ids.empty, (
        f"Expected each FERC ID to be assigned to only one utility ID PUDL, instead found:\n{duplicated_ferc_ids}"
    )
    assert duplicated_eia_ids.empty, (
        f"Expected each EIA ID to be assigned to only one utility ID PUDL, instead found:\n{duplicated_eia_ids}"
    )

    # Ensure that the records of a PUDL ID are linked to each other, which they are not
    # if two unrelated utilities were accidentally given the same PUDL ID.
    unreviewed_ids = sorted(
        set(find_disconnected_pudl_ids(utility_map))
        - get_baseline_disconnected_pudl_ids()
    )
    assert not unreviewed_ids, (
        "Expected the records of each utility ID PUDL to share FERC or EIA IDs, "
        "unless the PUDL ID is in "
        f"{UTIL_ID_PUDL_DISCONNECTED_CSV.name}. If these are two unrelated utilities, "
        "give one a new PUDL ID. If they are one utility, add the ID to the baseline. "
        "Found:\n"
        f"{utility_map[utility_map.utility_id_pudl.isin(unreviewed_ids)]}"
    )

    return utility_map


def get_utility_map_ferc1() -> pd.DataFrame:
    """Read in the manual XBRL to DBF FERC1 utility mapping data."""
    return pd.read_csv(UTIL_ID_FERC_MAP_CSV).convert_dtypes()


def get_mapped_plants_eia() -> pd.DataFrame:
    """Get a list of all EIA plants that have been assigned PUDL Plant IDs.

    Read in the list of already mapped EIA plants from the FERC 1 / EIA plant
    and utility mapping spreadsheet kept in the package_data.

    Returns:
        A DataFrame listing the plant_id_eia and plant_name_eia values for every EIA
        plant which has already been assigned a PUDL Plant ID.

    """
    mapped_plants_eia = (
        get_plant_map()
        .loc[:, ["plant_id_eia", "plant_name_eia"]]
        .dropna(subset=["plant_id_eia"])
        .astype({"plant_id_eia": int})
        .drop_duplicates("plant_id_eia")
        .sort_values("plant_id_eia")
    )
    return mapped_plants_eia


##########################
# Raw Plants and Utilities
##########################
def get_util_ids_ferc1_raw_xbrl(ferc1_engine_xbrl: sa.Engine) -> pd.DataFrame:
    """Grab the utility ids (reported as `entity_id`) in the FERC1 XBRL database."""
    all_utils_ferc1_xbrl = (
        pd.read_sql(
            "SELECT entity_id, respondent_legal_name FROM identification_001_duration",
            ferc1_engine_xbrl,
        )
        .rename(
            columns={
                "entity_id": "utility_id_ferc1_xbrl",
                "respondent_legal_name": "utility_name_ferc1",
            }
        )
        .pipe(
            normalize_strings_multicol,
            {"utility_name_ferc1": StringNormalization(**FERC1_STRING_NORM)},
        )
        .drop_duplicates(subset=["utility_id_ferc1_xbrl"])
    )
    return all_utils_ferc1_xbrl


def get_util_ids_ferc1_raw_dbf(ferc1_engine_dbf: sa.Engine) -> pd.DataFrame:
    """Grab the utility ids (reported as `respondent_id`) in the FERC1 DBF database."""
    all_utils_ferc1_dbf = (
        pd.read_sql_table("f1_respondent_id", ferc1_engine_dbf)
        .rename(
            columns={
                "respondent_id": "utility_id_ferc1_dbf",
                "respondent_name": "utility_name_ferc1",
            }
        )
        .pipe(
            normalize_strings_multicol,
            {"utility_name_ferc1": StringNormalization(**FERC1_STRING_NORM)},
        )
        .drop_duplicates(subset=["utility_id_ferc1_dbf"])
        .loc[:, ["utility_id_ferc1_dbf", "utility_name_ferc1"]]
    )
    return all_utils_ferc1_dbf


class GenericPlantFerc1TableTransformer(Ferc1AbstractTableTransformer):
    """Generic plant table transformer.

    Intended for use in compiling all plant names for manual ID mapping.
    """

    def __init__(self, table_id: TableIdFerc1, **kwargs):
        """Initialize generic table transformer with table_id."""
        self.table_id = table_id
        super().__init__(**kwargs)

    def transform(
        self,
        raw_dbf_dfs: dict[str, pd.DataFrame],
        raw_xbrl_dfs: dict[str, pd.DataFrame],
    ) -> pd.DataFrame:
        """Only apply the generic :meth:``transform_start``."""
        return self.transform_start(raw_dbf_dfs, raw_xbrl_dfs).pipe(self.transform_main)

    def transform_main(self, df: pd.DataFrame) -> pd.DataFrame:
        """Basic name normalization and dropping of invalid rows."""
        return (
            self.normalize_strings(df)
            .pipe(self.drop_invalid_rows)
            .assign(plant_table=self.table_id.value)
        )

    def drop_invalid_rows(
        self, df: pd.DataFrame, params: list[InvalidRows] | None = None
    ) -> pd.DataFrame:
        """Add required valid columns before running standard drop_invalid_rows.

        This parent classes' method drops the whole df if all of the
        ``require_valid_columns`` don't exist in the df. For the glue tests only, we add
        in empty required columns because we know that the real ETL adds columns during
        the full transform step.
        """
        if params is None:
            params = self.params.drop_invalid_rows
        # ensure the required columns are actually in the df
        list_of_lists_of_required_valid_cols = [
            param.required_valid_cols for param in params if param.required_valid_cols
        ]
        required_valid_cols = pudl.helpers.dedupe_n_flatten_list_of_lists(
            list_of_lists_of_required_valid_cols
        )
        if required_valid_cols:
            missing_required_cols = set(required_valid_cols).difference(df.columns)
            if missing_required_cols:
                logger.info(
                    f"{self.table_id.value}: Found required columns for "
                    "`drop_invalid_rows`. Adding empty columns for: "
                    f"{missing_required_cols}"
                )
                df.loc[:, list(missing_required_cols)] = pd.NA
        return super().drop_invalid_rows(df, params)


GENERIC_FERC1_PLANT_TABLES: tuple[str, ...] = (
    "core_ferc1__yearly_hydroelectric_plants_sched406",
    "core_ferc1__yearly_small_plants_sched410",
    "core_ferc1__yearly_pumped_storage_plants_sched408",
    "core_ferc1__yearly_steam_plants_sched402",
    "core_ferc1__yearly_steam_plants_fuel_sched402",  # bc it has plants/is associated w/ the steam table
)
"""FERC1 tables used to compile the full raw list of FERC1 plants for ID mapping.

Transformed using :class:`GenericPlantFerc1TableTransformer` rather than the real
per-table transformers, since plants that haven't been manually assigned a
``plant_id_pudl`` yet would otherwise fail the real transformers' FK/validity checks.
"""


def compile_plants_ferc1_raw(plant_dfs: list[pd.DataFrame]) -> pd.DataFrame:
    """Compile a full list of raw FERC1 plants for manual ID mapping.

    Args:
        plant_dfs: one dataframe per table in :data:`GENERIC_FERC1_PLANT_TABLES`,
            each produced by :class:`GenericPlantFerc1TableTransformer`.
    """
    all_plants = pd.concat(plant_dfs)
    # add the utility_name_ferc1
    util_map = get_utility_map_pudl()
    unique_utils_ferc1 = util_map.loc[
        util_map.utility_id_ferc1.notnull(),
        ["utility_id_ferc1", "utility_name_ferc1"],
    ].drop_duplicates(subset=["utility_id_ferc1"])
    all_plants = all_plants.merge(
        unique_utils_ferc1,
        on=["utility_id_ferc1"],
        how="left",
        validate="m:1",
    )
    # grab the most recent plant record
    all_plants = (
        all_plants.sort_values(["report_year"], ascending=False)
        .loc[
            :,
            [
                "utility_id_ferc1",
                "utility_name_ferc1",
                "plant_name_ferc1",
                "utility_id_ferc1_dbf",
                "utility_id_ferc1_xbrl",
                "capacity_mw",
                "report_year",
                "plant_table",
            ],
        ]
        .drop_duplicates(["utility_id_ferc1", "plant_name_ferc1"])
        .sort_values(["utility_id_ferc1", "plant_name_ferc1"])
    )
    return all_plants


###############################
# Unmapped plants and utilities
###############################
def get_missing_ids(
    ids_left: pd.DataFrame,
    ids_right: pd.DataFrame,
    id_cols: list[str],
) -> pd.Index:
    """Identify IDs that are missing from the left df but show up in the right df.

    Args:
        ids_left: table which contains ``id_cols`` to be used as left table in join.
        ids_right: table which contains ``id_cols`` to be used as left table in join.
        id_cols: list of ID column(s)

    Return:
        index of unique values in ``id_cols`` that exist in ``ids_right`` but not
        ``ids_left``.
    """
    ids_left = ids_left.set_index(id_cols)
    ids_right = ids_right.set_index(id_cols)
    return ids_right.index.difference(ids_left.index)


def label_missing_ids_for_manual_mapping(
    missing_ids: pd.Index, label_df: pd.DataFrame
) -> pd.DataFrame:
    """Label unmapped IDs for manual mapping."""
    # the index name for single indexes are accessed differently than for multi-indexes
    return label_df.set_index(missing_ids.name or missing_ids.names).loc[missing_ids]


def label_plants_eia(
    out_eia__yearly_plants: pd.DataFrame,
    out_eia__yearly_generators: pd.DataFrame,
) -> pd.DataFrame:
    """Label plants with columns helpful in manual mapping."""
    # generator table for capacity
    plant_capacity = (
        out_eia__yearly_generators.groupby(
            ["plant_id_eia", "report_date"], as_index=False
        )[["capacity_mw"]]
        .sum(min_count=1)
        .pipe(apply_pudl_dtypes, field_namespace="eia")
    )
    plants_w_capacity = (
        out_eia__yearly_plants.merge(
            plant_capacity,
            on=["plant_id_eia", "report_date"],
            how="outer",
            validate="1:1",
        )
        .assign(link_to_ferc1=lambda x: x.capacity_mw >= MIN_PLANT_CAPACITY_MW)
        .sort_values(["report_date"], ascending=False)
        .loc[
            :,
            [
                "plant_id_eia",
                "plant_name_eia",
                "utility_id_eia",
                "utility_name_eia",
                "link_to_ferc1",
                "state",
                "capacity_mw",
            ],
        ]
        .drop_duplicates(subset=["plant_id_eia"])
    )
    return plants_w_capacity


def label_utilities_ferc1_dbf(
    core_pudl__assn_ferc1_dbf_pudl_utilities: pd.DataFrame,
    util_ids_ferc1_raw_dbf: pd.DataFrame,
) -> pd.DataFrame:
    """Get the DBF FERC1 utilities with their names."""
    return core_pudl__assn_ferc1_dbf_pudl_utilities.merge(
        util_ids_ferc1_raw_dbf, how="outer", on="utility_id_ferc1_dbf"
    )


def label_utilities_ferc1_xbrl(
    core_pudl__assn_ferc1_xbrl_pudl_utilities: pd.DataFrame,
    util_ids_ferc1_raw_xbrl: pd.DataFrame,
) -> pd.DataFrame:
    """Get the XBRL FERC1 utilities with their names."""
    return core_pudl__assn_ferc1_xbrl_pudl_utilities.merge(
        util_ids_ferc1_raw_xbrl, how="outer", on="utility_id_ferc1_xbrl"
    )


def get_utility_most_recent_capacity(
    core_eia860__scd_generators: pd.DataFrame,
) -> pd.Series:
    """Calculate total generation capacity by utility in most recent reported year."""
    gen_caps = core_eia860__scd_generators[
        ["utility_id_eia", "capacity_mw", "report_date"]
    ]

    most_recent_gens_idx = (
        gen_caps.groupby("utility_id_eia")["report_date"].transform("max")
        == gen_caps["report_date"]
    )
    most_recent_gens = gen_caps.loc[most_recent_gens_idx]
    utility_caps = most_recent_gens.groupby("utility_id_eia")["capacity_mw"].sum()
    return utility_caps


def get_core_eia923_plant_id_tables() -> tuple[str, ...]:
    """Get the names of core_eia923 tables that contain plant_id_eia.

    This is a purely metadata-based lookup (no data is read) so it can be used at
    Dagster asset-definition time to build a dynamic set of upstream dependencies.
    """
    pudl_pkg = Package.from_resource_ids()
    return tuple(
        sorted(
            r.name
            for r in pudl_pkg.resources
            if "core_eia923" in r.name
            and "plant_id_eia" in [field.name for field in r.schema.fields]
        )
    )


def get_core_eia923_plant_ids(eia923_dfs: dict[str, pd.DataFrame]) -> set:
    """Compile Plant IDs for all plants that appear in core EIA-923 tables.

    Args:
        eia923_dfs: mapping of table name to DataFrame for every table named by
            :func:`get_core_eia923_plant_id_tables`.
    """
    all_plant_ids = set()
    for df in eia923_dfs.values():
        all_plant_ids.update(df["plant_id_eia"].unique())
    return all_plant_ids


def get_util_ids_eia_unmapped(
    out_eia__yearly_utilities: pd.DataFrame,
    out_eia__yearly_generators: pd.DataFrame,
    utilities_eia_mapped: pd.DataFrame,
    eia923_plant_ids: set,
    util_recent_cap: pd.Series,
) -> pd.DataFrame:
    """Get a list of all the EIA Utilities in the PUDL DB without PUDL IDs.

    Identify any EIA Utility that appears in the data but does not have a
    utility_id_pudl associated with it in our ID mapping spreadsheet. Label some of
    those utilities for potential linkage to FERC 1 utilities, but only if they have
    plants which report data somewhere in the EIA-923 data tables. For those utilities
    that do have plants reporting in EIA-923, sum up the total capacity of all of their
    plants and include that in the output dataframe so that we can effectively
    prioritize mapping them.

    Args:
        out_eia__yearly_utilities: the output EIA utilities table.
        out_eia__yearly_generators: the output EIA generators table.
        utilities_eia_mapped: the core_pudl__assn_eia_pudl_utilities glue table.
        eia923_plant_ids: set of all plant_id_eia values that appear in the core
            EIA-923 tables, from :func:`get_core_eia923_plant_ids`.
        util_recent_cap: total generation capacity by utility in the most recent
            reported year, from :func:`get_utility_most_recent_capacity`.
    """
    utilities_eia_db = out_eia__yearly_utilities[
        ["utility_id_eia", "utility_name_eia"]
    ].drop_duplicates(["utility_id_eia"])
    unmapped_utils_eia_index = get_missing_ids(
        utilities_eia_mapped, utilities_eia_db, id_cols=["utility_id_eia"]
    )

    # Get the most recent total capacity for the unmapped utils.
    utilities_eia_db = utilities_eia_db.set_index(["utility_id_eia"])
    unmapped_utils_eia = utilities_eia_db.loc[unmapped_utils_eia_index]

    unmapped_utils_eia = pd.merge(
        unmapped_utils_eia,
        util_recent_cap,
        left_index=True,
        right_index=True,
        how="left",
    )

    utils_with_plants = (
        out_eia__yearly_generators.loc[:, ["utility_id_eia", "plant_id_eia"]]
        .drop_duplicates()
        .dropna()
    )
    utils_with_data_in_eia923 = utils_with_plants.loc[
        utils_with_plants["plant_id_eia"].isin(eia923_plant_ids), "utility_id_eia"
    ].to_frame()

    # Most unmapped utilities have no EIA 923 data and so don't need to be linked:
    unmapped_utils_eia["link_to_ferc1"] = False
    # Any utility ID that's both unmapped and has EIA 923 data should get linked:
    idx_to_link = unmapped_utils_eia.index.intersection(
        pd.Index(utils_with_data_in_eia923["utility_id_eia"])
    )
    unmapped_utils_eia.loc[idx_to_link, "link_to_ferc1"] = True

    unmapped_utils_eia = unmapped_utils_eia.sort_values(
        by="capacity_mw", ascending=False
    )

    return unmapped_utils_eia


#################
# Glue Tables ETL
#################
def glue(ferc1: bool = False, eia: bool = False):
    """Generates a dictionary of dataframes for glue tables between FERC1, EIA.

    That data is primarily stored in the plant_output and
    utility_output tabs of package_data/glue/pudl_id_mapping.xlsx in the
    repository. There are a total of seven relations described in this data:

        - utilities: Unique id and name for each utility for use across the
          PUDL DB.
        - plants: Unique id and name for each plant for use across the PUDL DB.
        - core_pudl__assn_eia_pudl_utilities: EIA operator ids and names attached to a PUDL
          utility id.
        - core_pudl__assn_eia_pudl_plants: EIA plant ids and names attached to a PUDL plant id.
        - utilities_ferc: FERC respondent ids & names attached to a PUDL
          utility id.
        - plants_ferc: A combination of FERC plant names and respondent ids,
          associated with a PUDL plant ID. This is necessary because FERC does
          not provide plant ids, so the unique plant identifier is a
          combination of the respondent id and plant name.
        - core_pudl__assn_utilities_plants: An association table which describes which plants
          have relationships with what utilities. If a record exists in this
          table then combination of PUDL utility id & PUDL plant id does have
          an association of some kind. The nature of that association is
          somewhat fluid, and more scrutiny will likely be required for use in
          analysis.

    Presently, the 'glue' tables are a very basic piece of infrastructure for
    the PUDL DB, because they contain the primary key fields for utilities and
    plants in FERC1.

    Args:
        ferc1: Are we ingesting FERC Form 1 data?
        eia: Are we ingesting EIA data?

    Returns:
        A dictionary of glue table DataFrames.
    """
    # ferc glue tables are structurally entity tables w/ foreign key
    # relationships to ferc datatables, so we need some of the eia/ferc 'glue'
    # even when only ferc is ingested into the database.

    # We need to standardize plant names -- same capitalization and no leading
    # or trailing white space... since this field is being used as a key in
    # many cases. This also needs to be done any time plant_name is pulled in
    # from other tables.
    plant_map = get_plant_map()

    core_pudl__entity_plants_pudl = (
        plant_map.loc[:, ["plant_id_pudl", "plant_name_pudl"]]
        .drop_duplicates("plant_id_pudl")
        .dropna(how="all")
    )
    core_pudl__assn_eia_pudl_plants = (
        plant_map.loc[:, ["plant_id_eia", "plant_name_eia", "plant_id_pudl"]]
        .drop_duplicates("plant_id_eia")
        .dropna(subset=["plant_id_eia"])
    )
    core_pudl__assn_ferc1_pudl_plants = (
        plant_map.loc[:, ["plant_name_ferc1", "utility_id_ferc1", "plant_id_pudl"]]
        .drop_duplicates(["plant_name_ferc1", "utility_id_ferc1"])
        .dropna(subset=["utility_id_ferc1", "plant_name_ferc1"])
    )

    utility_map_pudl = get_utility_map_pudl()
    core_pudl__entity_utilities_pudl = (
        utility_map_pudl.loc[:, ["utility_id_pudl", "utility_name_pudl"]]
        .drop_duplicates("utility_id_pudl")
        .dropna(how="all")
    )
    core_pudl__assn_eia_pudl_utilities = (
        utility_map_pudl.loc[
            :, ["utility_id_eia", "utility_name_eia", "utility_id_pudl"]
        ]
        .drop_duplicates(["utility_id_pudl", "utility_id_eia"])
        .dropna(subset=["utility_id_eia"])
    )
    core_pudl__assn_ferc1_pudl_utilities = (
        utility_map_pudl.loc[
            :, ["utility_id_ferc1", "utility_name_ferc1", "utility_id_pudl"]
        ]
        .drop_duplicates(["utility_id_pudl", "utility_id_ferc1"])
        .dropna(subset=["utility_id_ferc1"])
    )

    utility_map_ferc1 = get_utility_map_ferc1()
    core_pudl__assn_ferc1_dbf_pudl_utilities = (
        utility_map_ferc1.loc[:, ["utility_id_ferc1", "utility_id_ferc1_dbf"]]
        .drop_duplicates("utility_id_ferc1_dbf")
        .dropna(subset=["utility_id_ferc1_dbf"])
    )
    core_pudl__assn_ferc1_xbrl_pudl_utilities = (
        utility_map_ferc1.loc[:, ["utility_id_ferc1", "utility_id_ferc1_xbrl"]]
        .drop_duplicates("utility_id_ferc1_xbrl")
        .dropna(subset=["utility_id_ferc1_xbrl"])
    )

    # Now we need to create a table that indicates which plants are associated
    # with every utility.

    # These dataframes map our plant_id to FERC respondents and EIA
    # operators -- the equivalents of our "utilities"
    plants_utilities_ferc1 = plant_map.loc[
        :, ["plant_id_pudl", "utility_id_ferc1"]
    ].dropna(subset=["utility_id_ferc1"])
    plants_utilities_eia = plant_map.loc[:, ["plant_id_pudl", "utility_id_eia"]].dropna(
        subset=["utility_id_eia"]
    )

    # Here we treat the dataframes like database tables, and join on the
    # FERC respondent_id and EIA operator_id, respectively.
    # Now we can concatenate the two dataframes, and get rid of all the columns
    # except for plant_id and utility_id (which determine the  utility to plant
    # association), and get rid of any duplicates or lingering NaN values...
    core_pudl__assn_utilities_plants = pd.concat(
        [
            pd.merge(
                core_pudl__assn_eia_pudl_utilities,
                plants_utilities_eia,
                on="utility_id_eia",
            ),
            pd.merge(
                core_pudl__assn_ferc1_pudl_utilities,
                plants_utilities_ferc1,
                on="utility_id_ferc1",
            ),
        ],
        sort=True,
    )

    core_pudl__assn_utilities_plants = (
        core_pudl__assn_utilities_plants.loc[:, ["plant_id_pudl", "utility_id_pudl"]]
        .dropna()
        .drop_duplicates()
    )

    # At this point there should be at most one row in each of these data
    # frames with NaN values after we drop_duplicates in each. This is because
    # there will be some plants and utilities that only exist in FERC, or only
    # exist in EIA, and while they will have PUDL IDs, they may not have
    # FERC/EIA info (and it'll get pulled in as NaN)
    # Is this check still meaningful with all the EIA plants and utilities that
    # we're harvesting IDs for, with no names?
    for df, df_n in zip(
        [
            core_pudl__assn_eia_pudl_plants,
            core_pudl__assn_ferc1_pudl_plants,
            core_pudl__assn_eia_pudl_utilities,
            core_pudl__assn_ferc1_pudl_utilities,
        ],
        ["plants_eia", "plants_ferc1", "utilities_eia", "utilities_ferc1"],
        strict=True,
    ):
        if df[pd.isnull(df).any(axis="columns")].shape[0] > 1:
            logger.warning(
                f"FERC to EIA glue breaking in {df_n}. There are too many null "
                "fields. Check the mapping spreadsheet."
            )
        df = df.dropna()

    # Before we start inserting records into the database, let's do some basic
    # sanity checks to ensure that it's (at least kind of) clean.
    # INSERT SANITY HERE

    # Any FERC respondent_id that appears in core_pudl__assn_ferc1_pudl_plants must also exist in
    # core_pudl__assn_ferc1_pudl_utilities:
    # INSERT MORE SANITY HERE

    glue_dfs = {
        "core_pudl__entity_plants_pudl": core_pudl__entity_plants_pudl,
        "core_pudl__entity_utilities_pudl": core_pudl__entity_utilities_pudl,
        "core_pudl__assn_ferc1_pudl_plants": core_pudl__assn_ferc1_pudl_plants,
        "core_pudl__assn_ferc1_pudl_utilities": core_pudl__assn_ferc1_pudl_utilities,
        "core_pudl__assn_ferc1_dbf_pudl_utilities": core_pudl__assn_ferc1_dbf_pudl_utilities,
        "core_pudl__assn_ferc1_xbrl_pudl_utilities": core_pudl__assn_ferc1_xbrl_pudl_utilities,
        "core_pudl__assn_eia_pudl_plants": core_pudl__assn_eia_pudl_plants,
        "core_pudl__assn_eia_pudl_utilities": core_pudl__assn_eia_pudl_utilities,
        "core_pudl__assn_utilities_plants": core_pudl__assn_utilities_plants,
    }

    return glue_dfs
