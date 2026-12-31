"""A collection of denormalized EIA assets."""

import pandas as pd
from dagster import Field, asset

import pudl.logging_helpers
from pudl.helpers import organize_cols
from pudl.transform.eia import occurrence_consistency
from pudl.transform.eia861 import add_backfilled_ba_code_column

logger = pudl.logging_helpers.get_logger(__name__)


@asset(io_manager_key="parquet_io_manager", compute_kind="Python")
def out_eia__yearly_utilities(
    core_eia__entity_utilities: pd.DataFrame,
    core_eia860__scd_utilities: pd.DataFrame,
    core_pudl__assn_eia_pudl_utilities: pd.DataFrame,
) -> pd.DataFrame:
    """Pull all fields from the EIA Utilities table.

    Args:
        core_eia__entity_utilities: EIA utility entity table.
        core_eia860__scd_utilities: EIA 860 annual utility table.
        core_pudl__assn_eia_pudl_utilities: Associations between EIA utilities and pudl utility IDs.

    Returns:
        A DataFrame containing utility attributes from EIA Forms 860 and 923.
    """
    core_pudl__assn_eia_pudl_utilities = core_pudl__assn_eia_pudl_utilities[
        ["utility_id_eia", "utility_id_pudl"]
    ]
    out_df = pd.merge(
        core_eia__entity_utilities,
        core_eia860__scd_utilities,
        how="left",
        on=["utility_id_eia"],
    )
    out_df = pd.merge(
        out_df, core_pudl__assn_eia_pudl_utilities, how="left", on=["utility_id_eia"]
    )
    out_df = out_df.assign(report_date=lambda x: pd.to_datetime(x.report_date)).dropna(
        subset=["report_date", "utility_id_eia"]
    )
    first_cols = [
        "report_date",
        "utility_id_eia",
        "utility_id_pudl",
        "utility_name_eia",
    ]
    out_df = organize_cols(out_df, first_cols)
    return out_df


@asset(io_manager_key="parquet_io_manager", compute_kind="Python")
def out_eia__yearly_plants(
    core_eia__entity_plants: pd.DataFrame,
    core_eia860__scd_plants: pd.DataFrame,
    core_pudl__assn_eia_pudl_plants: pd.DataFrame,
    core_pudl__assn_eia_pudl_utilities: pd.DataFrame,
) -> pd.DataFrame:
    """Pull all fields from the EIA Plants tables.

    Args:
        core_eia__entity_plants: EIA plant entity table.
        core_eia860__scd_plants: EIA 860 annual plant attribute table.
        core_pudl__assn_eia_pudl_plants: Associations between EIA plants and pudl utility IDs.
        core_pudl__assn_eia_pudl_utilities: EIA utility ID table.

    Returns:
        A DataFrame containing plant attributes from EIA Forms 860 and 923
    """
    core_eia860__scd_plants = core_eia860__scd_plants.assign(
        report_date=lambda x: pd.to_datetime(x.report_date)
    )

    core_pudl__assn_eia_pudl_plants = core_pudl__assn_eia_pudl_plants[
        ["plant_id_eia", "plant_id_pudl"]
    ]

    out_df = (
        pd.merge(
            core_eia__entity_plants,
            core_eia860__scd_plants,
            how="left",
            on=["plant_id_eia"],
        )
        .merge(core_pudl__assn_eia_pudl_plants, how="left", on=["plant_id_eia"])
        .merge(core_pudl__assn_eia_pudl_utilities, how="left", on=["utility_id_eia"])
        .dropna(subset=["report_date", "plant_id_eia"])
        .pipe(fill_in_missing_ba_codes)
    )
    return out_df


@asset(
    config_schema={
        "fill_tech_desc": Field(
            bool,
            default_value=True,
            description=(
                "If True, backfill missing values of generator technology_description."
            ),
        ),
        "unit_ids": Field(
            bool,
            default_value=False,
            description=(
                "If True, use experimental heuristic methods to infer a more complete "
                "set of EIA generation unit IDs. This is not yet ready for prime time."
            ),
        ),
    },
    compute_kind="Python",
)
def _out_eia__yearly_generators(
    context,
    core_eia860__scd_generators: pd.DataFrame,
    core_eia__entity_generators: pd.DataFrame,
    core_eia__entity_plants: pd.DataFrame,
    _out_eia__plants_utilities: pd.DataFrame,
    core_eia860__assn_boiler_generator: pd.DataFrame,
) -> pd.DataFrame:
    """Pull all fields from the EIA Utilities table.

    Args:
        context: A Dagster context object.
        core_eia860__scd_generators: EIA 860 annual generator table.
        core_eia__entity_generators: EIA generators entity table.
        core_eia__entity_plants: EIA plant entity table.
        _out_eia__plants_utilities: Denormalized plant_utility EIA ID table.
        core_eia860__assn_boiler_generator: Associations between EIA boiler and generator IDs.

    Returns:
        A DataFrame containing all the fields of the EIA 860 Utilities table.
    """
    # Almost all the info we need will come from here.
    out_df = pd.merge(
        core_eia860__scd_generators,
        core_eia__entity_generators,
        how="left",
        on=["plant_id_eia", "generator_id"],
    )

    # If any generator data is completely empty, drop it.
    # These are a handful of known generators that originate from harvesting the plant and
    # generator IDs found in the plant_id_eia_direct_support_x and
    # generator_id_direct_support_x in EIA 860 energy storage tables, in
    # order to enable foreign key relationships with these columns.
    # They do not show up in any other tables and thus lack data in all columns.
    # For more, see issue #3695 and PR #3699.
    empty_generator_ids = pd.MultiIndex.from_tuples(
        [
            (1, "CFCPV"),
            (1, "HB2PV"),
            (1, "LUNPV"),
            (1, "MIDPV"),
            (1, "RDYPV"),
            (1, "TE1PV"),
            (9170, "3093"),
            (34516, "SOL1"),
            (56951, "VESTA"),
            (57151, "1"),
            (57991, "PV2"),
            (58644, "All"),
            (60441, "1"),
            (60797, "61168"),
            (61153, "61552"),
            (61169, "60798"),
            (61716, "26"),
            (61720, "30"),
            (61722, "32"),
            (61752, "49"),
            (61807, "66"),
            (62355, "2WPSO"),
            (62652, "63359"),
            (62760, "SONRI"),
            (62975, "SYNLB"),
            (63210, "SAINT"),
            (63506, "63243"),
            (63541, "63257"),
            (64094, "PBS0L"),
            (64182, "PRAPV"),
            (64245, "90FIB"),
            (64246, "99MTB"),
            (64436, "WLB"),
            (64876, "OHAMP"),
            (64947, "GEN02"),
            (64966, "GEN1"),
            (64996, "ARCPV"),
            (65084, "ELDPV"),
            (65550, "63843"),
            (65550, "64921"),
            (65550, "65789"),
            (66574, "USFL"),
            (65647, "GEN1"),
            (65859, "GEN03"),
            (66502, "FWSOL"),
            (66147, "5653"),
            (66222, "61194"),
            (66394, "GEN01"),
            (66502, "FWSOL"),
            (66821, "7137"),
            (66890, "63137"),
            (66897, "ALBPV"),
            (67295, "3658"),
            (67744, "RS1"),
            (68239, "C234B"),
            (68609, "16501"),
            (69056, "CBCBA"),
            (69312, "ECHEB"),
            (37538, "PV1"),
            (59525, "W8785"),
            (67351, "WIL2B"),  # spellchecker:ignore
            (68307, "Matad"),
            (68308, "WolfB"),
            (68309, "SunB"),
            (68310, "IrisB"),
            (68311, "TwinB"),
            (68313, "MayB"),
            (68314, "IssaP"),
            (68957, "LBRPV"),
            (69312, "EcheB"),
            (69712, "162C"),
        ]
    )
    non_null_cols = [
        "report_date",
        "plant_id_eia",
        "generator_id",
        "fuel_type_count",
    ]  # Columns that will have values

    # Get all rows where all other columns have an NA value.
    all_null_gens = out_df[
        out_df[[col for col in out_df.columns if col not in non_null_cols]]
        .isnull()
        .all(axis=1)
    ]

    # Check to see if any generators are null but not in the expected list
    unexpected_gens = all_null_gens.set_index(
        ["plant_id_eia", "generator_id"]
    ).index.difference(empty_generator_ids)
    if not unexpected_gens.empty:
        raise ValueError(
            f"Got unexpected all-null generators:\n{unexpected_gens}\nCheck the expected_generator_id list in _out_eia__yearly_generators."
        )

    out_df = out_df.drop(all_null_gens.index)

    # Add core entity data about EIA plants
    out_df = pd.merge(
        out_df,
        core_eia__entity_plants,
        how="left",
        on=["plant_id_eia"],
    )

    out_df["report_date"] = pd.to_datetime(out_df.report_date)

    # Bring in some generic plant & utility information:
    pu_eia = _out_eia__plants_utilities.drop(
        ["plant_name_eia", "utility_id_eia", "data_maturity"], axis="columns"
    )
    out_df = pd.merge(out_df, pu_eia, on=["report_date", "plant_id_eia"], how="left")

    # unit_id_pudl comes from core_eia860__scd_generators, which also covers
    # boilerless generators; the BGA table only contributes bga_source.
    out_df = merge_bga_source(out_df, core_eia860__assn_boiler_generator)

    # In order to be able to differentiate between single and multi-fuel
    # plants, we need to count how many different simple energy sources there
    # are associated with plant's generators. This allows us to do the simple
    # lumping of an entire plant's fuel & generation if its primary fuels
    # are homogeneous, and split out fuel & generation by fuel if it is
    # hetereogeneous.
    ft_count = (
        out_df[["plant_id_eia", "fuel_type_code_pudl", "report_date"]]
        .drop_duplicates()
        .groupby(["plant_id_eia", "report_date"])
        .count()
    )
    ft_count = ft_count.reset_index()
    ft_count = ft_count.rename(columns={"fuel_type_code_pudl": "fuel_type_count"})
    out_df = pd.merge(
        out_df, ft_count, how="left", on=["plant_id_eia", "report_date"]
    ).dropna(subset=["report_date", "plant_id_eia", "generator_id"])

    if context.op_config["unit_ids"]:
        logger.info("Assigning generation unit IDs using experimental methods.")
        out_df = assign_unit_ids(out_df)

    if context.op_config["fill_tech_desc"]:
        logger.info("Backfilling generator technology descriptions.")
        out_df = fill_generator_technology_description(out_df)

    first_cols = [
        "report_date",
        "plant_id_eia",
        "plant_id_pudl",
        "plant_name_eia",
        "utility_id_eia",
        "utility_id_pudl",
        "utility_name_eia",
        "generator_id",
    ]

    # Re-arrange the columns for easier readability:
    out_df = organize_cols(out_df, first_cols).sort_values(
        ["report_date", "plant_id_eia", "generator_id"]
    )
    return out_df


@asset(io_manager_key="parquet_io_manager", compute_kind="Python")
def out_eia__yearly_boilers(
    core_eia860__scd_boilers: pd.DataFrame,
    core_eia__entity_boilers: pd.DataFrame,
    core_eia__entity_plants: pd.DataFrame,
    _out_eia__plants_utilities: pd.DataFrame,
    core_eia860__assn_boiler_generator: pd.DataFrame,
) -> pd.DataFrame:
    """Pull all fields reported in the EIA boilers tables.

    Merge in other useful fields including the latitude & longitude of the
    plant that the boilers are part of, canonical plant & operator names and
    the PUDL IDs of the plant and operator, for merging with other PUDL data
    sources.

    Arguments:
        core_eia860__scd_boilers: EIA 860 annual boiler table.
        core_eia__entity_boilers: EIA boiler entity table.
        core_eia__entity_plants: EIA plant entity table.
        _out_eia__plants_utilities: Denormalized plant_utility EIA ID table.
        core_eia860__assn_boiler_generator: Associations between EIA boiler and generator IDs.

    Returns:
        A DataFrame containing boiler attributes from EIA 860.
    """
    out_df = pd.merge(
        core_eia860__scd_boilers,
        core_eia__entity_plants,
        how="left",
        on=["plant_id_eia"],
    )

    out_df = pd.merge(
        out_df, core_eia__entity_boilers, how="left", on=["plant_id_eia", "boiler_id"]
    )

    out_df["report_date"] = pd.to_datetime(out_df.report_date)

    # Bring in some generic plant & utility information:
    out_df = pd.merge(
        out_df,
        _out_eia__plants_utilities.drop(
            ["plant_name_eia", "data_maturity"], axis="columns"
        ),
        on=["report_date", "plant_id_eia"],
        how="left",
    )

    # Merge in the unit_id_pudl assigned to each boiler in the BGA process
    # Pull the BGA table and make it unit-boiler only:
    out_df = pd.merge(
        out_df,
        core_eia860__assn_boiler_generator[
            [
                "report_date",
                "plant_id_eia",
                "boiler_id",
                "unit_id_pudl",
            ]
        ].drop_duplicates(),
        on=["report_date", "plant_id_eia", "boiler_id"],
        how="left",
        validate="m:1",
    )

    first_cols = [
        "report_date",
        "plant_id_eia",
        "plant_id_pudl",
        "plant_name_eia",
        "utility_id_eia",
        "utility_id_pudl",
        "utility_name_eia",
        "boiler_id",
    ]

    # Re-arrange the columns for easier readability:
    out_df = organize_cols(out_df, first_cols).sort_values(
        ["report_date", "plant_id_eia", "boiler_id"]
    )
    return out_df


@asset(compute_kind="Python")
def _out_eia__plants_utilities(
    out_eia__yearly_plants: pd.DataFrame,
    out_eia__yearly_utilities: pd.DataFrame,
) -> pd.DataFrame:
    """Create a dataframe of plant and utility IDs and names from EIA 860.

    Returns a pandas dataframe with the following columns:
    - report_date (in which data was reported)
    - plant_name_eia (from EIA entity)
    - plant_id_eia (from EIA entity)
    - plant_id_pudl
    - utility_id_eia (from EIA860)
    - utility_name_eia (from EIA860)
    - utility_id_pudl

    Plant-years with no ``utility_id_eia`` are kept, with null utility columns, so
    that tables denormalized with this one don't lose their records. A plant's
    utility can be missing when EIA-860 reports conflicting operators that year, or
    when the plant reports to EIA-923 but not to EIA-860.

    Args:
        out_eia__yearly_plants: Denormalized EIA plants table.
        out_eia__yearly_utilities: Denormalized EIA utilities table.

    Returns:
        A DataFrame containing plant and utility IDs and names from EIA 860.
    """
    # Contains the one-to-one mapping of EIA plants to their operators
    core_pudl__assn_eia_pudl_plants = out_eia__yearly_plants.drop(
        [
            "utility_id_pudl",
            "city",
            "state",  # Avoid dupes in merge
            "zip_code",
            "street_address",
            "utility_name_eia",
        ],
        axis="columns",
    )

    # to avoid duplicate columns on the merge...
    out_df = pd.merge(
        core_pudl__assn_eia_pudl_plants,
        out_eia__yearly_utilities.drop(columns=["data_maturity"]),
        how="left",
        on=["report_date", "utility_id_eia"],
    )

    # This list determines what plant or utility level attributes are available for
    # inclusion in the denormalized generator tables. If there are additional fields
    # that get requested, add them here.
    out_df = out_df.loc[
        :,
        [
            "report_date",
            "plant_id_eia",
            "plant_name_eia",
            "plant_id_pudl",
            "utility_id_eia",
            "utility_name_eia",
            "utility_id_pudl",
            "balancing_authority_code_eia",
            "balancing_authority_name_eia",
            "data_maturity",
            "reporting_frequency_code_plant",
        ],
    ].dropna(subset=["report_date", "plant_id_eia"])
    return out_df


########################################################################################
# Helper functions for filling in missing values.
########################################################################################
def add_consistent_ba_code_column(plants: pd.DataFrame) -> pd.DataFrame:
    """Make a column containing each plant's most consistently reported BA code.

    Employ the harvesting function :func:`occurrence_consistency` which determines how
    consistent the values in a table are across all records within each plant. This
    function grabs only the values determined to be at least 70% consistent and merges
    them onto the plants table as a new column:
    ``balancing_authority_code_eia_consistent``
    """
    ba_code_consistent = occurrence_consistency(
        entity_idx=["plant_id_eia"],
        compiled_df=plants,
        col="balancing_authority_code_eia",
        cols_to_consit=["plant_id_eia"],
        strictness=0.7,
    )
    # grab only the code that is a candidate based on the consistency strictness test
    ba_code_consistent = (
        ba_code_consistent[ba_code_consistent.is_candidate][
            ["plant_id_eia", "balancing_authority_code_eia", "consistent_rate"]
        ]
        .rename(
            columns={"consistent_rate": "balancing_authority_code_eia_consistent_rate"}
        )
        .drop_duplicates()
    )

    plants = pd.merge(
        plants,
        ba_code_consistent,
        how="left",
        on=["plant_id_eia"],
        suffixes=("", "_consistent"),
    )
    plants_w_ba_codes = plants[plants.balancing_authority_code_eia_consistent.notnull()]
    logger.info(
        f"{len(plants_w_ba_codes) / len(plants):.1%} of plant records have consistently "
        "reported BA Codes"
    )
    return plants


def fill_in_missing_ba_codes(plants: pd.DataFrame) -> pd.DataFrame:
    """Fill in missing ``balancing_authority_code_eia`` values.

    Balancing authority codes did not begin being reported until 2013. This function
    fills in the old years with BA codes using two main methods:

    * Backfilling with the oldest reported BA code for each plant.
    * Backfilling with the most frequently reported BA code for each plant.

    We add a column to represent each of these two methodologies via
    :func:`add_backfilled_ba_code_column` and :func:`add_consistent_ba_code_column`.

    We know that the BA codes do change over time and are incorrectly reported at times.
    This means we can't simply :meth:`pd.fillna` using either the oldest or most
    consistently reported values. This function employs several filling methods based
    on our investigation of the data:

    * if the oldest code and the most consistent code are the same, use the
      consistent value (either would work!)
    * use the oldest code for plants that have ``SWPP`` (``Southwest Power Pool``)
      as their most consistent BA code because we know ``SWPP`` has acquired many
      smaller balancing authorities in recent years.
    * use the oldest code for plants that have ``NWMT`` (``NorthWestern Energy``)
      as  their most consistent BA code and ``WAUE``
      (``Western Area Power Administration``) as their oldest BA code.
    * use the oldest code for plants that have more than one year of older BA codes,
      using the assumption that more than one year of consistent old BA codes is not a
      reporting error.

    Args:
        plants: table of annual plant attributes, including
            ``balancing_authority_code_eia``
    """

    def log_current_ba_code_nulls(plants: pd.DataFrame, method_str: str) -> None:
        """Internal function to log progress on filling in BA codes.

        Args:
            plants: the current plants table to check
            method_str: A description of the method employed. This will be inserted into
                the log.
        """
        currently_null_len = len(plants[plants.balancing_authority_code_eia.isnull()])
        logger.info(
            f"{method_str}. {currently_null_len / len(plants):.1%} of records have no BA codes"
        )

    # add a column for each of our backfilling options
    plants = add_backfilled_ba_code_column(plants, by_cols=["plant_id_eia"]).pipe(
        add_consistent_ba_code_column
    )
    log_current_ba_code_nulls(
        plants=plants, method_str="Before any filling treatment has been applied"
    )
    # determine oldest year of BA codes before any filling in
    oldest_og_ba_code_date = min(
        plants[plants.balancing_authority_code_eia.notnull()].report_date
    )
    # when the backfilled code and the static code are the same, use either result
    plants.loc[
        (
            plants.balancing_authority_code_eia_bfilled
            == plants.balancing_authority_code_eia_consistent
        )
        & (plants.balancing_authority_code_eia.isnull()),
        "balancing_authority_code_eia",
    ] = plants.balancing_authority_code_eia_consistent

    log_current_ba_code_nulls(
        plants=plants,
        method_str="Backfilling and consistent value is the same. Filled w/ most consistent BA code",
    )
    # we know SWPP has done a ton of accumulation of smaller BA's
    plants.loc[
        (plants.balancing_authority_code_eia.isnull())
        & (plants.balancing_authority_code_eia_consistent == "SWPP"),
        "balancing_authority_code_eia",
    ] = plants.balancing_authority_code_eia_bfilled
    log_current_ba_code_nulls(
        plants, method_str="SWPP is most consistent value. Filled w/ oldest BA code"
    )
    # Several plants went from reporting a BA of WAUE (Western Area Power Administration
    # - Upper Great Plains East) to reporting a BA of NWMT (NorthWestern Energy (NWMT))
    # we believe this is not a reporting error and should be bfilled
    plants.loc[
        (plants.balancing_authority_code_eia.isnull())
        & (plants.balancing_authority_code_eia_consistent == "NWMT")
        & (plants.balancing_authority_code_eia_bfilled == "WAUE"),
        "balancing_authority_code_eia",
    ] = plants.balancing_authority_code_eia_bfilled
    log_current_ba_code_nulls(
        plants, method_str="NWMT is most consistent value. Filled w/ oldest BA code"
    )
    # bfill where there is more than one old BA code.
    # add a one-year shifted ba code
    plants.loc[:, "balancing_authority_code_eia_shifted"] = plants.groupby(
        ["plant_id_eia"]
    )[["balancing_authority_code_eia"]].shift(periods=1)
    # all the plants where the oldest BA year has the same ba code as the oldest year +1
    two_year_old_ba_code_plant_ids = plants[
        (
            plants.balancing_authority_code_eia
            == plants.balancing_authority_code_eia_shifted
        )
        & (plants.report_date == oldest_og_ba_code_date)
    ].plant_id_eia.unique()

    plants.loc[
        plants.balancing_authority_code_eia.isnull()
        & plants.plant_id_eia.isin(two_year_old_ba_code_plant_ids),
        "balancing_authority_code_eia",
    ] = plants.balancing_authority_code_eia_bfilled

    log_current_ba_code_nulls(
        plants,
        method_str="Two or more years of oldest BA code. Filled w/ oldest BA code",
    )
    return plants.drop(
        columns=[
            "balancing_authority_code_eia_consistent",
            "balancing_authority_code_eia_bfilled",
            "balancing_authority_code_eia_shifted",
        ]
    )


def fill_generator_technology_description(gens_df: pd.DataFrame) -> pd.DataFrame:
    """Fill in missing ``technology_description`` based by unique mapping & backfilling.

    Prior to 2014, the EIA 860 did not report ``technology_description``.

    This function fills in missing values are then filled in using the consistent,
    unique mappings that are observed between ``energy_source_code_1``,
    ``prime_mover_code`` and ``technology_type`` across all years and generators.

    Then function backfills those early years within groups defined by ``plant_id_eia``,
    ``generator_id``, ``energy_source_code_1`` and ``prime_mover_code``.

    As a result, more than 95% of all generator records end up having a
    ``technology_description`` associated with them.

    Args:
        gens_df: A core_eia860__scd_generators dataframe containing at least the columns
            ``report_date``, ``plant_id_eia``, ``generator_id``,
            ``energy_source_code_1``, and ``technology_description``.

    Returns:
        A copy of the input dataframe, with ``technology_description`` filled in.
    """
    nrows_orig = len(gens_df)
    out_df = gens_df

    # Fill in missing technology_descriptions with unique correspondences
    # between energy_source_code_1 and prime_mover_code when there has always
    # been a unique map between ESC/PM and technology_description
    esc_pm_to_tech = (
        out_df.loc[
            :, ["energy_source_code_1", "prime_mover_code", "technology_description"]
        ]
        .dropna(how="any")  # if anything is null, we can't use it, so drop
        .drop_duplicates(keep="first")  # keep one of each (doesn't matter which)
        .drop_duplicates(  # if there are any duplicates w/in esc/pm combo.. it's gotta go
            subset=["energy_source_code_1", "prime_mover_code"], keep=False
        )
    )

    no_tech_mask = out_df.technology_description.isnull()
    has_tech = out_df[~no_tech_mask]
    no_tech = pd.merge(
        out_df[no_tech_mask].drop(columns=["technology_description"]),
        esc_pm_to_tech,
        on=["energy_source_code_1", "prime_mover_code"],
        how="left",
        validate="m:1",
    )
    out_df = pd.concat([has_tech, no_tech]).reset_index(drop=True)

    # Backfill within generator-energy_source groups:
    out_df["technology_description"] = (
        out_df.sort_values("report_date")
        .groupby(
            ["plant_id_eia", "generator_id", "energy_source_code_1", "prime_mover_code"]
        )
        .technology_description.bfill()
    )

    assert len(out_df) == nrows_orig  # nosec: B101

    # Assert that at least 95 percent of tech desc rows are filled in
    pct_cov = out_df.technology_description.count() / out_df.technology_description.size
    logger.info(f"Filled technology_type coverage now at {pct_cov:.1%}")
    pct_val = 0.95
    if pct_cov < pct_val:
        raise AssertionError(
            f"technology_description filling no longer covering {pct_val:.0%}"
        )

    return out_df


def merge_bga_source(
    gens: pd.DataFrame, core_eia860__assn_boiler_generator: pd.DataFrame
) -> pd.DataFrame:
    """Merge ``bga_source`` onto generators, checking ``unit_id_pudl`` agrees.

    ``gens`` already carries ``unit_id_pudl`` from
    :ref:`core_eia860__scd_generators`, which covers boilerless generators that
    :ref:`core_eia860__assn_boiler_generator` can't represent (see
    `#5778 <https://github.com/catalyst-cooperative/pudl/issues/5778>`__). Both
    tables' ``unit_id_pudl`` come from the same graph computation in
    :func:`pudl.transform.eia._assign_unit_ids_from_bga_graph`, so wherever the BGA
    table has a value for a generator-year, the two must be identical. We check that
    instead of silently keeping one copy, so the tables can't drift apart unnoticed.

    Args:
        gens: generator-year records with ``report_date``, ``plant_id_eia``,
            ``generator_id`` and ``unit_id_pudl`` columns.
        core_eia860__assn_boiler_generator: the boiler generator association table.

    Returns:
        ``gens`` with a ``bga_source`` column added.

    Raises:
        AssertionError: if any generator-year's ``unit_id_pudl`` in the BGA table
            differs from (or is missing in) ``gens``.
    """
    idx_gens = ["report_date", "plant_id_eia", "generator_id"]
    bga_gens = core_eia860__assn_boiler_generator.loc[
        :, idx_gens + ["unit_id_pudl", "bga_source"]
    ].drop_duplicates()
    gens = pd.merge(
        gens,
        bga_gens,
        on=idx_gens,
        how="left",
        validate="m:1",
        suffixes=("", "_bga"),
    )
    mismatched = gens.unit_id_pudl_bga.notna() & (
        gens.unit_id_pudl.ne(gens.unit_id_pudl_bga).fillna(True)
    )
    if mismatched.any():
        raise AssertionError(
            "unit_id_pudl in core_eia860__assn_boiler_generator disagrees with "
            f"core_eia860__scd_generators for {mismatched.sum()} generator-years:\n"
            f"{gens.loc[mismatched, idx_gens + ['unit_id_pudl', 'unit_id_pudl_bga']]}"
        )
    return gens.drop(columns="unit_id_pudl_bga")


#######################################################################################
# Experimental method of inferring more complete complete unit_id_pudl coverage.
# Eventually this should go into the boiler-generator-association process and these IDs
# should probably live in the BGA table with the other unit_id_pudl values derived from
# the BGA table and other heuristics.
#######################################################################################
def assign_unit_ids(gens_df: pd.DataFrame) -> pd.DataFrame:
    """Group generators into operational units using various heuristics.

    Splits a few columns off from the big generator dataframe and uses several
    heuristic functions to fill in missing unit_id_pudl values beyond those that
    are generated in the boiler generator association process. Then merges the
    new unit ID values back in to the generators dataframe.

    Args:
        gens_df: An EIA generator table. Must contain at least the columns:
            ``report_date``, ``plant_id_eia``, ``generator_id``, ``unit_id_pudl``,
            ``bga_source``, ``fuel_type_code_pudl``, ``prime_mover_code``.

    Returns:
        Returned dataframe should only vary from the input in that some NA values in the
        ``unit_id_pudl`` and ``bga_source`` columns have been filled in with real
        values.

    Raises:
        ValueError: If the input dataframe is missing required columns.
        ValueError: If any generator is associated with more than one unit_id_pudl.
        AssertionError: If row or column indices are changed.
        AssertionError: If pre-existing unit_id_pudl or bga_source values are altered.
        AssertionError: If contents of any other columns are altered at all.
    """
    required_cols = [
        "plant_id_eia",
        "generator_id",
        "report_date",
        "unit_id_pudl",
        "bga_source",
        "fuel_type_code_pudl",
        "prime_mover_code",
    ]
    if not set(required_cols).issubset(gens_df.columns):
        missing_cols = set(required_cols).difference(gens_df.columns)
        errstr = f"Input DataFrame missing required columns: {missing_cols}."
        raise ValueError(errstr)

    unit_ids = (
        gens_df.loc[:, required_cols]
        # Forward and back fill preexisting Unit IDs:
        .pipe(fill_unit_ids)
        # Assign Unit IDs to the CT+CA CC generators:
        .pipe(assign_cc_unit_ids)
        # For whole-combined cycle (CC) and single-shaft combined cycle (CS)
        # units, we give each generator their own unit ID. We do the same for
        # internal combustion and simple-cycle gas combustion turbines.
        .pipe(assign_single_gen_unit_ids, prime_mover_codes=["CC", "CS", "GT", "IC"])
        # Nuclear units don't report in core_eia923__monthly_boiler_fuel or core_eia923__monthly_generation
        # Their fuel consumption is reported as mmbtu in core_eia923__monthly_generation_fuel
        # Their net generation also only shows up in core_eia923__monthly_generation_fuel
        # The core_eia923__monthly_generation_fuel table records a "nuclear_unit_id" which
        # appears to be the same as the associated generator_id. However, we
        # can't use that as a unit_id_pudl since it might have a collision with
        # other already assigned unit_id_pudl values in the same plant for
        # generators with other fuel types. Thus we still need to assign them
        # a fuel-and-prime-mover based unit ID here. For now ALL nuclear plants
        # use steam turbines.
        .pipe(
            assign_single_gen_unit_ids,
            prime_mover_codes=["ST"],
            fuel_type_code_pudl="nuclear",
            label_prefix="nuclear",
        )
        # In these next 4 assignments, we lump together all steam turbine (ST)
        # generators that have a consistent simplified fuel_type_code_pudl
        # across all years within a given plant into the same unit, since we
        # won't be able to distinguish them in the core_eia923__monthly_generation_fuel
        # table. This will lump together solid fuels like BIT, LIG, SUB, PC etc.
        # under "coal".  There are a few cases in which a generator has truly
        # changed its fuel type, e.g. coal-to-gas conversions but these are
        # rare and insubstantial. They will not be assigned a Unit ID in this
        # process. Non-fuel steam generation is also left out (geothermal &
        # solar thermal)
        .pipe(
            assign_prime_fuel_unit_ids,
            prime_mover_code="ST",
            fuel_type_code_pudl="coal",
        )
        .pipe(
            assign_prime_fuel_unit_ids, prime_mover_code="ST", fuel_type_code_pudl="oil"
        )
        .pipe(
            assign_prime_fuel_unit_ids, prime_mover_code="ST", fuel_type_code_pudl="gas"
        )
        .pipe(
            assign_prime_fuel_unit_ids,
            prime_mover_code="ST",
            fuel_type_code_pudl="waste",
        )
        # Retain only the merge keys and output columns
        .loc[
            :,
            [
                "plant_id_eia",  # Merge key
                "generator_id",  # Merge key
                "report_date",  # Merge key
                "unit_id_pudl",  # Output column
                "bga_source",  # Output column
            ],
        ]
    )
    # Check that each generator is only ever associated with a single unit,
    # at least within the codes that we've just assigned -- the Unit IDs that
    # are based on the EIA boiler-generator-association or other matching
    # methods could legitimately specify different units for generators over
    # time -- which could impact the forward-/back-filled IDs as well:
    old_codes = list(gens_df.bga_source.unique()) + ["bfill_units", "ffill_units"]
    gens_have_unique_unit = (
        unit_ids[~unit_ids.bga_source.isin(old_codes)]
        .groupby(["plant_id_eia", "generator_id"])["unit_id_pudl"]
        .nunique()
        .le(1)  # nunique() == 0 when there are only NA values.
        .all()
    )
    if not gens_have_unique_unit:
        errstr = "Some generators are associated with more than one unit_id_pudl."
        raise ValueError(errstr)

    # Use natural composite primary key as the index
    gens_idx = ["plant_id_eia", "generator_id", "report_date"]
    unit_ids = unit_ids.set_index(gens_idx).sort_index()
    gens_df = gens_df.set_index(gens_idx).sort_index()

    # Check that our input DataFrame and unit IDs have identical row indices
    # This is a dumb hack b/c set_index() doesn't preserve index data types
    # under some circumstances, and so we have "object" and "int64" types
    # being used for plant_id_eia at this point, fml. Really this should just
    # be assert_index_equal() for the two df indices:
    pd.testing.assert_frame_equal(
        unit_ids.reset_index()[gens_idx], gens_df.reset_index()[gens_idx]
    )
    # Verify that anywhere out_df has a unit_id_pudl, it's identical in unit_ids
    pd.testing.assert_series_equal(
        gens_df.unit_id_pudl.dropna(),
        unit_ids.unit_id_pudl.loc[gens_df.unit_id_pudl.dropna().index],
    )
    # Verify that anywhere out_df has a bga_source, it's identical in unit_ids
    pd.testing.assert_series_equal(
        gens_df.bga_source.dropna(),
        unit_ids.bga_source.loc[gens_df.bga_source.dropna().index],
    )
    # We know that the indices are identical
    # We know that we aren't going to overwrite anything that isn't NA
    # Thus we should be able to just assign these values straight across.
    unit_cols = ["unit_id_pudl", "bga_source"]
    gens_df.loc[:, unit_cols] = unit_ids[unit_cols]

    return gens_df.reset_index()


def fill_unit_ids(gens_df: pd.DataFrame) -> pd.DataFrame:
    """Back and forward fill Unit IDs for each plant / gen combination.

    This routine assumes that the mapping of generators to units is constant
    over time, and extends those mappings into years where no boilers have
    been reported -- since in the BGA we can only connect generators to each
    other if they are both connected to a boiler.

    Prior to 2014, combined cycle units didn't report any "boilers" but in
    latter years, they have been given "boilers" that correspond to their
    generators, so that all of their fuel consumption is recorded alongside
    that of other types of generators.

    The bga_source field is set to "bfill_units" for those that were backfilled,
    and "ffill_units" for those that were forward filled.

    Note: We could back/forward fill the boiler IDs prior to the BGA process and
    we ought to get consistent units across all the years that are the same as
    what we fill in here. We could also back/forward fill boiler IDs and Unit
    IDs after the fact, and we *should* get the same result. this will address
    many currently "boilerless" CCNG units that use generator ID as boiler ID in
    the latter years. We could try and apply this more generally, but in cases
    of generator IDs that haven't been used as boiler IDs, it would break the
    foreign key relationship with the boiler table, unless we added them there
    too, which seems like too much deep muddling.

    Args:
        gens_df: An core_eia860__scd_generators dataframe, which must
            contain columns: report_date, plant_id_eia, generator_id,
            unit_id_pudl, bga_source.

    Returns:
        A DataFrame with the same columns as the input dataframe, but
        having some NA values filled in for both the unit_id_pudl and bga_source
        columns.
    """
    # forward and backward fill the unit IDs
    gen_ids = ["plant_id_eia", "generator_id"]
    gens_df = gens_df.sort_values(["report_date", "plant_id_eia", "generator_id"])

    bfill_units = gens_df.groupby(gen_ids)["unit_id_pudl"].bfill()
    bfill_idx = (bfill_units.notnull()) & (gens_df.unit_id_pudl.isnull())
    gens_df.loc[bfill_idx, "bga_source"] = "bfill_units"
    gens_df.loc[bfill_idx, "unit_id_pudl"] = bfill_units.loc[bfill_idx]

    ffill_units = gens_df.groupby(gen_ids)["unit_id_pudl"].ffill()
    ffill_idx = (ffill_units.notnull()) & (gens_df.unit_id_pudl.isnull())
    gens_df.loc[ffill_idx, "bga_source"] = "ffill_units"
    gens_df.loc[ffill_idx, "unit_id_pudl"] = ffill_units.loc[ffill_idx]
    gens_df["bga_source"] = gens_df["bga_source"].astype(pd.StringDtype())

    return gens_df


def max_unit_id_by_plant(gens_df: pd.DataFrame) -> pd.DataFrame:
    """Identify the largest unit ID associated with each plant so we don't overlap.

    The PUDL Unit IDs are sequentially assigned integers. To assign a new ID, we
    need to know the largest existing Unit ID within a plant. This function
    calculates that largest existing ID, or uses zero, if no Unit IDs are set
    within the plant.

    Note that this calculation depends on having all of the pre-existing
    generators and units still available in the dataframe!

    Args:
        gens_df: A core_eia860__scd_generators dataframe containing at
            least the columns plant_id_eia and unit_id_pudl.

    Returns:
        A DataFrame having two columns: plant_id_eia and max_unit_id_pudl
        in which each row should be unique.
    """
    return (
        gens_df[["plant_id_eia", "unit_id_pudl"]]
        .drop_duplicates()
        .groupby("plant_id_eia")
        .agg({"unit_id_pudl": max})
        .fillna(0)
        .rename(columns={"unit_id_pudl": "max_unit_id_pudl"})
        .reset_index()
    )


def _append_masked_units(
    gens_df: pd.DataFrame,
    row_mask: pd.Series,
    unit_ids: pd.DataFrame,
    on: str | list[str],
) -> pd.DataFrame:
    """Replace rows with new PUDL Unit IDs in the original dataframe.

    Merges the newly assigned Unit IDs found in ``unit_ids`` into the
    ``gens_df`` dataframe, but only for those rows which are selected by the
    boolean ``row_mask``. Merges using the column or columns specified by
    ``on``. This operation should only result in changes to the values of
    ``unit_id_pudl`` and ``bga_source`` in the output dataframe. All of
    ``gens_df``, ``unit_ids`` and ``row_mask`` must be similarly indexed for
    this to work.

    Args:
        gens_df: a gens_eia860 based dataframe.
        row_mask (boolean mask): A boolean array indicating which records
            in ``gens_df`` should be replaced using values from ``unit_ids``.
        unit_ids : A dataframe containing newly assigned
            ``unit_id_pudl`` values to be integrated into ``gens_df``.
        on: Column or list of columns to merge on.

    Returns:
        A DataFrame with unit IDs.
    """
    return pd.concat(
        [
            gens_df.loc[~row_mask],
            gens_df.loc[row_mask]
            .drop(["unit_id_pudl", "bga_source"], axis="columns")
            .merge(
                unit_ids,
                on=on,
                how="left",
                validate="many_to_one",
            ),
        ]
    )


def assign_single_gen_unit_ids(
    gens_df: pd.DataFrame,
    prime_mover_codes: list[str],
    fuel_type_code_pudl: str | None = None,
    label_prefix: str = "single",
) -> pd.DataFrame:
    """Assign a unique PUDL Unit ID to each generator of a given prime mover type.

    Calculate the maximum pre-existing PUDL Unit ID within each plant, and
    assign each as of yet unidentified distinct generator within each plant
    with an incrementing integer unit_id_pudl, beginning with 1 + the previous
    maximum unit_id_pudl found in that plant. Mark that generator with a label
    in the bga_source column consisting of label_prefix + the prime mover code.

    If fuel_type_code_pudl is not None, then only assign new Unit IDs to those
    generators having the specified fuel type code, and use that fuel type code
    as the label prefix, e.g. "coal_st" for a coal-fired steam turbine.

    Only generators having NA unit_id_pudl will be assigned a new ID.

    Args:
        gens_df: A collection of EIA generator records.
            Must include the ``plant_id_eia``, ``generator_id`` and
            ``prime_mover_code`` and ``unit_id_pudl`` columns.
        prime_mover_codes: List of prime mover codes for which we are
            attempting to assign simple Unit IDs.
        fuel_type_code_pudl: If not None, then limit the records
            assigned a unit_id to those that have the specified
            fuel_type_code_pudl (e.g. "coal", "gas", "oil", "nuclear")
        label_prefix: String to use in labeling records as to how their
            unit_id_pudl was set. Will be concatenated with the prime mover
            code.

    Returns:
        A new dataframe with the same rows and columns as
        were passed in, but with the unit_id_pudl and bga_source columns updated
        to reflect the newly assigned Unit IDs.
    """
    if fuel_type_code_pudl is not None:
        # Need to make this only apply to consistent inter-year fuel types.
        fuel_type_mask = gens_df.fuel_type_code_pudl == fuel_type_code_pudl
    else:
        fuel_type_mask = True

    # Only alter the rows lacking Unit IDs and matching our target rows
    row_mask = (
        (gens_df.prime_mover_code.isin(prime_mover_codes))
        & (gens_df.unit_id_pudl.isnull())
        & (fuel_type_mask)
    )
    # We only need a few columns to make these assignments.
    cols = ["plant_id_eia", "generator_id", "unit_id_pudl", "prime_mover_code"]

    logger.info(
        "Selected %s %s records lacking Unit IDs from %s records overall. ",
        row_mask.sum(),
        prime_mover_codes,
        len(gens_df),
    )

    unit_ids = (
        gens_df.loc[row_mask, cols]
        .drop_duplicates()
        .merge(
            max_unit_id_by_plant(gens_df),
            on="plant_id_eia",
            how="left",
            validate="many_to_one",
        )
        # Assign new unit_id_pudl values based on number of distinct generators:
        .assign(
            unit_id_pudl=lambda x: (
                x.groupby("plant_id_eia")["generator_id"].cumcount()
                + x.max_unit_id_pudl
                + 1
            ),
            bga_source=lambda x: label_prefix + "_" + x.prime_mover_code.str.lower(),
        )
        .drop(["max_unit_id_pudl", "prime_mover_code"], axis="columns")
    )
    # Split original dataframe based on row_mask, and merge in the new IDs and
    # labels only on the subset of the dataframe matching our row_mask:
    return _append_masked_units(
        gens_df, row_mask, unit_ids, on=["plant_id_eia", "generator_id"]
    )


def assign_cc_unit_ids(gens_df: pd.DataFrame) -> pd.DataFrame:
    """Assign PUDL Unit IDs for combined cycle generation units.

    This applies only to combined cycle units reported as a combination of CT
    and CA prime movers. All CT and CA generators within a plant that do not
    already have a unit_id_pudl assigned will be given the same unit ID. The
    ``bga_source`` column is set to one of several flags indicating what type
    of arrangement was found:

    * ``orphan_ct`` (zero CA gens, 1+ CT gens)
    * ``orphan_ca`` (zero CT gens, 1+ CA gens)
    * ``one_ct_one_ca_inferred`` (1 CT, 1 CA)
    * ``one_ct_many_ca_inferred`` (1 CT, 1+ CA)
    * ``many_ct_one_ca_inferred`` (1+ CT, 1 CA)
    * ``many_ct_many_ca_inferred`` (1+ CT, 1+ CA)

    Orphaned generators are still assigned a ``unit_id_pudl`` so that they can
    potentially be associated with other generators in the same unit across
    years. It's likely that these orphans are a result of mislabeled or missing
    generators. Note that as generators are added or removed over time, the
    flags associated with each generator may change, even though it remains
    part of the same inferred unit.

    Returns:
        A dataframe with assigned PUDL unit IDs.
    """
    # Calculate the largest preexisting unit_id_pudl within each plant
    max_unit_ids = max_unit_id_by_plant(gens_df)

    cc_missing_units = gens_df[
        (gens_df.unit_id_pudl.isna()) & gens_df.prime_mover_code.isin(["CT", "CA"])
    ]
    # On a per-plant, per-year basis, count up the number of CT and CA generators.
    # Only look at those which don't already have a unit ID assigned:
    cc_pm_counts = (
        cc_missing_units.groupby(["plant_id_eia", "report_date"])["prime_mover_code"]
        .value_counts()
        .unstack(fill_value=0)
        .astype(int)
        .reset_index()
    )
    cc_pm_counts.columns.name = None

    # Bring the max unit ID and PM counts into the DF so we can select and
    # assign based on them. We're using the cc_missing_units and a temporary
    # dataframe here to avoid interference from the CT & CA generators
    # that do already have unit IDs assigned to them in gens_df.
    tmp_df = cc_missing_units.merge(
        max_unit_ids,
        on="plant_id_eia",
        how="left",
        validate="many_to_one",
    ).merge(
        cc_pm_counts,
        on=["plant_id_eia", "report_date"],
        how="left",
        validate="many_to_one",
    )

    # Assign the new Unit IDs.
    # All CA and CT units get assigned to the same unit within a plant:
    tmp_df["unit_id_pudl"] = tmp_df["max_unit_id_pudl"] + 1

    # Assign the orphan flags
    tmp_df.loc[tmp_df.CA == 0, "bga_source"] = "orphan_ct"
    tmp_df.loc[tmp_df.CT == 0, "bga_source"] = "orphan_ca"
    # The orphan flags should only have been applied to generators that had
    # at least one prime mover of the orphaned type. Just checking...
    assert (tmp_df.loc[tmp_df.bga_source == "orphan_ct", "CT"] > 0).all()  # nosec: B101
    assert (tmp_df.loc[tmp_df.bga_source == "orphan_ca", "CA"] > 0).all()  # nosec: B101

    # Assign flags for various arrangements of CA and CT generators
    tmp_df.loc[((tmp_df.CT == 1) & (tmp_df.CA == 1)), "bga_source"] = (
        "one_ct_one_ca_inferred"
    )
    tmp_df.loc[((tmp_df.CT == 1) & (tmp_df.CA > 1)), "bga_source"] = (
        "one_ct_many_ca_inferred"
    )
    tmp_df.loc[((tmp_df.CT > 1) & (tmp_df.CA == 1)), "bga_source"] = (
        "many_ct_one_ca_inferred"
    )
    tmp_df.loc[((tmp_df.CT > 1) & (tmp_df.CA > 1)), "bga_source"] = (
        "many_ct_many_ca_inferred"
    )

    # Align the indices of the two dataframes so we can assign directly
    tmp_df = tmp_df.set_index(["plant_id_eia", "generator_id", "report_date"])
    out_df = gens_df.set_index(["plant_id_eia", "generator_id", "report_date"])
    out_df.loc[tmp_df.index, ["unit_id_pudl", "bga_source"]] = tmp_df[
        ["unit_id_pudl", "bga_source"]
    ]

    return out_df.reset_index()


def assign_prime_fuel_unit_ids(
    gens_df: pd.DataFrame, prime_mover_code: str, fuel_type_code_pudl: str
) -> pd.DataFrame:
    """Assign a PUDL Unit ID to all generators with a given prime mover and fuel.

    Within each plant, assign a Unit ID to all generators that don't have one,
    and that share the same `fuel_type_code_pudl` and `prime_mover_code`. This
    is especially useful for differentiating between different types of steam
    turbine generators, as there are so many different kinds of steam turbines,
    and the only characteristic we have to differentiate between them in this
    context is the fuel they consume. E.g. nuclear, geothermal, solar thermal,
    natural gas, diesel, and coal can all run steam turbines, but it doesn't
    make sense to lump those turbines together into a single unit just because
    they are located at the same plant.

    This routine only assigns a PUDL Unit ID to generators that have a
    consistently reported value of `fuel_type_code_pudl` across all of the years
    of data in `gens_df`. This consistency is important because otherwise the
    prime-fuel based unit assignment could put the same generator into different
    units in different years, which is currently not compatible with our concept
    of "units."

    Args:
        gens_df (pandas.DataFrame): A collection of EIA generator records.
            Must include the ``plant_id_eia``, ``generator_id`` and
            ``prime_mover_code`` and ``unit_id_pudl`` columns.
        prime_mover_code (str): List of prime mover codes for which we are
            attempting to assign simple Unit IDs.
        fuel_type_code_pudl (str): If not None, then limit the records
            assigned a unit_id to those that have the specified
            fuel_type_code_pudl (e.g. "coal", "gas", "oil", "nuclear")

    Returns:
        A DataFrame where generators without a unit ID are assigned one based on
        `fuel_type_code_pudl`.
    """
    # Find generators with a consistent fuel_type_code_pudl across all years.
    consistent_fuel = (
        gens_df.groupby(["plant_id_eia", "generator_id"])[
            "fuel_type_code_pudl"
        ].transform(lambda x: x.nunique())
    ) == 1
    # This mask defines the generators generators we are going to alter:
    row_mask = (
        (gens_df.prime_mover_code == prime_mover_code)
        & (gens_df.unit_id_pudl.isna())
        & (gens_df.fuel_type_code_pudl == fuel_type_code_pudl)
        & (consistent_fuel)
    )

    # We only need a few columns to make these assignments.
    cols = ["plant_id_eia", "generator_id", "unit_id_pudl"]

    logger.info(
        "Selected %s %s records lacking Unit IDs burning %s from %s records overall.",
        row_mask.sum(),
        prime_mover_code,
        fuel_type_code_pudl,
        len(gens_df),
    )

    unit_ids = (
        gens_df.loc[row_mask, cols]
        .drop_duplicates()
        .merge(
            max_unit_id_by_plant(gens_df),
            on="plant_id_eia",
            how="left",
            validate="many_to_one",
        )
        # Assign all selected generators within each plant the next PUDL Unit ID.
        .assign(
            unit_id_pudl=lambda x: x.max_unit_id_pudl + 1,
            bga_source=lambda x: fuel_type_code_pudl + "_" + prime_mover_code.lower(),
        )
        .drop(["max_unit_id_pudl"], axis="columns")
    )

    # Split original dataframe based on row_mask, and merge in the new IDs and
    # labels only on the subset of the dataframe matching our row_mask:
    out_df = _append_masked_units(
        gens_df, row_mask, unit_ids, on=["plant_id_eia", "generator_id"]
    )

    # Find generators with inconsistent fuel_type_code_pudl so we can label them
    inconsistent_fuel = (
        out_df.groupby(["plant_id_eia", "generator_id"])[
            "fuel_type_code_pudl"
        ].transform(lambda x: x.nunique())
    ) > 1

    inconsistent_fuel_mask = (
        (out_df.prime_mover_code == prime_mover_code)
        & (out_df.unit_id_pudl.isna())
        & (out_df.fuel_type_code_pudl == fuel_type_code_pudl)
        & (inconsistent_fuel)
    )
    out_df.loc[inconsistent_fuel_mask, "bga_source"] = (
        "inconsistent_" + fuel_type_code_pudl + "_" + prime_mover_code.lower()
    )
    return out_df
