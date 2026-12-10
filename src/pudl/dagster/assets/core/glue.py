"""Dagster assets for cross-dataset glue tables.

This module defines assets that build the association tables linking related records
across multiple datasets, including FERC, EIA, and EPA CAMD. Put asset definitions here
when they create or refine those crosswalk-style tables and supporting relationships,
rather than the domain-specific transforms for any one source dataset.
"""

import collections
from itertools import repeat

import dagster as dg
import networkx as nx
import pandas as pd

import pudl.glue.ferc1_eia
import pudl.glue.ferc714
import pudl.helpers
import pudl.logging_helpers
from pudl import PUDL_PACKAGE_DATA_PATH
from pudl.metadata.classes import DataSource, Package
from pudl.metadata.dtypes import apply_pudl_dtypes

logger = pudl.logging_helpers.get_logger(__name__)


@dg.multi_asset(
    outs={
        table_name: dg.AssetOut(io_manager_key="parquet_io_manager", is_required=False)
        for table_name in Package.get_etl_group_tables("glue")
        #  do not load core_epa__assn_eia_epacamd glue assets bc they are stand-alone assets below.
        if "core_epa__assn_eia_epacamd" not in table_name
    },
    can_subset=True,
    required_resource_keys={"datastore", "global_data_config"},
)
def create_glue_tables(context):
    """Extract, transform and load CSVs for the FERC-EIA Glue tables.

    Args:
        context: dagster keyword that provides access to resources and config.
        core_eia__entity_generators: Static generator attributes compiled from across the EIA-860 and EIA-923 data.
        core_eia__entity_boilers: core_eia__entity_boilers.

    Returns:
        A dictionary of DataFrames whose keys are the names of the corresponding
        database table.
    """
    # TODO 2024-09-23: double check if these settings are actually
    # doing anything for the FERC-EIA glue... doesn't look like it.
    pudl_data_config = context.resources.global_data_config.pudl
    # grab the glue tables for ferc1 & eia
    glue_dfs = pudl.glue.ferc1_eia.glue(
        ferc1=pudl_data_config.glue.ferc1,
        eia=pudl_data_config.glue.eia,
    )
    # these 714 glue tables are so easy to build, it doesn't seem worth it
    # to not build/load them if we are not etl-ing 714
    glue_dfs = glue_dfs | pudl.glue.ferc714.glue()

    # Ensure they are sorted so they match up with the asset outs
    glue_dfs = dict(sorted(glue_dfs.items()))
    selected_outputs = set(context.selected_output_names)

    return (
        dg.Output(output_name=table_name, value=df)
        for table_name, df in glue_dfs.items()
        if table_name in selected_outputs
    )


#####################
# EPA - EIA Crosswalk
#####################


@dg.asset(required_resource_keys={"datastore"})
def raw_pudl__assn_eia_epacamd(context) -> pd.DataFrame:
    """Extract the EPACAMD-EIA Crosswalk from the Datastore."""
    logger.info("Extracting the EPACAMD-EIA crosswalk from Zenodo")

    csv_map = {2018: "camd-eia-crosswalk-master/epa_eia_crosswalk.csv"} | {
        year: f"camd-eia-crosswalk-latest-{year}/epa_eia_crosswalk.csv"
        for year in DataSource.from_id("epacamd_eia").working_partitions["years"]
        if year != 2018
    }

    ds = context.resources.datastore
    year_matches = []
    for year, csv_path in csv_map.items():
        with ds.get_zipfile_resource("epacamd_eia", year=year).open(csv_path) as f:
            df = pd.read_csv(f)
            df["report_year"] = year
            year_matches.append(df)

    return pd.concat(year_matches, ignore_index=True)


MANUAL_CROSSWALK_MAPPING_TYPES = {"correction", "addition"}
"""Valid values for the manual crosswalk override table's ``mapping_type`` column.

``"correction"`` means the raw EPA crosswalk already associates this EPA unit with
*some* EIA generator, but the reviewed mapping says it's the wrong one. ``"addition"``
means the raw crosswalk has no association for this EPA unit at all. This is recorded
provenance, not a flag that changes how the override gets applied -- see
:func:`apply_manual_crosswalk_overrides`, which always prefers the manual mapping
regardless of type. It exists so :func:`_warn_about_stale_manual_overrides` can tell
these two apart when deciding whether an override looks like it needs a fresh look.
"""


@dg.asset
def _core_epa__assn_eia_epacamd_manual(
    raw_pudl__assn_eia_epacamd: pd.DataFrame,
    core_eia__entity_generators: pd.DataFrame,
) -> pd.DataFrame:
    """Load and validate the reviewed manual EPA-EIA crosswalk override table.

    This is a package_data CSV of human-reviewed ``(plant_id_epa,
    emissions_unit_id_epa) -> (plant_id_eia, generator_id)`` associations, each valid
    for a ``[start_year, end_year]`` range of ``report_year`` (either bound null means
    open-ended). It exists because EPA's published crosswalk has gaps and errors that
    the automated matching in :func:`core_epa__assn_eia_epacamd` can't fix on its own;
    see issue #5776 for the review process that produces new rows.

    Every row is checked against data PUDL already has, and the whole asset fails
    loudly (rather than silently skipping a bad row) if a row doesn't hold up:

    * ``(plant_id_eia, generator_id)`` must be a real EIA generator.
    * ``mapping_type`` must be ``"correction"`` or ``"addition"`` (see
      :data:`MANUAL_CROSSWALK_MAPPING_TYPES`).
    * ``start_year <= end_year`` when both are given.
    * a ``"correction"`` row must actually be correcting something: the raw EPA
      crosswalk must already associate that ``(plant_id_epa, emissions_unit_id_epa)``
      with *some* EIA plant/generator. If it doesn't, the row either belongs to a
      different ``(plant_id_epa, emissions_unit_id_epa)``, or should be marked
      ``mapping_type="addition"`` instead.

    This intentionally does *not* check that ``(plant_id_epa,
    emissions_unit_id_epa)`` exists in EPA CEMS data, which is what you'd actually
    want to validate an ``"addition"`` row against. CEMS's own ``plant_id_eia``
    assignment comes from :func:`core_epa__assn_eia_epacamd` (via
    ``_core_epa__assn_eia_epacamd_unique``), so checking against it here would make
    this asset depend on its own downstream output -- a cycle Dagster won't allow.
    Catching a mistyped unit ID on an "addition" row is left to manual review for now.

    Args:
        raw_pudl__assn_eia_epacamd: the raw, unprocessed EPA-EIA crosswalk extract,
            used only to check that "correction" rows have something to correct.
        core_eia__entity_generators: used to check that every manual row's EIA
            plant/generator actually exists.

    Returns:
        The manual override table, cleaned and ready for
        :func:`apply_manual_crosswalk_overrides`.
    """
    manual = (
        pd.read_csv(
            PUDL_PACKAGE_DATA_PATH / "glue" / "epa_eia_crosswalk_manual.csv",
            dtype={
                "emissions_unit_id_epa": "string",
                "generator_id": "string",
                "mapping_type": "string",
                "notes": "string",
                "author": "string",
            },
        )
        .pipe(
            pudl.helpers.remove_leading_zeros_from_numeric_strings,
            col_name="generator_id",
        )
        .pipe(
            pudl.helpers.remove_leading_zeros_from_numeric_strings,
            col_name="emissions_unit_id_epa",
        )
        .pipe(apply_pudl_dtypes, field_namespace="eia")
        .pipe(apply_pudl_dtypes, field_namespace="glue")
        .astype({"start_year": "Int64", "end_year": "Int64"})
    )
    _validate_manual_crosswalk_overrides(
        manual, raw_pudl__assn_eia_epacamd, core_eia__entity_generators
    )
    return manual


def _validate_manual_crosswalk_overrides(
    manual: pd.DataFrame,
    raw_pudl__assn_eia_epacamd: pd.DataFrame,
    core_eia__entity_generators: pd.DataFrame,
) -> None:
    """Raise if the manual crosswalk override table has an invalid row.

    See :func:`_core_epa__assn_eia_epacamd_manual` for what gets checked and why.
    """
    if (
        bad_types := ~manual["mapping_type"].isin(MANUAL_CROSSWALK_MAPPING_TYPES)
    ).any():
        raise AssertionError(
            "Every row of the manual EPA-EIA crosswalk override table "
            "(epa_eia_crosswalk_manual.csv) must have mapping_type in "
            f"{MANUAL_CROSSWALK_MAPPING_TYPES}. Found:\n"
            f"{manual.loc[bad_types, ['plant_id_epa', 'emissions_unit_id_epa', 'mapping_type']]}"
        )

    if (
        bad_years := manual["start_year"].notna()
        & manual["end_year"].notna()
        & (manual["start_year"] > manual["end_year"])
    ).any():
        raise AssertionError(
            "Every row of the manual EPA-EIA crosswalk override table "
            "(epa_eia_crosswalk_manual.csv) must have start_year <= end_year when "
            f"both are given. Found:\n{manual.loc[bad_years]}"
        )

    unknown_generators = manual.merge(
        core_eia__entity_generators[["plant_id_eia", "generator_id"]].drop_duplicates(),
        on=["plant_id_eia", "generator_id"],
        how="left",
        indicator=True,
    ).query("_merge == 'left_only'")
    if not unknown_generators.empty:
        raise AssertionError(
            "Every (plant_id_eia, generator_id) in the manual EPA-EIA crosswalk "
            "override table (epa_eia_crosswalk_manual.csv) must exist in "
            "core_eia__entity_generators. Unknown:\n"
            f"{unknown_generators[['plant_id_epa', 'emissions_unit_id_epa', 'plant_id_eia', 'generator_id']]}"
        )

    raw_epa_units = (
        raw_pudl__assn_eia_epacamd.pipe(pudl.helpers.simplify_columns)
        .rename(
            columns={
                "camd_plant_id": "plant_id_epa",
                "camd_unit_id": "emissions_unit_id_epa",
            }
        )[["plant_id_epa", "emissions_unit_id_epa"]]
        .pipe(
            pudl.helpers.remove_leading_zeros_from_numeric_strings,
            col_name="emissions_unit_id_epa",
        )
        .drop_duplicates()
    )
    unknown_corrections = (
        manual.query("mapping_type == 'correction'")
        .merge(
            raw_epa_units,
            on=["plant_id_epa", "emissions_unit_id_epa"],
            how="left",
            indicator=True,
        )
        .query("_merge == 'left_only'")
    )
    if not unknown_corrections.empty:
        raise AssertionError(
            "Every row marked mapping_type='correction' in the manual EPA-EIA "
            "crosswalk override table (epa_eia_crosswalk_manual.csv) must correct an "
            "association the raw EPA crosswalk actually makes. These have no raw "
            "match at all for *any* report_year -- if that's intentional, mark them "
            f"mapping_type='addition' instead:\n"
            f"{unknown_corrections[['plant_id_epa', 'emissions_unit_id_epa', 'notes']]}"
        )


def _expand_manual_overrides_by_year(
    manual_overrides: pd.DataFrame, report_years: pd.Series
) -> pd.DataFrame:
    """Explode each manual row into one row per ``report_year`` it covers.

    A null ``start_year``/``end_year`` is treated as open-ended (clipped to the
    earliest/latest ``report_year`` actually present), matching the semantics OGE
    already uses in its own ``update_epa_to_eia_map`` (see issue #5777).
    """
    report_years = pd.Series(sorted(pd.unique(report_years)))
    expanded = manual_overrides.assign(_key=1).merge(
        report_years.rename("report_year").to_frame().assign(_key=1), on="_key"
    )
    in_range = expanded["report_year"].between(
        expanded["start_year"].fillna(report_years.min()),
        expanded["end_year"].fillna(report_years.max()),
    )
    return expanded.loc[
        in_range,
        [
            "plant_id_epa",
            "emissions_unit_id_epa",
            "report_year",
            "plant_id_eia",
            "generator_id",
            "mapping_type",
            "notes",
        ],
    ]


def apply_manual_crosswalk_overrides(
    context, crosswalk_clean: pd.DataFrame, manual_overrides: pd.DataFrame
) -> pd.DataFrame:
    """Apply reviewed manual corrections/additions to the EPA-EIA crosswalk.

    A single EPA unit can legitimately feed more than one EIA generator at once (e.g.
    a combustor shared by a combustion turbine and a steam turbine), so overrides are
    applied per *unit*, not per edge: for every ``report_year`` within a manual row's
    ``[start_year, end_year]`` range, *every* existing crosswalk row for that row's
    ``(plant_id_epa, emissions_unit_id_epa)`` key is dropped and replaced with *all*
    of the manual rows covering that unit and year -- not just the one row being
    processed. In other words, once any manual override touches a given EPA
    unit/year, the manual table becomes the complete, authoritative set of that
    unit's generator mappings for that year, rather than being merged edge-by-edge
    with whatever automated matching produced. This is also why a reviewed override
    is expected to list every generator a unit feeds, not just the one it's
    correcting -- see :func:`_core_epa__assn_eia_epacamd_manual`.

    This never distinguishes ``"correction"`` from ``"addition"`` rows -- both are
    applied identically, since the mechanics are the same either way (``mapping_type``
    is provenance for :func:`_warn_about_stale_manual_overrides`, not a flag that
    changes behavior here).

    Args:
        context: dagster execution context, used only for logging/metadata.
        crosswalk_clean: the cleaned, but not yet deduplicated-across-years, EPA-EIA
            crosswalk (one row per EPA unit/EIA generator association, per
            ``report_year``).
        manual_overrides: the validated manual override table, from
            :func:`_core_epa__assn_eia_epacamd_manual`.

    Returns:
        A copy of ``crosswalk_clean`` with manual overrides applied.
    """
    _warn_about_stale_manual_overrides(context, crosswalk_clean, manual_overrides)

    key_cols = ["plant_id_epa", "emissions_unit_id_epa", "report_year"]
    expanded = _expand_manual_overrides_by_year(
        manual_overrides, crosswalk_clean["report_year"]
    ).drop(columns=["mapping_type", "notes"])

    is_manually_covered = (
        crosswalk_clean.merge(
            expanded[key_cols].drop_duplicates(),
            on=key_cols,
            how="left",
            indicator=True,
        )["_merge"]
        == "both"
    ).to_numpy()
    n_replaced = int(is_manually_covered.sum())
    n_added = int(
        (
            expanded.merge(
                crosswalk_clean[key_cols].drop_duplicates(),
                on=key_cols,
                how="left",
                indicator=True,
            )["_merge"]
            == "left_only"
        )
        .to_numpy()
        .sum()
    )
    context.log.info(
        f"Replaced {n_replaced} automated crosswalk row(s) and added {n_added} new "
        "row(s) with manually-reviewed mapping(s) (counted per report_year covered)."
    )
    context.add_output_metadata(
        {"manual_crosswalk_rows_replaced": n_replaced}
        | {"manual_crosswalk_rows_added": n_added}
    )

    return pd.concat(
        [crosswalk_clean[~is_manually_covered], expanded], ignore_index=True
    ).drop_duplicates()


def _warn_about_stale_manual_overrides(
    context, crosswalk_clean: pd.DataFrame, manual_overrides: pd.DataFrame
) -> None:
    """Flag manual overrides that upstream EPA/EIA data may have since caught up with.

    The manual override table records a human judgment call made against upstream
    crosswalk data at a point in time. As EPA republishes the crosswalk, some of those
    calls can become stale:

    * a ``"correction"`` row where the raw crosswalk now already has this *exact*
      edge for at least one covered year -- the correction may be safe to delete.
    * an ``"addition"`` row where the raw crosswalk now has *some* row at all for
      that unit/year it didn't have before -- worth a fresh look, since the row's
      original premise (no upstream data at all) no longer holds, whether or not the
      new upstream row actually agrees with it.

    This never changes what :func:`apply_manual_crosswalk_overrides` applies -- the
    manual table still always wins -- it only logs candidates for review, so the
    table doesn't silently accumulate rows nobody looks at again as upstream data
    improves.

    Known limitation: this doesn't try to flag a manual row whose year range only
    *partially* overlaps another manual row for the same unit with a different
    target -- neither a clean simultaneous fan-out (identical ranges) nor a clean
    sequential remap (disjoint ranges) -- as suspicious. That's left to manual review
    for now.
    """
    key_cols = ["plant_id_epa", "emissions_unit_id_epa", "report_year"]
    edge_cols = [*key_cols, "plant_id_eia", "generator_id"]
    expanded = _expand_manual_overrides_by_year(
        manual_overrides, crosswalk_clean["report_year"]
    )

    # Does the raw crosswalk already have this *exact* edge (same unit, year, and
    # target)? If so, the override is a no-op for that year.
    has_exact_edge = (
        expanded.merge(
            crosswalk_clean[edge_cols].drop_duplicates(),
            on=edge_cols,
            how="left",
            indicator=True,
        )["_merge"]
        == "both"
    ).to_numpy()

    # Does the raw crosswalk have *any* row at all for this unit/year, regardless of
    # target?
    has_any_upstream_row = (
        expanded.merge(
            crosswalk_clean[key_cols].drop_duplicates(),
            on=key_cols,
            how="left",
            indicator=True,
        )["_merge"]
        == "both"
    ).to_numpy()

    now_redundant = expanded[
        has_exact_edge & (expanded["mapping_type"] == "correction")
    ]
    if not now_redundant.empty:
        keys = now_redundant[
            ["plant_id_epa", "emissions_unit_id_epa"]
        ].drop_duplicates()
        context.log.warning(
            f"{len(keys)} manual crosswalk correction(s) now exactly match the "
            "upstream EPA crosswalk for at least one covered report_year, and may be "
            f"safe to remove from epa_eia_crosswalk_manual.csv:\n{keys}"
        )

    stale_additions = expanded[
        has_any_upstream_row & (expanded["mapping_type"] == "addition")
    ]
    if not stale_additions.empty:
        keys = stale_additions[
            ["plant_id_epa", "emissions_unit_id_epa"]
        ].drop_duplicates()
        context.log.warning(
            f"{len(keys)} manual crosswalk addition(s) were recorded because the raw "
            "EPA crosswalk had no match at all, but it now publishes *some* match for "
            "at least one covered report_year -- worth reviewing whether the manual "
            f"addition in epa_eia_crosswalk_manual.csv is still needed/correct:\n{keys}"
        )


@dg.asset(
    required_resource_keys={"global_data_config"}, io_manager_key="parquet_io_manager"
)
def core_epa__assn_eia_epacamd(
    context,
    raw_pudl__assn_eia_epacamd: pd.DataFrame,
    core_eia__entity_generators: pd.DataFrame,
    core_eia__entity_boilers: pd.DataFrame,
    _core_epa__assn_eia_epacamd_manual: pd.DataFrame,
) -> pd.DataFrame:
    """Clean up the EPACAMD-EIA Crosswalk file.

    In its raw form, the crosswalk contains many fields. The transform process removes
    descriptive fields like state, location, facility name, capacity, operating status,
    and fuel type that can be found by linking this dataset to others already in the
    database. We're primarily concerned with linking ids in this table, not including
    any other plant information.

    The raw file contains several fields with the prefix ``MOD``. These fields are used
    to create a single ID for matches with different spelling. For example,
    ``EIA_PLANT_ID`` (``plant_id_eia`` in PUDL) has the generator ID ``CTG5`` in EPA and
    ``GT5`` in EIA. The ``MOD`` columns for both of these generators
    (``MOD_CAMD_GENERATOR_ID``, ``MOD_EIA_GENERATOR_ID_GEN``) converts that value to 5.
    The ``MATCH_TYPE_GEN``, ``MATCH_TYPE_BOILER``, and ``PLANT_ID_CHANGE_FLAG`` fields
    indicate whether these ``MOD`` fields contain new information. Because we're not
    concerned with creating a new, modified ID field for either EPA or EIA data, we
    don't need these ``MOD`` or ``MATCH_TYPE`` columns in our final output. We just care
    which EPA value maps to which EIA value.

    In terms of cleaning, we implement the standard column name changes: lower-case, no
    special characters, and underscores instead of spaces. We also rename some of the
    columns for clarity and to match how they appear in the tables you will merge with.
    Besides standardizing datatypes (again for merge compatibility) the only meaningful
    data alteration we employ here is removing leading zeros from numeric strings on
    the ``generator_id`` and ``emissions_unit_id_epa`` fields. This is because the same
    function is used to clean those same fields in all the other tables in which they
    appear. In order to merge properly, we need to clean the values in the crosswalk the
    same way. Lastly, we drop all rows without ``EIA_PLANT_ID`` (``plant_id_eia``)
    values because that means that they are unmatched and do not provide any useful
    information to users.

    It's important to note that the crosswalk is kept intact (and not separated into
    smaller reference tables) because the relationship between the ids is not 1:1. For
    example, you can't isolate the plant_id fields, drop duplicates, and call it a day.
    The plant discrepancies depend on which generator ids it's referring to. This goes
    for all fields. Be careful, and do some due diligence before eliminating columns.

    We talk more about the complexities regarding EPA "units" in our :doc:`Data Source
    documentation page for EPACEMS </data_sources/epacems>`.

    In it's original format, the crosswalk is a static file - however, we manually
    run the crosswalk code for each year of EIA data, adding the report_date field
    to the crosswalk. The plant_id_eia and generator_id fields are foreign keys from an
    annualized table. If the fast ETL is run (on one year of data) the test will break
    because the crosswalk tables with ``plant_id_eia`` and ``generator_id`` contain
    values from various years. To keep the crosswalk in alignment with the available eia
    data, we'll restrict it based on the generator entity table which has
    ``plant_id_eia`` and ``generator_id`` so long as it's not using the full suite of
    available years. If it is, we don't want to restrict the crosswalk so we can get
    warnings and errors from any foreign key discrepancies. This isn't an ideal
    solution, but it works for now.

    Args:
        context: dagster keyword that provides access to resources and config. For this
            asset, this determines whether the years from the Eia860DataConfig object
            match the EIA860 working partitions. This indicates whether or not to
            restrict the crosswalk data so the tests don't fail on foreign key
            restraints.
        raw_pudl__assn_eia_epacamd: The result of running this module's extract() function.
        core_eia__entity_generators: The core_eia__entity_generator table.
        core_eia__entity_boilers: The core_eia__entity_boilerstable.

    Returns:
        A dictionary containing the cleaned EPACAMD-EIA crosswalk DataFrame.
    """
    logger.info("Transforming the EPACAMD-EIA crosswalk")

    column_rename = {
        "report_year": "report_year",
        "camd_plant_id": "plant_id_epa",
        "camd_unit_id": "emissions_unit_id_epa",
        "camd_generator_id": "generator_id_epa",
        "eia_plant_id": "plant_id_eia",
        "eia_boiler_id": "boiler_id",  # Eventually change to boiler_id_eia
        "eia_generator_id": "generator_id",  # Eventually change to generator_id_eia
    }

    # Basic column rename, selection, and dtype alignment.
    crosswalk_clean = (
        raw_pudl__assn_eia_epacamd.pipe(pudl.helpers.simplify_columns)
        .rename(columns=column_rename)
        .filter(list(column_rename.values()))
        .pipe(
            pudl.helpers.remove_leading_zeros_from_numeric_strings,
            col_name="generator_id",
        )
        .pipe(
            pudl.helpers.remove_leading_zeros_from_numeric_strings, col_name="boiler_id"
        )
        .pipe(
            pudl.helpers.remove_leading_zeros_from_numeric_strings,
            col_name="emissions_unit_id_epa",
        )
        .pipe(apply_pudl_dtypes, field_namespace="eia")
        .dropna(subset=["plant_id_eia"])
    )
    pudl_data_config = context.resources.global_data_config.pudl
    processing_all_eia_years = (
        pudl_data_config.eia.eia860.years
        == pudl_data_config.eia.eia860.data_source.working_partitions["years"]
    )
    # Restrict crosswalk for tests if running fast etl
    if not processing_all_eia_years:
        logger.info(
            "Selected subset of available EIA years--restricting EPACAMD-EIA Crosswalk \
            to chosen subset of EIA years"
        )
        crosswalk_clean = pd.merge(
            crosswalk_clean,
            core_eia__entity_generators[["plant_id_eia", "generator_id"]],
            on=["plant_id_eia", "generator_id"],
            how="inner",
            validate="m:1",
        )
        crosswalk_clean = pd.merge(
            crosswalk_clean,
            core_eia__entity_boilers[["plant_id_eia", "boiler_id"]],
            on=["plant_id_eia", "boiler_id"],
            how="inner",
            validate="m:1",
        )
    # Apply reviewed manual corrections/additions last, after the fast-ETL
    # restriction above -- an added row has no boiler_id, so merging it in before
    # that restriction's inner join on boiler_id would silently drop it.
    return apply_manual_crosswalk_overrides(
        context, crosswalk_clean, _core_epa__assn_eia_epacamd_manual
    )


@dg.asset
def _core_epa__assn_eia_epacamd_unique(
    core_epa__assn_eia_epacamd: pd.DataFrame,
    _core_epa__assn_eia_epacamd_manual: pd.DataFrame,
) -> pd.DataFrame:
    """Intermediate asset that contains all unique core_epa__assn_eia_epacamd matches.

    The core_epa__assn_eia_epacamd asset contains crosswalk matches from 2018 through
    the latest full year of EIA 860 data. This means there are many duplicate matches
    found from both years. Several downstream assets expect these matches to be unique,
    so this asset will drop duplicates to serve as the input to those downstream assets.
    This asset, however, will not itself be written to the PUDL DB. This asset will also
    address conflicting matches by taking the match from the most recent year.

    Note that this means downstream consumers (e.g. EPA CEMS) see only one
    plant_id_eia/generator_id per EPA unit across *all* years, even when the manual
    override table (``epa_eia_crosswalk_manual.csv``) correctly maps that unit to
    different plant_id_eia values in different years. Making CEMS itself use the
    right year's mapping is a separate, not-yet-implemented piece of work (#5777).

    Args:
        core_epa__assn_eia_epacamd: Cleaned crosswalk with duplicate matches.
        _core_epa__assn_eia_epacamd_manual: the manual override table, used only to
            tell a legitimate, reviewed year-to-year remap (from a manual override)
            apart from an unreviewed, surprising one in the automated crosswalk.

    Returns:
        Cleaned crosswalk with duplicates removed.
    """
    # Drop fully duplicated matches
    core_epa__assn_eia_epacamd = core_epa__assn_eia_epacamd.drop_duplicates(
        subset=core_epa__assn_eia_epacamd.columns.difference(["report_year"])
    )

    # Find mismatches where there are different plant_id_eia values between years for
    # the same plant_id_epa and emissions_unit_id_epa value. Keep the value from
    # the most recent year.
    one_to_many = (
        core_epa__assn_eia_epacamd.sort_values("report_year")
        .groupby(["plant_id_epa", "emissions_unit_id_epa"])
        .filter(
            lambda x: (
                x.plant_id_eia.nunique() > 1  # noqa: PD101
                and x.report_year.nunique() > 1  # noqa: PD101
            )
        )
    )
    logger.info(f"The following crosswalk matches are duplicated: \n{one_to_many}")

    if (
        not one_to_many.empty
    ):  # When running the fast ETL, there are no rows of data here.
        # A manual override (epa_eia_crosswalk_manual.csv) legitimately maps the same
        # EPA unit to different plant_id_eia values in different years -- that's what
        # its start_year/end_year columns are for (#5777). Only apply the narrow
        # sanity checks below to mismatches the manual table doesn't already explain,
        # so a genuinely new, unreviewed change in the *automated* crosswalk still
        # gets caught loudly instead of silently lumped in with reviewed overrides.
        manual_keys = _core_epa__assn_eia_epacamd_manual[
            ["plant_id_epa", "emissions_unit_id_epa"]
        ].drop_duplicates()
        unexplained = (
            one_to_many.merge(
                manual_keys,
                on=["plant_id_epa", "emissions_unit_id_epa"],
                how="left",
                indicator=True,
            )
            .query("_merge == 'left_only'")
            .drop(columns="_merge")
        )
        if not unexplained.empty:
            # Assert some expectations about the duplicated matches
            assert len(unexplained) <= 8, (
                f"{len(unexplained)} rows found with changes in matches over time."
            )
            assert unexplained.plant_id_eia.unique() == 63628
            # Check there are only two years of data, so we can drop one below
            assert unexplained.report_year.unique() == (2018, 2019)

    # Collapse each ambiguous (plant_id_epa, emissions_unit_id_epa) group down to its
    # most recent report_year's mapping. This generalizes what used to be a hardcoded
    # "drop the 2018 rows" rule (equivalent to this for the one historical 2018/2019
    # case) so it also works for a manual override spanning any number of years.
    is_latest_year_in_group = one_to_many["report_year"] == one_to_many.groupby(
        ["plant_id_epa", "emissions_unit_id_epa"]
    )["report_year"].transform("max")

    # Sort by report_year descending (stable, so ties keep their relative order) before
    # dropping it. A downstream step (make_subplant_ids) later collapses rows that
    # describe the same EPA unit/EIA generator edge under more than one plant_id_epa --
    # e.g. EPA renaming a CAMD plant ID over time, as with plant 63628's 2021 rename
    # from 2953 -- by keeping the first row for a given edge. Sorting here first makes
    # that pick the row valid in the most recent year, rather than an artifact of
    # whatever order the rows happened to arrive in.
    # TODO: once date-based crosswalking (#5777) threads report_year through instead of
    # collapsing it here, each year's crosswalk will only ever have one valid
    # plant_id_epa per edge, and this sort (and the need to pick a single "current"
    # plant_id_epa at all) won't be needed anymore.
    return (
        core_epa__assn_eia_epacamd.drop(one_to_many.index[~is_latest_year_in_group])
        .sort_values("report_year", ascending=False, kind="stable")
        .drop(["report_year"], axis=1)
    )


##############################
# Add EPACAMD-EIA Sub-Plant ID
##############################


@dg.asset(io_manager_key="parquet_io_manager")
def core_epa__assn_eia_epacamd_subplant_ids(
    _core_epa__assn_eia_epacamd_unique: pd.DataFrame,
    core_eia860__scd_generators: pd.DataFrame,
    _core_epacems__emissions_unit_ids: pd.DataFrame,
    core_eia860__assn_boiler_generator: pd.DataFrame,
) -> pd.DataFrame:
    """Groups units and generators into unique subplant groups.

    This takes :func:`_core_epa__assn_eia_epacamd_unique` as an input so this asset
    doesn't have to deal with duplicate matches that may be present in the
    :func:`core_epa__assn_eia_epacamd` asset due to its use of multiple years of raw
    crosswalk outputs.

    This function consists of two primary parts:

    #.  Augment the EPA CAMD:EIA crosswalk with all IDs from EIA and EPA CAMD. Fill in
        key IDs when possible. Because the published crosswalk was only meant to map
        CAMD units to EIA generators, it is missing a large number of subplant_ids for
        generators that do not report to CEMS. Before applying this function to the
        subplant crosswalk, the crosswalk must be completed with all generators by outer
        merging in the complete list of generators from EIA-860. This dataframe also
        contains the complete list of ``unit_id_pudl`` mappings that will be necessary.
    #.  :func:`make_subplant_ids`: Use graph analysis to identify distinct groupings of
        EPA units, EIA generators, and EIA-860 boiler-generator ``unit_id_pudl``
        associations, based on 1:1, 1:m, m:1, or m:m relationships.

    Returns:
        table of cems_ids and with subplant_id added
    """
    # Ensure ALL relevant IDs are present. Basically just merge in all the IDs
    # Later note: As of April 2023, there is an experimental augmentation of the
    # unit_id_pudl living in pudl.output.eia.assign_unit_ids. It is currently non-
    # functioning (#2535) but when it is, ensure that it gets plugged into the dag
    # BEFORE this step so the subplant IDs can benefit from the more fleshed out units
    epacamd_eia_complete = (
        augment_crosswalk_with_generators_eia860(
            _core_epa__assn_eia_epacamd_unique, core_eia860__scd_generators
        )
        .pipe(augment_crosswalk_with_epacamd_ids, _core_epacems__emissions_unit_ids)
        .pipe(augment_crosswalk_with_bga_eia860, core_eia860__assn_boiler_generator)
    )
    # use graph analysis to identify subplants. unit_id_pudl connectivity is folded
    # directly into the graph (see _prep_for_networkx), so the resulting subplant_id
    # already reflects any generators unit_id_pudl says are connected, even where the
    # EPA crosswalk doesn't connect them directly.
    subplant_ids_updated = make_subplant_ids(epacamd_eia_complete).pipe(
        apply_pudl_dtypes, "glue"
    )
    logger.info(
        "After making the networkx generated subplant_ids, "
        f"{subplant_ids_updated.subplant_id.notnull().sum() / len(subplant_ids_updated):.1%} of"
        " records have a subplant_id."
    )
    # The subplant_ids from make_subplant_ids are zero-indexed, which results in
    # less intuitive alignments between subplant_ids and generator_ids. Increment all
    # subplant_ids by 1 *before* applying manual overrides below, so those overrides
    # can be expressed in terms of the final, user-facing subplant_id values rather
    # than needing to track this internal zero-indexed implementation detail.
    subplant_ids_updated["subplant_id"] = subplant_ids_updated["subplant_id"] + 1
    subplant_ids_updated = manually_update_subplant_id(subplant_ids_updated)
    # check for duplicates in sudo-PKs. These are not the actual PKs because there are
    # some nulls in generator_id, so this won't be checked during the db construction
    if (
        epacamd_eia_dupe_mask := subplant_ids_updated.duplicated(
            subset=[
                "plant_id_epa",
                "emissions_unit_id_epa",
                "plant_id_eia",
                "generator_id",
                "subplant_id",
            ]
        )
    ).any():
        raise AssertionError(
            "Duplicates found in pseudo primary keys of EPA CAMD/EIA subplant ID table "
            "when none are expected. Duplicates found: \n"
            f"{subplant_ids_updated[epacamd_eia_dupe_mask]}"
        )
    return subplant_ids_updated


def augment_crosswalk_with_generators_eia860(
    crosswalk_clean: pd.DataFrame, core_eia860__scd_generators: pd.DataFrame
) -> pd.DataFrame:
    """Merge any plants that are missing from the EPA crosswalk but appear in EIA-860.

    Args:
        crosswalk_clean: transformed EPA CEMS-EIA crosswalk.
        core_eia860__scd_generators: EIA860 generators table.
    """
    crosswalk_clean = crosswalk_clean.merge(
        core_eia860__scd_generators[["plant_id_eia", "generator_id"]].drop_duplicates(),
        how="outer",
        on=["plant_id_eia", "generator_id"],
        validate="m:1",
    )
    crosswalk_clean["plant_id_epa"] = crosswalk_clean["plant_id_epa"].fillna(
        crosswalk_clean["plant_id_eia"]
    )
    return crosswalk_clean


def augment_crosswalk_with_epacamd_ids(
    crosswalk_clean: pd.DataFrame, _core_epacems__emissions_unit_ids: pd.DataFrame
) -> pd.DataFrame:
    """Merge all EPA CAMD IDs into the crosswalk."""
    return crosswalk_clean.assign(
        emissions_unit_id_epa=lambda x: x.emissions_unit_id_epa.fillna(x.generator_id)
    ).merge(
        _core_epacems__emissions_unit_ids[
            ["plant_id_eia", "emissions_unit_id_epa"]
        ].drop_duplicates(),
        how="outer",
        on=["plant_id_eia", "emissions_unit_id_epa"],
        validate="m:m",
    )


def augment_crosswalk_with_bga_eia860(
    crosswalk_clean: pd.DataFrame, core_eia860__assn_boiler_generator: pd.DataFrame
) -> pd.DataFrame:
    """Merge all EIA Unit IDs into the crosswalk."""
    return crosswalk_clean.merge(
        core_eia860__assn_boiler_generator[
            ["plant_id_eia", "generator_id", "unit_id_pudl"]
        ].drop_duplicates(),
        how="outer",
        on=["plant_id_eia", "generator_id"],
        validate="m:1",
    )


######################
# Networkx subplant_id
######################


def _prep_for_networkx(crosswalk: pd.DataFrame) -> pd.DataFrame:
    """Build composite node identities for combustors, generators, and EIA units.

    Node identities are plain ``(type_tag, plant_id_eia, natural_id)`` tuples rather
    than numeric surrogates. networkx accepts any hashable object as a node, so
    there's no need to invent a global integer ID space -- crosswalk associations
    never connect two different plants, so embedding ``plant_id_eia`` directly in
    each node is enough to keep every plant's subgraph naturally disjoint from every
    other plant's, without ever computing a plant-spanning "global" ID.
    ``type_tag`` (``"combustor"``/``"generator"``/``"unit"``) keeps otherwise-identical
    IDs from colliding, e.g. a generator and a boiler that both happen to be named
    ``"1"`` at the same plant, which is a common EIA naming convention.

    A row missing its natural id (e.g. an EPA unit that never matched an EIA
    generator) is keyed by its own row position instead of left null, so two such
    rows are never accidentally treated as sharing an id.

    Args:
        crosswalk: The :ref:`core_epa__assn_eia_epacamd` crosswalk, augmented with
            ``unit_id_pudl`` (see :func:`augment_crosswalk_with_bga_eia860`).

    Returns:
        A copy of :ref:`core_epa__assn_eia_epacamd` crosswalk with new node-identity
        columns ``combustor_node``, ``generator_node``, and ``unit_node``.
    """
    prepped = crosswalk.reset_index(drop=True)
    row_position = prepped.index.to_series()
    prepped["combustor_node"] = list(
        zip(
            repeat("combustor", len(prepped)),
            prepped["plant_id_eia"],
            prepped["emissions_unit_id_epa"].fillna(row_position),
            strict=True,
        )
    )
    prepped["generator_node"] = list(
        zip(
            repeat("generator", len(prepped)),
            prepped["plant_id_eia"],
            prepped["generator_id"].fillna(row_position),
            strict=True,
        )
    )
    # unit_id_pudl is left null where missing rather than falling back to a
    # per-row sentinel: rows with a null unit_id_pudl never get a unit_node edge
    # added at all (see _subplant_ids_from_prepped_crosswalk), so there's no
    # collision risk to guard against here.
    prepped["unit_node"] = list(
        zip(
            repeat("unit", len(prepped)),
            prepped["plant_id_eia"],
            prepped["unit_id_pudl"],
            strict=True,
        )
    )
    return prepped


def _subplant_ids_from_prepped_crosswalk(prepped: pd.DataFrame) -> pd.DataFrame:
    """Use networkx graph analysis to assign a per-plant ``subplant_id``.

    Args:
        prepped: ``core_epa__assn_eia_epacamd`` crosswalk passed through
            :func:`_prep_for_networkx`

    Returns:
        A copy of ``core_epa__assn_eia_epacamd`` crosswalk plus a new ``subplant_id``
        column. ``subplant_id`` is already 0-indexed and contiguous within each
        ``plant_id_eia`` -- no separate global-to-composite-ID conversion step is
        needed, since node identities already embed ``plant_id_eia`` (see
        :func:`_prep_for_networkx`) and crosswalk edges never connect two plants.
    """
    graph = nx.from_pandas_edgelist(
        prepped,
        source="combustor_node",
        target="generator_node",
        edge_attr=True,
    )
    edge_list = nx.to_pandas_edgelist(
        graph, source="combustor_node", target="generator_node"
    )
    # nx.Graph silently collapses multiple edges between the same pair of nodes into
    # one, keeping only the last edge's attributes. If prepped contains a duplicated
    # (combustor_node, generator_node) pair -- e.g. because upstream deduplication of
    # the crosswalk failed to catch it -- that row disappears with no warning.
    if len(edge_list) != len(prepped):
        raise AssertionError(
            "Expected make_subplant_ids to preserve row count, but networkx's graph "
            f"construction collapsed {len(prepped) - len(edge_list)} duplicate "
            "(combustor_node, generator_node) edge(s). This likely means the "
            "crosswalk contains a duplicated EPA unit/EIA generator association "
            f"within a plant. Input had {len(prepped)} rows, output has "
            f"{len(edge_list)}."
        )

    # Fold in unit_id_pudl connectivity via a separate copy of the graph, purely to
    # determine which combustor/generator components should be merged. These
    # synthetic generator<->unit edges must never appear in the crosswalk edge list
    # returned above, since they don't correspond to a crosswalk row.
    connectivity_graph = graph.copy()
    unit_edges = prepped.loc[
        prepped["unit_id_pudl"].notna(), ["generator_node", "unit_node"]
    ].drop_duplicates()
    connectivity_graph.add_edges_from(unit_edges.itertuples(index=False, name=None))

    # Assign subplant_id directly, per plant, as each connected component is
    # discovered -- no plant-spanning "global" ID is ever created. Every node in a
    # component shares one plant_id_eia (node identities embed it, and crosswalk
    # edges never span plants), so pulling it off any single node in the component
    # is enough to know which plant's counter to use.
    next_subplant_id: dict[int, int] = collections.defaultdict(int)
    subplant_id_by_node = {}
    for node_set in nx.connected_components(connectivity_graph):
        assert nx.algorithms.bipartite.is_bipartite(
            connectivity_graph.subgraph(node_set)
        ), f"non-bipartite node_set={node_set}"
        # networkx types graph nodes as opaque Hashable; ours are always the
        # (type_tag, plant_id_eia, natural_id) tuples built in _prep_for_networkx.
        plant_id_eia = next(iter(node_set))[1]  # type: ignore[bad-index]
        subplant_id = next_subplant_id[plant_id_eia]
        next_subplant_id[plant_id_eia] += 1
        subplant_id_by_node.update(dict.fromkeys(node_set, subplant_id))

    # Safe to map through a plain dict here: every node embeds a real plant_id_eia
    # and, for rows missing a natural id, a per-row sentinel (see
    # _prep_for_networkx), so no two distinct nodes are ever null/equal-looking in a
    # way that could make pandas silently collapse them.
    edge_list["subplant_id"] = edge_list["combustor_node"].map(subplant_id_by_node)
    return edge_list


def make_subplant_ids(crosswalk: pd.DataFrame) -> pd.DataFrame:
    """Identify sub-plants in the EPA/EIA crosswalk graph.

    In graph analysis terminology, the crosswalk is a list of edges between nodes (EPA
    emissions units and EIA generators) in a bipartite graph. A third node type, EIA-860
    boiler-generator ``unit_id_pudl`` groupings, is folded into the same graph as well,
    connecting generators that share a ``unit_id_pudl`` even where the EPA crosswalk
    doesn't connect them directly (see :func:`_subplant_ids_from_prepped_crosswalk`).
    The networkx python package provides functions to analyze this graph and extract
    disjoint subgraphs (groups of units, generators, and unit_id_pudl groupings that are
    connected to each other). These are the distinct power plants. To avoid a name
    collision with plant_id, we term these collections 'subplants', and identify them
    with a subplant_id that is unique within each plant_id. Subplants are thus
    identified with the composite key (plant_id_eia, subplant_id).

    Through this analysis, we found that 56% of plant_ids contain multiple distinct
    subplants, and 11% contain subplants with different technology types, such as a gas
    boiler and gas turbine (not in a combined cycle).

    Any row filtering should be done before this step if desired. Rows that are
    duplicates with respect to the EPA unit/EIA generator association -- e.g. two
    crosswalk rows that only differ in ``plant_id_epa``, ``generator_id_epa``, or
    ``boiler_id`` -- are collapsed here explicitly, since silently leaving that to the
    graph construction below would make its row-count guarantee (see
    :func:`_subplant_ids_from_prepped_crosswalk`) fail on real data. ``plant_id_epa``
    is excluded from the dedup key (rather than just omitted from the output, like
    ``generator_id_epa``/``boiler_id``) because the same EPA unit/EIA generator edge
    can legitimately show up tagged with more than one ``plant_id_epa`` -- e.g. EPA
    renaming a CAMD plant ID over time, independent of any EIA-side plant ID change --
    and node identity here is keyed on ``plant_id_eia``, not ``plant_id_epa`` (see the
    note above).

    Note that sub-plant ids should be used in conjunction with ``plant_id_eia`` rather
    than ``plant_id_epa`` because the former is more granular and integrated into CEMS
    during the transform process.

    Args:
        crosswalk: The core_epa__assn_eia_epacamd crosswalk

    Returns:
        An edge list connecting EPA units to EIA generators, with connected pieces
        issued a subplant_id
    """
    crosswalk = crosswalk.drop_duplicates(
        subset=[
            "plant_id_eia",
            "emissions_unit_id_epa",
            "generator_id",
            "unit_id_pudl",
        ]
    )
    edge_list = _prep_for_networkx(crosswalk)
    edge_list = _subplant_ids_from_prepped_crosswalk(edge_list)
    return edge_list


#############################
# Augmentation of subplant_id
#############################


def manually_update_subplant_id(subplant_crosswalk: pd.DataFrame) -> pd.DataFrame:
    """Manually update the subplant_id for ``plant_id_eia`` 1391.

    This function lumps all records within ``plant_id_eia`` 1391 into the same
    ``subplant_id`` group. See `comment <https://github.com/singularity-energy/open-grid-emissions/pull/142#issuecomment-1186579260>_`
    for explanation of why.

    This should be able to be removed once the subplant crosswalk includes
    boiler-generator id matches. See https://github.com/catalyst-cooperative/pudl/issues/5681.

    Unlike :func:`correct_epa_eia_plant_id_mapping` (removed, folded into
    ``epa_eia_crosswalk_manual.csv`` -- see issue #5776), this isn't a crosswalk edge
    correction: it overrides the *subplant grouping* after ``make_subplant_ids`` has
    already run. Migrating it into the same manual-override table would require first
    understanding whether the missing connectivity it papers over could instead be
    expressed as an ordinary crosswalk edge (so the graph groups it correctly on its
    own), which is a separate, unresolved design question -- left as-is for now.
    """
    # set all generators in plant 1391 to the same subplant
    subplant_crosswalk.loc[
        subplant_crosswalk["plant_id_eia"] == 1391, "subplant_id"
    ] = 1

    return subplant_crosswalk
