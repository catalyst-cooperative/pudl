"""Dagster assets for cross-dataset glue tables.

This module defines assets that build the association tables linking related records
across multiple datasets, including FERC, EIA, and EPA CAMD. Put asset definitions here
when they create or refine those crosswalk-style tables and supporting relationships,
rather than the domain-specific transforms for any one source dataset.
"""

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

MANUAL_EPACAMD_EIA_CROSSWALK_CSV = (
    PUDL_PACKAGE_DATA_PATH / "glue" / "epa_eia_crosswalk_manual.csv"
)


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


def _crosswalk_report_years() -> list[int]:
    """All years where both EIA-860 and EPA CEMS report data.

    core_epa__assn_eia_epacamd is extended to cover this full range (#5777) --
    whichever years EIA-860 and EPA CEMS both cover is the range a plant/generator to
    EPA unit mapping could actually be used for, regardless of which years PUDL has
    so far run EPA's crosswalk-matching code against.

    Returns:
        A sorted list of years present in both the EIA-860 and EPA CEMS working
        partitions.
    """
    eia860_years = set(DataSource.from_id("eia860").working_partitions["years"])
    epacems_years = {
        int(year_quarter[:4])
        for year_quarter in DataSource.from_id("epacems").working_partitions[
            "year_quarters"
        ]
    }
    return sorted(eia860_years & epacems_years)


def _backfill_and_forward_fill_report_years(
    crosswalk_clean: pd.DataFrame,
) -> pd.DataFrame:
    """Extend the automated crosswalk's native years to the full EIA-860/CEMS overlap.

    core_epa__assn_eia_epacamd's native data only covers the years PUDL has so far run
    EPA's crosswalk-matching code against (currently 2018-2024) -- PUDL re-runs that
    code for each new year of EIA-860/923 data it processes, rather than just
    archiving a single, EPA-published file, so the limited range is a reflection of
    which years' EIA data this reprocessing has been run for so far, not evidence the
    mapping doesn't apply outside that window (#5777). This leaves those native years
    completely unchanged -- any real difference within them (e.g. plant_id_epa 63628's
    EIA plant ID changing between the 2018 and 2019 runs, handled in
    _core_epa__assn_eia_epacamd_unique) stays exactly as produced -- and only adds
    replicated rows for years outside the native range.

    Both backfilling and forward-filling are done per (plant_id_epa,
    emissions_unit_id_epa) key rather than from a single global anchor year, because
    EPA's crosswalk-matching code sometimes fails to match a unit for a year or two
    right at the edge of its real CEMS-reporting life, in either direction, even
    within the native range:

    - A newly built unit may get no native match until a year or two after it starts
      reporting real CEMS data (e.g. plant_id_epa 60925's unit "CT1" has real CEMS
      data from 2020 but no native match until 2021).
    - A long-running unit may stop getting a native match a year or more before its
      real CEMS data stops (e.g. plant_id_epa 55248's units "CT4"-"CT7" have no
      native match after 2018, even though real CEMS data continues through the
      present).

    For each key, its own earliest native report_year's rows are copied back to every
    year from the start of _crosswalk_report_years() through the year before that
    key's own earliest year, and its own latest native report_year's rows are copied
    forward to every year from the year after that key's own latest year through the
    end of _crosswalk_report_years(). A key whose earliest/latest native year matches
    the global earliest/latest native year gets exactly the same result as a single
    global anchor would have produced.

    Args:
        crosswalk_clean: the cleaned automated crosswalk, with its native report_year
            range (currently 2018-2024).

    Returns:
        crosswalk_clean extended to cover every year in _crosswalk_report_years(),
        with the native years unchanged.
    """
    report_years = _crosswalk_report_years()
    key_cols = ["plant_id_epa", "emissions_unit_id_epa"]
    bound_cols = ["_key_earliest_year", "_key_latest_year"]

    with_key_bounds = crosswalk_clean.assign(
        _key_earliest_year=crosswalk_clean.groupby(key_cols)["report_year"].transform(
            "min"
        ),
        _key_latest_year=crosswalk_clean.groupby(key_cols)["report_year"].transform(
            "max"
        ),
    )

    earliest_rows = with_key_bounds.loc[
        with_key_bounds["report_year"] == with_key_bounds["_key_earliest_year"]
    ]
    backfilled_parts = []
    for earliest_year_raw, group in earliest_rows.groupby("_key_earliest_year"):
        earliest_year: int = earliest_year_raw  # type: ignore[bad-assignment]
        backfilled_parts += [
            group.drop(columns=bound_cols).assign(report_year=year)
            for year in report_years
            if year < earliest_year
        ]
    backfilled = (
        pd.concat(backfilled_parts, ignore_index=True)
        if backfilled_parts
        else crosswalk_clean.iloc[0:0]
    )

    latest_rows = with_key_bounds.loc[
        with_key_bounds["report_year"] == with_key_bounds["_key_latest_year"]
    ]
    forward_filled_parts = []
    for latest_year_raw, group in latest_rows.groupby("_key_latest_year"):
        latest_year: int = latest_year_raw  # type: ignore[bad-assignment]
        forward_filled_parts += [
            group.drop(columns=bound_cols).assign(report_year=year)
            for year in report_years
            if year > latest_year
        ]
    forward_filled = (
        pd.concat(forward_filled_parts, ignore_index=True)
        if forward_filled_parts
        else crosswalk_clean.iloc[0:0]
    )

    return pd.concat([backfilled, crosswalk_clean, forward_filled], ignore_index=True)


@dg.asset(
    required_resource_keys={"global_data_config"},
    io_manager_key="parquet_io_manager",
    check_specs=[
        dg.AssetCheckSpec(
            name="manual_crosswalk_mapping_types_valid",
            asset="core_epa__assn_eia_epacamd",
            blocking=True,
            description=(
                "epa_eia_crosswalk_manual.csv's mapping_type is always 'addition' "
                "or 'deletion'."
            ),
        ),
        dg.AssetCheckSpec(
            name="manual_crosswalk_no_exact_duplicates",
            asset="core_epa__assn_eia_epacamd",
            blocking=True,
            description="epa_eia_crosswalk_manual.csv has no exact duplicate rows.",
        ),
        dg.AssetCheckSpec(
            name="manual_crosswalk_start_before_end",
            asset="core_epa__assn_eia_epacamd",
            blocking=True,
            description=(
                "epa_eia_crosswalk_manual.csv's start_year is never after its end_year."
            ),
        ),
        dg.AssetCheckSpec(
            name="manual_crosswalk_no_ambiguous_duplicates",
            asset="core_epa__assn_eia_epacamd",
            blocking=True,
            description=(
                "No edge is declared with the same mapping_type over overlapping "
                "years more than once."
            ),
        ),
        dg.AssetCheckSpec(
            name="manual_crosswalk_no_contradictions",
            asset="core_epa__assn_eia_epacamd",
            blocking=True,
            description="No edge is both added and deleted over overlapping years.",
        ),
        dg.AssetCheckSpec(
            name="manual_crosswalk_target_transitions_tile_cleanly",
            asset="core_epa__assn_eia_epacamd",
            blocking=True,
            description=(
                "An EPA unit's addition-row targets over time have no gap, "
                "overlap, or open-ended bound at a transition."
            ),
        ),
        dg.AssetCheckSpec(
            name="manual_crosswalk_no_stale_additions",
            asset="core_epa__assn_eia_epacamd",
            blocking=True,
            description=(
                "Every addition row corrects at least one year where the "
                "automated crosswalk doesn't already have its edge."
            ),
        ),
        dg.AssetCheckSpec(
            name="manual_crosswalk_no_noop_deletions",
            asset="core_epa__assn_eia_epacamd",
            blocking=True,
            description=(
                "Every deletion row removes at least one year where the "
                "automated crosswalk has its edge."
            ),
        ),
        dg.AssetCheckSpec(
            name="manual_crosswalk_no_unresolved_conflicts",
            asset="core_epa__assn_eia_epacamd",
            blocking=True,
            description=(
                "Every other automated edge for an overridden unit is accounted "
                "for by a deletion, a sibling addition, or latest-year agreement."
            ),
        ),
        dg.AssetCheckSpec(
            name="manual_crosswalk_addition_targets_exist",
            asset="core_epa__assn_eia_epacamd",
            blocking=True,
            description=(
                "Every addition row's target EIA generator actually exists (only "
                "checked during a run covering every EIA year)."
            ),
        ),
    ],
)
def core_epa__assn_eia_epacamd(
    context,
    raw_pudl__assn_eia_epacamd: pd.DataFrame,
    core_eia__entity_generators: pd.DataFrame,
    core_eia__entity_boilers: pd.DataFrame,
):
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

    This reprocessing has so far only been run against 2018-2024 EIA data, which
    reflects how far this effort has gotten, not a claim that the mapping stops
    applying outside that window (#5777). To make this table usable for every year
    EIA-860 and EPA CEMS both report data (currently 2001-2025, see
    :func:`_crosswalk_report_years`), :func:`_backfill_and_forward_fill_report_years`
    extends the native 2018-2024 rows outward: years before 2018 get the 2018 run's
    rows, and years after 2024 get the 2024 run's rows, while the native 2018-2024 rows
    themselves are left completely unchanged.

    The automated crosswalk has known gaps and errors that can't be fixed by better
    matching logic alone, so :func:`_apply_manual_overrides` then layers on a
    manually reviewed override table (``epa_eia_crosswalk_manual.csv``, see
    :func:`_read_manual_epacamd_eia_crosswalk`). This runs before the fast-ETL
    restriction below so a manual override that targets a generator outside the
    currently loaded EIA years is filtered out the same way an automated row would be.
    Structural problems with that override table (duplicate/contradictory/ambiguous
    rows, stale overrides, unresolved conflicts, unknown generator targets) don't
    block this asset from materializing -- they're reported instead as a series of
    Dagster asset checks (see this asset's ``check_specs``), so a problem is surfaced
    clearly while still leaving the (possibly still-wrong) output available to
    inspect.

    Args:
        context: dagster keyword that provides access to resources and config. For this
            asset, this determines whether the years from the Eia860DataConfig object
            match the EIA860 working partitions. This indicates whether or not to
            restrict the crosswalk data so the tests don't fail on foreign key
            restraints.
        raw_pudl__assn_eia_epacamd: The result of running this module's extract() function.
        core_eia__entity_generators: The core_eia__entity_generator table.
        core_eia__entity_boilers: The core_eia__entity_boilerstable.

    Yields:
        The cleaned EPACAMD-EIA crosswalk DataFrame, followed by one
        :class:`dg.AssetCheckResult` per entry in ``check_specs``.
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
        .pipe(_backfill_and_forward_fill_report_years)
    )
    pudl_data_config = context.resources.global_data_config.pudl
    processing_all_eia_years = (
        pudl_data_config.eia.eia860.years
        == pudl_data_config.eia.eia860.data_source.working_partitions["years"]
    )

    manual_overrides = _read_manual_epacamd_eia_crosswalk()

    # Diagnose every structural problem with the manual override table up front, as
    # pure (non-raising) checks -- see this asset's check_specs. None of these block
    # _apply_manual_overrides below from running, so the asset still materializes
    # (for inspection) even when one of them would fail.
    unexpected_types = _unexpected_mapping_types(manual_overrides)
    exact_dupes = _exact_duplicate_rows(manual_overrides)
    reversed_bounds = _reversed_bound_rows(manual_overrides)
    overlapping_pairs = _overlapping_edge_pairs(manual_overrides)
    same_type_pairs = _same_type_overlap_pairs(overlapping_pairs)
    contradictory_pairs = _contradictory_pairs(overlapping_pairs)
    transition_problems = _ambiguous_target_transition_problems(manual_overrides)

    relevant_edges, report_years = _relevant_automated_edges(
        crosswalk_clean, manual_overrides
    )
    stale_additions, noop_deletions = _stale_override_problems(
        manual_overrides, relevant_edges, report_years
    )
    unresolved_conflicts = _unresolved_conflict_problems(
        manual_overrides, relevant_edges, report_years, max(report_years)
    )

    additions = manual_overrides.loc[manual_overrides["mapping_type"] == "addition"]
    if processing_all_eia_years:
        unknown_additions = _unknown_addition_targets(
            additions, core_eia__entity_generators
        )
    else:
        # core_eia__entity_generators only has the currently loaded EIA years'
        # generators during fast ETL, so it can't validate every addition's target
        # against the full universe of real generators -- this check is skipped
        # (reported as passed) rather than run inconclusively.
        unknown_additions = additions.iloc[0:0]

    crosswalk_clean = _apply_manual_overrides(crosswalk_clean, manual_overrides)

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

    yield dg.Output(crosswalk_clean)
    yield dg.AssetCheckResult(
        check_name="manual_crosswalk_mapping_types_valid",
        passed=not unexpected_types,
        metadata={"unexpected_types": sorted(str(t) for t in unexpected_types)},
    )
    yield dg.AssetCheckResult(
        check_name="manual_crosswalk_no_exact_duplicates",
        passed=exact_dupes.empty,
        metadata={"n_duplicate_rows": len(exact_dupes)},
    )
    yield dg.AssetCheckResult(
        check_name="manual_crosswalk_start_before_end",
        passed=reversed_bounds.empty,
        metadata={"n_reversed_bound_rows": len(reversed_bounds)},
    )
    yield dg.AssetCheckResult(
        check_name="manual_crosswalk_no_ambiguous_duplicates",
        passed=same_type_pairs.empty,
        metadata={"n_ambiguous_pairs": len(same_type_pairs)},
    )
    yield dg.AssetCheckResult(
        check_name="manual_crosswalk_no_contradictions",
        passed=contradictory_pairs.empty,
        metadata={"n_contradictory_pairs": len(contradictory_pairs)},
    )
    yield dg.AssetCheckResult(
        check_name="manual_crosswalk_target_transitions_tile_cleanly",
        passed=not transition_problems,
        metadata={
            "problem_units": dg.MetadataValue.json(
                [str(p) for p in transition_problems[:20]]
            ),
        },
    )
    yield dg.AssetCheckResult(
        check_name="manual_crosswalk_no_stale_additions",
        passed=not stale_additions,
        metadata={
            "stale_additions": dg.MetadataValue.json(
                [str(a) for a in stale_additions[:20]]
            ),
        },
    )
    yield dg.AssetCheckResult(
        check_name="manual_crosswalk_no_noop_deletions",
        passed=not noop_deletions,
        metadata={
            "noop_deletions": dg.MetadataValue.json(
                [str(d) for d in noop_deletions[:20]]
            ),
        },
    )
    yield dg.AssetCheckResult(
        check_name="manual_crosswalk_no_unresolved_conflicts",
        passed=not unresolved_conflicts,
        metadata={
            "unresolved_conflicts": dg.MetadataValue.json(
                [str(c) for c in unresolved_conflicts[:20]]
            ),
        },
    )
    yield dg.AssetCheckResult(
        check_name="manual_crosswalk_addition_targets_exist",
        passed=unknown_additions.empty,
        metadata={
            "n_unknown_addition_targets": len(unknown_additions),
            "checked": processing_all_eia_years,
        },
    )


@dg.asset
def _core_epa__assn_eia_epacamd_unique(
    core_epa__assn_eia_epacamd: pd.DataFrame,
) -> pd.DataFrame:
    """Intermediate asset that contains all unique core_epa__assn_eia_epacamd matches.

    The core_epa__assn_eia_epacamd asset contains crosswalk matches for every year in
    _crosswalk_report_years() (#5777), most of which just replicate the native
    2018-2024 data (see _backfill_and_forward_fill_report_years). This means there are
    many duplicate matches across years. core_epa__assn_eia_epacamd_subplant_ids
    builds its subplant graph once from a single, year-agnostic mapping (#5777, see
    its docstring), so this asset drops duplicates to serve as that input. CEMS and
    MATS, by contrast, each join against one report_year's own slice of
    core_epa__assn_eia_epacamd directly (see pudl.transform.epacems and
    pudl.transform.epamats), since they need that genuine year-to-year variation
    preserved, not collapsed. This asset will not itself be written to the PUDL DB.
    This asset will also address conflicting matches -- a mapping that genuinely
    changed at some point within the native years, like plant_id_epa 63628's EIA
    plant ID changing between the 2018 and 2019 runs of EPA's crosswalk-matching code
    -- by taking the match from the most recent year. A manual override
    (:func:`_apply_manual_overrides`) with a bounded ``start_year``/``end_year`` can
    now also legitimately make a unit's mapping differ across years, on purpose
    rather than by surprise, so this asset's assertions below only apply to units
    that no manual override row touches -- a genuinely new, unreviewed automated
    mismatch should still fail loudly here, but a reviewed, deliberate one should not.

    Args:
        core_epa__assn_eia_epacamd: Cleaned crosswalk with duplicate matches.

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

    # Manually reviewed units are expected to differ across years on purpose (that's
    # the whole point of a bounded start_year/end_year override), so they're exempt
    # from the hardcoded assertions below.
    manually_reviewed_units = _read_manual_epacamd_eia_crosswalk()[
        ["plant_id_epa", "emissions_unit_id_epa"]
    ].drop_duplicates()
    unreviewed_mismatches = one_to_many.merge(
        manually_reviewed_units.assign(_manually_reviewed=True),
        on=["plant_id_epa", "emissions_unit_id_epa"],
        how="left",
    )
    unreviewed_mismatches = unreviewed_mismatches.loc[
        unreviewed_mismatches["_manually_reviewed"].isna()
    ].drop(columns="_manually_reviewed")

    if (
        not unreviewed_mismatches.empty
    ):  # When running the fast ETL, there are no rows of data here.
        # Assert some expectations about the duplicated matches. This is a known,
        # narrowly-scoped case (plant_id_epa 63628's EIA plant ID changed from 2953 to
        # 63628 between the 2018 and 2019 runs of EPA's crosswalk-matching code) -- a
        # genuinely new conflict should fail loudly here rather than be silently
        # resolved, so it gets reviewed (and, if real, added to the manual override
        # table).
        affected_units = unreviewed_mismatches[
            ["plant_id_epa", "emissions_unit_id_epa"]
        ].drop_duplicates()
        assert len(affected_units) <= 8, (
            f"{len(affected_units)} units found with changes in matches over time."
        )
        assert set(unreviewed_mismatches.plant_id_eia.unique()) == {2953, 63628}
        # Check there are only two distinct years of data per unit, so we can
        # unambiguously identify which to drop below.
        assert unreviewed_mismatches.report_year.nunique() == 2

    # For each affected unit (both the hardcoded case above and any manually
    # reviewed one), drop every segment except the one with the most recent
    # report_year.
    is_most_recent_segment = (
        one_to_many.groupby(["plant_id_epa", "emissions_unit_id_epa"])[
            "report_year"
        ].transform("max")
        == one_to_many["report_year"]
    )
    return core_epa__assn_eia_epacamd.drop(
        one_to_many[~is_most_recent_segment].index
    ).drop(columns=["report_year"])


MANUAL_CROSSWALK_EDGE_COLS = [
    "plant_id_epa",
    "emissions_unit_id_epa",
    "plant_id_eia",
    "generator_id",
]


def _read_manual_epacamd_eia_crosswalk() -> pd.DataFrame:
    """Load the manually reviewed EPA-EIA crosswalk override table.

    ``epa_eia_crosswalk_manual.csv`` is a manually reviewed set of corrections to the
    automated EPA-EIA crosswalk (:ref:`core_epa__assn_eia_epacamd`), migrated from
    Open Grid Emissions' equivalent table. Each row adds or removes one specific
    ``(plant_id_epa, emissions_unit_id_epa, plant_id_eia, generator_id)`` edge -- see
    :func:`_apply_manual_overrides` -- for every ``report_year`` within its
    ``start_year``/``end_year`` bounds (inclusive; a blank bound is open-ended, and
    both blank means every year the automated crosswalk covers).

    This function only reads and type-casts the table -- it doesn't validate its
    contents. Structural validation (duplicate/contradictory/ambiguous rows, stale
    overrides, unresolved conflicts, unknown generator targets) instead runs as a
    series of Dagster asset checks on :func:`core_epa__assn_eia_epacamd`, so a
    problem with this table is surfaced clearly without preventing that asset (and
    this one) from materializing and being inspected.

    Returns:
        The manual override table, with ``mapping_type`` ordinarily ``"addition"`` or
        ``"deletion"`` -- see the ``manual_crosswalk_mapping_types_valid`` check.
    """
    manual = pd.read_csv(
        MANUAL_EPACAMD_EIA_CROSSWALK_CSV,
        usecols=[*MANUAL_CROSSWALK_EDGE_COLS, "start_year", "end_year", "mapping_type"],
    ).pipe(apply_pudl_dtypes, field_namespace="eia")
    manual["start_year"] = manual["start_year"].astype("Int64")
    manual["end_year"] = manual["end_year"].astype("Int64")
    return manual


def _unexpected_mapping_types(manual: pd.DataFrame) -> set:
    """Values in ``mapping_type`` other than ``"addition"`` or ``"deletion"``."""
    return set(manual["mapping_type"]) - {"addition", "deletion"}


def _exact_duplicate_rows(manual: pd.DataFrame) -> pd.DataFrame:
    """Rows of ``manual`` that exactly duplicate another row (same edge, bounds, type)."""
    dupes = manual.duplicated(
        subset=[*MANUAL_CROSSWALK_EDGE_COLS, "start_year", "end_year", "mapping_type"],
        keep=False,
    )
    return manual.loc[dupes]


def _reversed_bound_rows(manual: pd.DataFrame) -> pd.DataFrame:
    """Rows of ``manual`` whose ``start_year`` is after their ``end_year``."""
    reversed_bounds = (
        manual["start_year"].notna()
        & manual["end_year"].notna()
        & (manual["start_year"] > manual["end_year"])
    )
    return manual.loc[reversed_bounds]


def _overlapping_edge_pairs(manual: pd.DataFrame) -> pd.DataFrame:
    """Self-join every row of ``manual`` against every other row sharing the same edge.

    Returns, for each edge, every pair of declarations whose year bounds overlap --
    shared setup for :func:`_same_type_overlap_pairs` and
    :func:`_contradictory_pairs`.
    """
    indexed = manual.reset_index(names="_row")
    pairs = indexed.merge(indexed, on=MANUAL_CROSSWALK_EDGE_COLS, suffixes=("_1", "_2"))
    pairs = pairs.loc[pairs["_row_1"] < pairs["_row_2"]]
    overlaps = (
        pairs["start_year_1"].isna()
        | pairs["end_year_2"].isna()
        | (pairs["start_year_1"] <= pairs["end_year_2"])
    ) & (
        pairs["start_year_2"].isna()
        | pairs["end_year_1"].isna()
        | (pairs["start_year_2"] <= pairs["end_year_1"])
    )
    return pairs.loc[overlaps]


def _same_type_overlap_pairs(pairs: pd.DataFrame) -> pd.DataFrame:
    """Of :func:`_overlapping_edge_pairs`, pairs declaring the same edge the same way."""
    return pairs.loc[pairs["mapping_type_1"] == pairs["mapping_type_2"]]


def _contradictory_pairs(pairs: pd.DataFrame) -> pd.DataFrame:
    """Of :func:`_overlapping_edge_pairs`, pairs that both add and delete the same edge."""
    return pairs.loc[pairs["mapping_type_1"] != pairs["mapping_type_2"]]


def _validate_manual_overrides_schema(manual: pd.DataFrame) -> None:
    """Check epa_eia_crosswalk_manual.csv for internal consistency.

    A standalone, assert-raising convenience wrapper around the same checks that run
    as Dagster asset checks on :func:`core_epa__assn_eia_epacamd` (see
    ``_exact_duplicate_rows``, ``_reversed_bound_rows``, ``_same_type_overlap_pairs``,
    ``_contradictory_pairs``, and ``_ambiguous_target_transition_problems``) --
    useful for validating the table in isolation (e.g. in a script or a test)
    without needing a Dagster run.

    Five checks, all purely within the manual override table itself -- no automated
    crosswalk data needed:

    * no exact duplicate rows;
    * ``start_year <= end_year`` whenever both are set;
    * no two rows declare the same edge with the same ``mapping_type`` over
      overlapping years -- an ambiguous duplicate, which should be merged into one
      row or have one of the two removed;
    * no row adds an edge that another row deletes over overlapping years -- a
      self-contradiction (the edge can't be both present and absent in the same
      year);
    * when an EPA unit's addition rows target more than one EIA generator over
      time, the distinct year-ranges those targets cover must tile the timeline
      cleanly, with no gap or overlap between consecutive ranges -- see
      :func:`_assert_no_ambiguous_target_transitions`.

    Args:
        manual: :func:`_read_manual_epacamd_eia_crosswalk`'s output so far.
    """
    dupes = _exact_duplicate_rows(manual)
    assert dupes.empty, (
        f"epa_eia_crosswalk_manual.csv has exact duplicate row(s):\n{dupes}"
    )

    reversed_bounds = _reversed_bound_rows(manual)
    assert reversed_bounds.empty, (
        "epa_eia_crosswalk_manual.csv has row(s) with start_year after end_year:\n"
        f"{reversed_bounds}"
    )

    pairs = _overlapping_edge_pairs(manual)
    report_cols = ["_row_1", "_row_2", *MANUAL_CROSSWALK_EDGE_COLS]

    same_type = _same_type_overlap_pairs(pairs)
    assert same_type.empty, (
        "epa_eia_crosswalk_manual.csv has ambiguous duplicate row(s): the same edge "
        f"declared with the same mapping_type over overlapping years:\n"
        f"{same_type[report_cols]}"
    )

    contradictions = _contradictory_pairs(pairs)
    assert contradictions.empty, (
        "epa_eia_crosswalk_manual.csv has self-contradictory row(s): the same edge "
        f"both added and deleted over overlapping years:\n{contradictions[report_cols]}"
    )

    _assert_no_ambiguous_target_transitions(manual)


def _target_periods(unit_additions: pd.DataFrame) -> list[tuple]:
    """Group one EPA unit's addition rows into distinct (bounds, targets) periods.

    Addition rows that declare the same (``start_year``, ``end_year``) bounds are
    grouped into a single period together, regardless of how many different targets
    they declare -- that's the legitimate "one EPA unit feeds several EIA
    generators" pattern (e.g. a shared steam turbine), not a timeline transition.
    Returns periods sorted by ``start_year`` (an unset ``start_year`` sorts first),
    as ``(start_year, end_year, {target, ...})`` tuples.
    """
    periods: dict[tuple, set] = {}
    for row in unit_additions.itertuples():
        periods.setdefault((row.start_year, row.end_year), set()).add(
            (row.plant_id_eia, row.generator_id)
        )
    return sorted(
        ((*bounds, targets) for bounds, targets in periods.items()),
        key=lambda p: -(2**31) if pd.isna(p[0]) else p[0],
    )


def _ambiguous_target_transition_problems(manual: pd.DataFrame) -> list:
    """Of each EPA unit's addition-row target periods, which don't tile time cleanly.

    When an EPA unit's manual addition rows cover more than one distinct
    (``start_year``, ``end_year``) period -- i.e. the unit's target changed at
    some point, as opposed to several targets sharing one period (see
    :func:`_target_periods`) -- consecutive periods must be contiguous: the next
    period's ``start_year`` must be exactly the previous period's ``end_year`` plus
    one, with neither bound left blank at that boundary. Anything else is
    ambiguous: an open-ended bound on either side of the boundary, a gap where
    neither period's target applies (silently falling back to whatever the
    automated crosswalk happens to produce there), or an overlap where both
    periods' targets would apply simultaneously, as in the motivating example of
    one addition row bounded ``(None, 2017)`` and another ``(2011, None)`` for the
    same unit -- both open-ended, so they'd overlap for 2011-2017 without this
    check catching it.

    Returns a list of ``(key, periods)`` problems; empty means every unit's
    targets tile cleanly.
    """
    additions = manual.loc[manual["mapping_type"] == "addition"]
    problems = []
    for key, grp in additions.groupby(
        ["plant_id_epa", "emissions_unit_id_epa"], dropna=False
    ):
        periods = _target_periods(grp)
        if len(periods) < 2:
            continue
        for (_, end_1, _), (start_2, _, _) in zip(periods, periods[1:], strict=False):
            if pd.isna(end_1) or pd.isna(start_2) or start_2 != end_1 + 1:
                problems.append((key, periods))
                break
    return problems


def _assert_no_ambiguous_target_transitions(manual: pd.DataFrame) -> None:
    """Assert-raising wrapper around :func:`_ambiguous_target_transition_problems`."""
    problems = _ambiguous_target_transition_problems(manual)
    assert not problems, (
        "epa_eia_crosswalk_manual.csv has EPA unit(s) whose addition-row targets "
        "don't tile the timeline cleanly -- a gap, overlap, or open-ended bound at "
        f"a transition between targets:\n{problems}"
    )


def _applicable_years(report_years: list, start_year, end_year) -> list:
    """Which of ``report_years`` fall within an override row's inclusive bounds."""
    return [
        y
        for y in report_years
        if (pd.isna(start_year) or y >= start_year)
        and (pd.isna(end_year) or y <= end_year)
    ]


def _year_bounds_overlap(s1, e1, s2, e2) -> bool:
    """Whether two inclusive, possibly-open-ended year ranges share any year."""
    lower_ok = pd.isna(s1) or pd.isna(e2) or s1 <= e2
    upper_ok = pd.isna(s2) or pd.isna(e1) or s2 <= e1
    return lower_ok and upper_ok


def _stale_override_problems(
    manual_overrides: pd.DataFrame, relevant_edges: set, report_years: list
) -> tuple[list, list]:
    """Of ``manual_overrides``, which addition rows are redundant and deletions are no-ops.

    An addition row is fully redundant when the automated crosswalk already has its
    edge for every one of its applicable years -- it isn't correcting anything, so
    it should be removed rather than kept "just in case". A deletion row is a no-op
    when the automated crosswalk never has its edge for any applicable year -- it
    isn't deleting anything either.

    Returns ``(stale_additions, noop_deletions)``; both empty means nothing is stale.
    """
    additions = manual_overrides.loc[manual_overrides["mapping_type"] == "addition"]
    deletions = manual_overrides.loc[manual_overrides["mapping_type"] == "deletion"]

    stale_additions = []
    for row in additions.itertuples():
        years = _applicable_years(report_years, row.start_year, row.end_year)
        edge = (
            row.plant_id_epa,
            row.emissions_unit_id_epa,
            row.plant_id_eia,
            row.generator_id,
        )
        if years and all((*edge, y) in relevant_edges for y in years):
            stale_additions.append(edge)

    noop_deletions = []
    for row in deletions.itertuples():
        years = _applicable_years(report_years, row.start_year, row.end_year)
        edge = (
            row.plant_id_epa,
            row.emissions_unit_id_epa,
            row.plant_id_eia,
            row.generator_id,
        )
        if years and not any((*edge, y) in relevant_edges for y in years):
            noop_deletions.append(edge)

    return stale_additions, noop_deletions


def _assert_no_stale_overrides(
    manual_overrides: pd.DataFrame, relevant_edges: set, report_years: list
) -> None:
    """Assert-raising wrapper around :func:`_stale_override_problems`."""
    stale_additions, noop_deletions = _stale_override_problems(
        manual_overrides, relevant_edges, report_years
    )
    assert not stale_additions, (
        "epa_eia_crosswalk_manual.csv has addition row(s) that are fully redundant "
        f"with the automated crosswalk for every applicable year:\n{stale_additions}"
    )
    assert not noop_deletions, (
        "epa_eia_crosswalk_manual.csv has deletion row(s) that never match anything "
        f"in the automated crosswalk (no-op):\n{noop_deletions}"
    )


def _unresolved_edges_for_addition(
    row,
    other_rows: pd.DataFrame,
    existing_edges: set,
    row_includes_latest: bool,
    latest_year_edges: set,
) -> list:
    """Of ``existing_edges``, which aren't accounted for by another manual row or by consensus.

    An edge in ``existing_edges`` (an edge the automated crosswalk produces for this
    unit, other than ``row``'s own target) is accounted for, and left out of the
    returned list, when any of the following holds:

    * another row in ``other_rows`` (a sibling addition or a deletion) declares that
      same edge over years overlapping ``row``'s bounds -- an addition means the unit
      legitimately maps to more than one EIA generator (e.g. a shared steam
      turbine), a deletion means the edge is already being removed;
    * ``row_includes_latest`` is true and that edge is also one the automated
      crosswalk produces in its latest year (``latest_year_edges``) -- read as a
      deliberate decision to let the old and new mapping coexist going forward,
      rather than an unreviewed leftover.

    Everything else is returned as unresolved: an automated mapping for this unit
    that ``row``'s correction doesn't address and nothing else explains.
    """
    key = (row.plant_id_epa, row.emissions_unit_id_epa)
    unresolved = []
    for edge in existing_edges:
        same_edge_rows = other_rows.loc[
            (other_rows["plant_id_eia"] == edge[0])
            & (other_rows["generator_id"] == edge[1])
        ]
        protected = any(
            _year_bounds_overlap(
                row.start_year, row.end_year, other.start_year, other.end_year
            )
            for other in same_edge_rows.itertuples()
        )
        if protected or (row_includes_latest and (*key, *edge) in latest_year_edges):
            continue
        unresolved.append(
            (key, (row.plant_id_eia, row.generator_id), "vs_unresolved_edge", edge)
        )
    return unresolved


def _unresolved_conflict_problems(
    manual_overrides: pd.DataFrame,
    relevant_edges: set,
    report_years: list,
    latest_year: int,
) -> list:
    """Of ``manual_overrides``, which addition rows leave another automated edge unaccounted for.

    Every other edge the automated crosswalk produces for an overridden unit, over
    an addition row's applicable years, must be accounted for: deleted by a
    deletion row, declared by a sibling addition row (a unit that legitimately maps
    to more than one EIA generator, e.g. a shared steam turbine), or matching the
    crosswalk's latest-year mapping when the addition row's own bounds extend to
    the latest year (a deliberate decision to let both the old and new mapping
    coexist going forward). Anything else is a real, unreviewed conflict.

    Returns a list of unresolved conflicts; empty means every addition row's other
    edges are accounted for.
    """
    additions = manual_overrides.loc[manual_overrides["mapping_type"] == "addition"]
    latest_year_edges = {e[:4] for e in relevant_edges if e[4] == latest_year}

    unresolved = []
    for row in additions.itertuples():
        key = (row.plant_id_epa, row.emissions_unit_id_epa)
        years = _applicable_years(report_years, row.start_year, row.end_year)
        if not years:
            continue
        existing_edges = {
            e[2:4]
            for e in relevant_edges
            if e[0] == key[0] and e[1] == key[1] and e[4] in years
        }
        existing_edges.discard((row.plant_id_eia, row.generator_id))
        if not existing_edges:
            continue

        other_rows = manual_overrides.loc[
            (manual_overrides.index != row.Index)
            & (manual_overrides["plant_id_epa"] == key[0])
            & (manual_overrides["emissions_unit_id_epa"] == key[1])
        ]
        unresolved += _unresolved_edges_for_addition(
            row, other_rows, existing_edges, latest_year in years, latest_year_edges
        )

    return unresolved


def _assert_no_unresolved_conflicts(
    manual_overrides: pd.DataFrame,
    relevant_edges: set,
    report_years: list,
    latest_year: int,
) -> None:
    """Assert-raising wrapper around :func:`_unresolved_conflict_problems`."""
    unresolved = _unresolved_conflict_problems(
        manual_overrides, relevant_edges, report_years, latest_year
    )
    assert not unresolved, (
        "epa_eia_crosswalk_manual.csv has addition row(s) that leave an unresolved "
        "conflict: the automated crosswalk shows another edge for the same unit "
        "that isn't deleted, declared by a sibling addition, or latest-year-"
        f"protected:\n{unresolved}"
    )


def _relevant_automated_edges(
    crosswalk: pd.DataFrame, manual_overrides: pd.DataFrame
) -> tuple[set, list]:
    """Automated-crosswalk edges for every unit a manual override touches, plus report years.

    Shared setup for :func:`_stale_override_problems`/:func:`_unresolved_conflict_problems`
    (and their assert-raising counterparts): every ``(plant_id_epa,
    emissions_unit_id_epa, plant_id_eia, generator_id, report_year)`` edge the
    automated crosswalk produces, restricted to units named in ``manual_overrides``,
    plus the full sorted list of ``report_year`` values the automated crosswalk
    covers.

    Args:
        crosswalk: the automated crosswalk before any override is applied, after
            :func:`_backfill_and_forward_fill_report_years` -- always covers every
            ``report_year`` the automated crosswalk supports, regardless of which
            EIA years are currently loaded (see the caller in
            :func:`core_epa__assn_eia_epacamd`).
        manual_overrides: :func:`_read_manual_epacamd_eia_crosswalk`'s output.
    """
    keys = manual_overrides[["plant_id_epa", "emissions_unit_id_epa"]].drop_duplicates()
    relevant = crosswalk.merge(
        keys, on=["plant_id_epa", "emissions_unit_id_epa"], validate="m:1"
    )
    relevant_edges = set(
        relevant[[*MANUAL_CROSSWALK_EDGE_COLS, "report_year"]].itertuples(
            index=False, name=None
        )
    )
    report_years = sorted(crosswalk["report_year"].unique())
    return relevant_edges, report_years


def _validate_manual_overrides_against_crosswalk(
    crosswalk: pd.DataFrame, manual_overrides: pd.DataFrame
) -> None:
    """Check the manual override table against the automated crosswalk it corrects.

    An assert-raising convenience wrapper -- see :func:`_relevant_automated_edges`,
    :func:`_assert_no_stale_overrides`, and :func:`_assert_no_unresolved_conflicts`,
    which run as Dagster asset checks on :func:`core_epa__assn_eia_epacamd` instead.
    These checks compare declared override rows against what the automated
    crosswalk (before any override is applied) actually produces, so a future
    change to the automated matching logic that makes an override stale or newly
    conflicting is caught immediately rather than silently compounding.

    Args:
        crosswalk: see :func:`_relevant_automated_edges`.
        manual_overrides: :func:`_read_manual_epacamd_eia_crosswalk`'s output.
    """
    relevant_edges, report_years = _relevant_automated_edges(
        crosswalk, manual_overrides
    )
    _assert_no_stale_overrides(manual_overrides, relevant_edges, report_years)
    _assert_no_unresolved_conflicts(
        manual_overrides, relevant_edges, report_years, max(report_years)
    )


def _unknown_addition_targets(
    additions: pd.DataFrame, core_eia__entity_generators: pd.DataFrame
) -> pd.DataFrame:
    """Of ``additions``, which rows target an EIA generator that doesn't exist.

    Only meaningful when ``core_eia__entity_generators`` covers every EIA year (see
    the ``processing_all_eia_years`` caller in :func:`core_epa__assn_eia_epacamd`) --
    during a fast-ETL run restricted to a handful of years, a true addition can
    legitimately target a generator outside that narrow window, so callers should
    skip this check (or treat it as inconclusive) in that case.
    """
    known_generators = core_eia__entity_generators[
        ["plant_id_eia", "generator_id"]
    ].drop_duplicates()
    return additions.merge(
        known_generators,
        on=["plant_id_eia", "generator_id"],
        how="left",
        indicator=True,
    ).query("_merge == 'left_only'")


def _apply_manual_overrides(
    crosswalk: pd.DataFrame,
    manual_overrides: pd.DataFrame,
) -> pd.DataFrame:
    """Apply manually reviewed addition/deletion rows to the per-year crosswalk.

    Each row in ``manual_overrides`` adds or removes exactly one
    ``(plant_id_epa, emissions_unit_id_epa, plant_id_eia, generator_id)`` edge, for
    every ``report_year`` within its ``[start_year, end_year]`` bounds. No row ever
    stands in for "this is the only mapping for this EPA unit/EIA generator" --
    overrides touch only the specific edge they name, never anything else that EPA
    unit or EIA generator is mapped to -- so a unit that legitimately feeds more than
    one EIA generator (e.g. a shared steam turbine), or a generator fed by more than
    one EPA unit, is unaffected by an override aimed at a different edge. A
    correction (the automated crosswalk has a wrong mapping) is expressed as one
    deletion row for the wrong edge plus one addition row for the right one, not a
    single row that implicitly replaces everything for that unit.

    This is pure computation -- it applies ``manual_overrides`` as given, without
    validating them. :func:`core_epa__assn_eia_epacamd`, which calls this, runs that
    validation separately as a series of Dagster asset checks, so a problem with the
    override table is surfaced clearly without this function (or the asset)
    declining to produce output.

    Args:
        crosswalk: core_epa__assn_eia_epacamd so far, after
            :func:`_backfill_and_forward_fill_report_years`: one row per
            ``(plant_id_epa, emissions_unit_id_epa, plant_id_eia, generator_id,
            report_year)``.
        manual_overrides: :func:`_read_manual_epacamd_eia_crosswalk`'s output.

    Returns:
        ``crosswalk`` with manually deleted edges removed and manually added edges
        appended, for every ``report_year`` each override row's bounds cover.
    """
    additions = manual_overrides.loc[manual_overrides["mapping_type"] == "addition"]
    deletions = manual_overrides.loc[manual_overrides["mapping_type"] == "deletion"]

    report_years = sorted(crosswalk["report_year"].unique())

    def _explode_to_years(overrides: pd.DataFrame) -> pd.DataFrame:
        """One row per (override row, report_year) its bounds cover."""
        # pyrefly's assign() stub doesn't model a list-of-lists value, but this is
        # the standard pandas idiom for a column to explode() right after.
        exploded = overrides.assign(
            report_year=[report_years] * len(overrides)  # type: ignore[bad-argument-type]
        ).explode("report_year")
        exploded["report_year"] = exploded["report_year"].astype(
            crosswalk["report_year"].dtype
        )
        in_bounds = (
            exploded["start_year"].isna()
            | (exploded["report_year"] >= exploded["start_year"])
        ) & (
            exploded["end_year"].isna()
            | (exploded["report_year"] <= exploded["end_year"])
        )
        return (
            exploded.loc[in_bounds, [*MANUAL_CROSSWALK_EDGE_COLS, "report_year"]]
            .drop_duplicates()
            .reset_index(drop=True)
        )

    deletion_edges = _explode_to_years(deletions)
    addition_edges = _explode_to_years(additions)

    crosswalk = crosswalk.merge(
        deletion_edges.assign(_manual_deletion=True),
        how="left",
        on=[*MANUAL_CROSSWALK_EDGE_COLS, "report_year"],
        validate="m:1",
    )
    crosswalk = crosswalk.loc[crosswalk["_manual_deletion"].isna()].drop(
        columns="_manual_deletion"
    )

    return pd.concat([crosswalk, addition_edges], ignore_index=True).pipe(
        apply_pudl_dtypes, field_namespace="eia"
    )


##############################
# Add EPACAMD-EIA Sub-Plant ID
##############################


@dg.asset(io_manager_key="parquet_io_manager")
def core_epa__assn_eia_epacamd_subplant_ids(
    _core_epa__assn_eia_epacamd_unique: pd.DataFrame,
    core_eia860__scd_generators: pd.DataFrame,
    core_eia__entity_generators: pd.DataFrame,
    _core_epacems__emissions_unit_ids: pd.DataFrame,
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
        contains the complete list of ``unit_id_pudl`` mappings that will be necessary,
        plus each generator's age-ordering columns (see :func:`_generator_age_keys`).
    #.  :func:`make_subplant_ids`: Use graph analysis to identify distinct groupings of
        EPA units, EIA generators, and EIA-860 boiler-generator ``unit_id_pudl``
        associations, based on 1:1, 1:m, m:1, or m:m relationships, then number each
        plant's subplants from oldest to newest rather than by graph-discovery order
        (see :func:`_subplant_ids_from_prepped_crosswalk`).

    This table is static -- it has no ``report_year`` column, unlike
    :ref:`core_epa__assn_eia_epacamd`. The subplant graph is built once from a single,
    already-collapsed crosswalk mapping (:func:`_core_epa__assn_eia_epacamd_unique`),
    not separately per year: rebuilding it independently for each year renumbers
    subplants that have nothing to do with any real year-to-year change, because
    ``subplant_id`` is assigned relative to the *full* set of subplants
    :func:`make_subplant_ids` sees at a plant in a given year, so adding or removing
    any one subplant (e.g. a new generator coming online, or a unit whose EPA-side ID
    changes) shifts every other subplant's number at that same plant. This was
    verified empirically against production data before choosing a single static
    table over a per-year rebuild.

    Known limitation: for a unit whose crosswalk mapping genuinely points to a
    different ``plant_id_eia`` in different eras (see
    :func:`_core_epa__assn_eia_epacamd_unique`'s conflict resolution), this table
    groups it under only one of its plant assignments, not whichever one applied in a
    given year. Code that needs the correct ``plant_id_eia`` for a specific year
    should join against :ref:`core_epa__assn_eia_epacamd` directly (as
    :ref:`core_epacems__hourly_emissions` and :ref:`core_epamats__hourly_emissions`
    do), rather than relying on this table's grouping for that purpose.

    Returns:
        table of EPA CAMD/EIA crosswalk associations with subplant_id added
    """
    # Ensure ALL relevant IDs are present. Basically just merge in all the IDs
    # Later note: As of April 2023, there is an experimental augmentation of the
    # unit_id_pudl living in pudl.output.eia.assign_unit_ids. It is currently non-
    # functioning (#2535) but when it is, ensure that it gets plugged into the dag
    # BEFORE this step so the subplant IDs can benefit from the more fleshed out units
    epacamd_eia_complete = (
        augment_crosswalk_with_generators_eia860(
            _core_epa__assn_eia_epacamd_unique,
            core_eia860__scd_generators,
            core_eia__entity_generators,
        )
        .pipe(augment_crosswalk_with_epacamd_ids, _core_epacems__emissions_unit_ids)
        .pipe(augment_crosswalk_with_bga_eia860, core_eia860__scd_generators)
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
    crosswalk_clean: pd.DataFrame,
    core_eia860__scd_generators: pd.DataFrame,
    core_eia__entity_generators: pd.DataFrame,
) -> pd.DataFrame:
    """Merge any plants that are missing from the EPA crosswalk but appear in EIA-860.

    Also merges in each generator's age-ordering columns (see
    :func:`_generator_age_keys`), which :func:`_subplant_ids_from_prepped_crosswalk`
    uses to number each plant's subplants oldest-to-newest instead of by the order
    graph construction happens to discover them in.

    Args:
        crosswalk_clean: transformed EPA CEMS-EIA crosswalk.
        core_eia860__scd_generators: EIA860 generators table.
        core_eia__entity_generators: EIA generators entity table.
    """
    crosswalk_clean = crosswalk_clean.merge(
        _generator_age_keys(core_eia860__scd_generators, core_eia__entity_generators),
        how="outer",
        on=["plant_id_eia", "generator_id"],
        validate="m:1",
    )
    crosswalk_clean["plant_id_epa"] = crosswalk_clean["plant_id_epa"].fillna(
        crosswalk_clean["plant_id_eia"]
    )
    return crosswalk_clean


def _generator_age_keys(
    core_eia860__scd_generators: pd.DataFrame,
    core_eia__entity_generators: pd.DataFrame,
) -> pd.DataFrame:
    """Build one row per (plant_id_eia, generator_id) with age-ordering columns.

    :func:`_subplant_ids_from_prepped_crosswalk` sorts each plant's subplants by
    these columns to decide subplant_id order, oldest first, rather than by the
    order graph construction happens to discover them in -- mirroring Open Grid
    Emissions' ``generate_subplant_ids``
    (singularity-energy/open-grid-emissions#353):

    * ``generator_sort_date``: the generator's best-available in-service date --
      its operating date, falling back to its retirement date (for a generator old
      enough that EIA-860 no longer reports an operating date for it) and then its
      original planned operating date (for a proposed generator that never came
      online).
    * ``first_report_date``: the earliest ``report_date`` EIA-860 has on file for
      the generator, used only as a tiebreaker when ``generator_sort_date`` is
      identical or missing for more than one generator.

    Args:
        core_eia860__scd_generators: EIA860 generators table.
        core_eia__entity_generators: EIA generators entity table.

    Returns:
        One row per (plant_id_eia, generator_id), with ``generator_sort_date`` and
        ``first_report_date`` columns. Both are null for a generator with no usable
        date at all (e.g. a CEMS-only emissions unit with no EIA generator match).
    """
    scd_age_cols = core_eia860__scd_generators.groupby(
        ["plant_id_eia", "generator_id"], as_index=False
    ).agg(
        first_report_date=("report_date", "min"),
        generator_retirement_date=("generator_retirement_date", "min"),
    )
    age_keys = core_eia__entity_generators[
        [
            "plant_id_eia",
            "generator_id",
            "generator_operating_date",
            "original_planned_generator_operating_date",
        ]
    ].merge(
        scd_age_cols,
        how="outer",
        on=["plant_id_eia", "generator_id"],
        validate="1:1",
    )
    age_keys["generator_sort_date"] = (
        age_keys["generator_operating_date"]
        .fillna(age_keys["generator_retirement_date"])
        .fillna(age_keys["original_planned_generator_operating_date"])
    )
    return age_keys[
        ["plant_id_eia", "generator_id", "generator_sort_date", "first_report_date"]
    ]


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
    crosswalk_clean: pd.DataFrame, core_eia860__scd_generators: pd.DataFrame
) -> pd.DataFrame:
    """Merge all EIA Unit IDs into the crosswalk.

    Reads ``unit_id_pudl`` from ``core_eia860__scd_generators`` rather than
    ``core_eia860__assn_boiler_generator``: the latter's primary key includes
    ``boiler_id``, so it can never carry a row -- and thus a unit_id_pudl -- for a
    boilerless generator (e.g. the combustion turbines of a combined cycle plant).
    ``core_eia860__scd_generators`` has no such restriction and covers every
    generator, so subplant grouping benefits from the full unit_id_pudl
    connectivity, boilerless generators included. See
    `#5778 <https://github.com/catalyst-cooperative/pudl/issues/5778>`__.
    """
    return crosswalk_clean.merge(
        core_eia860__scd_generators[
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

    Any other columns on ``crosswalk`` -- notably the ``generator_sort_date`` and
    ``first_report_date`` age-ordering columns from :func:`_generator_age_keys` --
    pass through unchanged, since :func:`_subplant_ids_from_prepped_crosswalk` carries
    them along as edge attributes.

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

    Within each plant, subplants are numbered oldest to newest by
    ``generator_sort_date``/``first_report_date`` (see :func:`_generator_age_keys`),
    rather than in whatever order networkx happens to discover their connected
    components in -- which tracks the crosswalk's row order through several outer
    merges, an accident of upstream processing rather than a property of the plant
    itself (#5775). A later-learned ``unit_id_pudl`` link can still merge two
    previously-separate components into one; the merged component's age key is the
    minimum across all its member rows, so it keeps the older component's rank.

    Args:
        prepped: ``core_epa__assn_eia_epacamd`` crosswalk passed through
            :func:`_prep_for_networkx`, with the age-ordering columns from
            :func:`_generator_age_keys` (``generator_sort_date``,
            ``first_report_date``) still attached.

    Returns:
        A copy of ``core_epa__assn_eia_epacamd`` crosswalk plus a new ``subplant_id``
        column. ``subplant_id`` is already 0-indexed and contiguous within each
        ``plant_id_eia`` -- no separate global-to-composite-ID conversion step is
        needed, since node identities already embed ``plant_id_eia`` (see
        :func:`_prep_for_networkx`) and crosswalk edges never connect two plants.
    """
    # Some EPA units legitimately cover more than one physical sub-component that both
    # map to the same EIA generator -- e.g. a combined-cycle unit reported to EPA as
    # separate combustion- and steam-turbine generator_id_epa values (like "CTG5" and
    # "STG5"), both of which point to the same emissions_unit_id_epa and the same EIA
    # generator_id. Node identities (see _prep_for_networkx) don't carry
    # generator_id_epa/boiler_id, so such rows are indistinguishable as graph edges --
    # collapsing them here, explicitly and with a log message, is correct, rather than
    # letting networkx's silent edge-collapsing behavior handle it (see below) or
    # treating it as the hard failure case the assertion after this guards against.
    deduped = prepped.drop_duplicates(subset=["combustor_node", "generator_node"])
    if len(deduped) != len(prepped):
        logger.info(
            f"Collapsed {len(prepped) - len(deduped)} crosswalk row(s) that share a "
            "(combustor_node, generator_node) pair with another row -- e.g. multiple "
            "EPA sub-components (generator_id_epa) feeding the same EPA emissions "
            "unit and EIA generator."
        )
    graph = nx.from_pandas_edgelist(
        deduped,
        source="combustor_node",
        target="generator_node",
        edge_attr=True,
    )
    edge_list = nx.to_pandas_edgelist(
        graph, source="combustor_node", target="generator_node"
    )
    # nx.Graph silently collapses multiple edges between the same pair of nodes into
    # one, keeping only the last edge's attributes. Since deduped has already dropped
    # every known-legitimate (combustor_node, generator_node) duplicate above, any
    # further collapse here means deduped itself still has a duplicate pair whose
    # other columns differ in some way that matters -- e.g. a genuine, unresolved
    # EPA unit/EIA generator conflict -- which is unexpected and worth investigating.
    if len(edge_list) != len(deduped):
        raise AssertionError(
            "Expected make_subplant_ids to preserve row count, but networkx's graph "
            f"construction collapsed {len(deduped) - len(edge_list)} duplicate "
            "(combustor_node, generator_node) edge(s) beyond the known-legitimate "
            "duplicates already collapsed above. This likely means the crosswalk "
            f"contains a duplicated EPA unit/EIA generator association within a "
            f"plant. Input had {len(deduped)} rows, output has {len(edge_list)}."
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

    # Give each connected component a throwaway label as it's discovered -- no
    # plant-spanning "global" ID is ever created. Every node in a component shares
    # one plant_id_eia (node identities embed it, and crosswalk edges never span
    # plants), so pulling it off any single node in the component is enough to know
    # which plant it belongs to. This label only identifies which rows belong
    # together; the user-facing subplant_id assigned below ranks components by age,
    # not by this discovery order.
    component_label_by_node: dict[tuple, int] = {}
    plant_id_eia_by_label: dict[int, int] = {}
    for component_label, node_set in enumerate(
        nx.connected_components(connectivity_graph)
    ):
        assert nx.algorithms.bipartite.is_bipartite(
            connectivity_graph.subgraph(node_set)
        ), f"non-bipartite node_set={node_set}"
        # networkx types graph nodes as opaque Hashable; ours are always the
        # (type_tag, plant_id_eia, natural_id) tuples built in _prep_for_networkx.
        plant_id_eia_by_label[component_label] = next(iter(node_set))[1]  # type: ignore[bad-index]
        component_label_by_node.update(dict.fromkeys(node_set, component_label))

    # Safe to map through a plain dict here: every node embeds a real plant_id_eia
    # and, for rows missing a natural id, a per-row sentinel (see
    # _prep_for_networkx), so no two distinct nodes are ever null/equal-looking in a
    # way that could make pandas silently collapse them.
    edge_list["_component_label"] = edge_list["combustor_node"].map(
        component_label_by_node
    )

    # Rank each plant's components oldest to newest. A component's age key is the
    # minimum, across all its member rows, of (generator_sort_date,
    # first_report_date, generator_id, emissions_unit_id_epa) -- so a component with
    # no EIA generator match at all (a CEMS-only emissions unit, with no dates)
    # always sorts after every component that has one. Using the minimum, rather
    # than e.g. the first row's value, is what makes a later-learned unit_id_pudl
    # merge (see above) inherit the older of its two original components' rank.
    component_keys = edge_list.groupby("_component_label", as_index=False).agg(
        generator_sort_date=("generator_sort_date", "min"),
        first_report_date=("first_report_date", "min"),
        generator_id=("generator_id", "min"),
        emissions_unit_id_epa=("emissions_unit_id_epa", "min"),
    )
    component_keys["plant_id_eia"] = component_keys["_component_label"].map(
        plant_id_eia_by_label
    )
    # kind="stable", with the arbitrary discovery-order label itself as the final
    # tiebreaker column, keeps ties (most commonly every key null, i.e. no age data
    # available for either component) in the same order they'd have had before this
    # function existed, rather than leaving that order to chance.
    component_keys = component_keys.sort_values(
        by=[
            "plant_id_eia",
            "generator_sort_date",
            "first_report_date",
            "generator_id",
            "emissions_unit_id_epa",
            "_component_label",
        ],
        na_position="last",
        kind="stable",
    )
    component_keys["subplant_id"] = component_keys.groupby("plant_id_eia").cumcount()
    subplant_id_by_label = dict(
        zip(
            component_keys["_component_label"],
            component_keys["subplant_id"],
            strict=True,
        )
    )
    edge_list["subplant_id"] = edge_list["_component_label"].map(subplant_id_by_label)
    return edge_list.drop(columns="_component_label")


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
    crosswalk rows that only differ in ``generator_id_epa`` or ``boiler_id``, neither
    of which appears in the output -- are collapsed here explicitly, since silently
    leaving that to the graph construction below would make its row-count guarantee
    (see :func:`_subplant_ids_from_prepped_crosswalk`) fail on real data.

    Note that sub-plant ids should be used in conjunction with ``plant_id_eia`` rather
    than ``plant_id_epa`` because the former is more granular and integrated into CEMS
    during the transform process.

    Within each plant, subplants are numbered oldest to newest (see
    :func:`_generator_age_keys` and :func:`_subplant_ids_from_prepped_crosswalk`), so
    that a plant's subplant_ids don't reshuffle when the crosswalk's row order or
    shape changes without the plant itself changing. This doesn't guarantee
    subplant_id is stable across PUDL releases -- the crosswalk itself can improve,
    e.g. by discovering that two previously-separate subplants are actually
    connected, which still renumbers them (as the older, merged subplant) -- only
    that unrelated data changes and input ordering don't cause renumbering on their
    own.

    Args:
        crosswalk: The core_epa__assn_eia_epacamd crosswalk, augmented with the age
            columns from :func:`_generator_age_keys`.

    Returns:
        An edge list connecting EPA units to EIA generators, with connected pieces
        issued a subplant_id
    """
    crosswalk = crosswalk.drop_duplicates(
        subset=[
            "plant_id_eia",
            "plant_id_epa",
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
    """
    # set all generators in plant 1391 to the same subplant
    subplant_crosswalk.loc[
        subplant_crosswalk["plant_id_eia"] == 1391, "subplant_id"
    ] = 1

    return subplant_crosswalk
