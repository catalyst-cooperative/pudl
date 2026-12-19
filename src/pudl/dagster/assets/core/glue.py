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


MANUAL_CROSSWALK_MAPPING_TYPES = {"correction", "addition", "exclude"}
"""Valid values for the manual crosswalk override table's ``mapping_type`` column.

``"correction"`` means the raw EPA crosswalk already associates this EPA unit with
*some* EIA generator, but the reviewed mapping says it's the wrong one. ``"addition"``
means the raw crosswalk has no association for this EPA unit at all. These two are
recorded provenance, not a flag that changes how the override gets applied -- see
:func:`apply_manual_crosswalk_overrides`, which always prefers the manual mapping
regardless of type. They exist so :func:`_warn_about_stale_manual_overrides` can tell
them apart when deciding whether an override looks like it needs a fresh look.

``"exclude"`` is different: it means the raw EPA crosswalk's ``report_year``-tagged
rows for this ``(plant_id_epa, emissions_unit_id_epa)`` over the given
``[start_year, end_year]`` range are known to be an artifact of EPA's own published
reference file -- not a real historical mapping -- with no correct replacement value
to assert instead. An ``"exclude"`` row must leave ``plant_id_eia``/``generator_id``
blank: see :func:`apply_manual_crosswalk_overrides`, which drops the matching
automated rows for its range without adding any row back in their place, and
:func:`_segment_crosswalk_by_year`, which never emits an output segment for it. The
canonical example is a facility ID that EPA's crosswalk file mislabels for years
before that facility ID was ever used in a real CEMS submission (confirmed against
CAMPD's facility registry and raw CEMS data), rather than a facility ID change that
genuinely happened in those years.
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

    * ``(plant_id_eia, generator_id)`` must be a real EIA generator, unless
      ``mapping_type == "exclude"``, in which case both must be blank instead (see
      :data:`MANUAL_CROSSWALK_MAPPING_TYPES`).
    * ``mapping_type`` must be ``"correction"``, ``"addition"``, or ``"exclude"`` (see
      :data:`MANUAL_CROSSWALK_MAPPING_TYPES`).
    * ``start_year <= end_year`` when both are given.
    * a ``"correction"`` or ``"exclude"`` row must actually be correcting/excluding
      something: the raw EPA crosswalk must already associate that ``(plant_id_epa,
      emissions_unit_id_epa)`` with *some* EIA plant/generator. If it doesn't, the row
      either belongs to a different ``(plant_id_epa, emissions_unit_id_epa)``, or
      should be marked ``mapping_type="addition"`` instead.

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

    bad_excludes = manual.query(
        "mapping_type == 'exclude' and (plant_id_eia.notna() or generator_id.notna())"
    )
    if not bad_excludes.empty:
        raise AssertionError(
            "Every row marked mapping_type='exclude' in the manual EPA-EIA crosswalk "
            "override table (epa_eia_crosswalk_manual.csv) must leave plant_id_eia "
            "and generator_id blank, since it asserts no replacement mapping. Found:\n"
            f"{bad_excludes[['plant_id_epa', 'emissions_unit_id_epa', 'plant_id_eia', 'generator_id']]}"
        )

    unknown_generators = (
        manual.query("mapping_type != 'exclude'")
        .merge(
            core_eia__entity_generators[
                ["plant_id_eia", "generator_id"]
            ].drop_duplicates(),
            on=["plant_id_eia", "generator_id"],
            how="left",
            indicator=True,
        )
        .query("_merge == 'left_only'")
    )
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
        manual.query("mapping_type in ('correction', 'exclude')")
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
            "Every row marked mapping_type='correction' or mapping_type='exclude' in "
            "the manual EPA-EIA crosswalk override table "
            "(epa_eia_crosswalk_manual.csv) must correct/exclude an association the "
            "raw EPA crosswalk actually makes. These have no raw match at all for "
            "*any* report_year -- if that's intentional, mark them "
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
    changes behavior here). ``"exclude"`` rows are different: their covered
    ``(plant_id_epa, emissions_unit_id_epa, report_year)`` keys are still dropped from
    the automated crosswalk like any other manually-covered key, but -- since an
    ``"exclude"`` row has no ``plant_id_eia``/``generator_id`` to assert -- nothing is
    added back in their place. The net effect is that those rows simply disappear
    from the crosswalk for the years an ``"exclude"`` row covers.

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
    expanded_all = _expand_manual_overrides_by_year(
        manual_overrides, crosswalk_clean["report_year"]
    )

    is_manually_covered = (
        crosswalk_clean.merge(
            expanded_all[key_cols].drop_duplicates(),
            on=key_cols,
            how="left",
            indicator=True,
        )["_merge"]
        == "both"
    ).to_numpy()

    # "exclude" rows cover a key/year (so the automated row above is still dropped),
    # but contribute no replacement row of their own.
    expanded = expanded_all.query("mapping_type != 'exclude'").drop(
        columns=["mapping_type", "notes"]
    )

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
    excluded_keys = expanded_all.query("mapping_type == 'exclude'")[
        key_cols
    ].drop_duplicates()
    n_excluded = int(
        (
            crosswalk_clean.merge(
                excluded_keys, on=key_cols, how="left", indicator=True
            )["_merge"]
            == "both"
        )
        .to_numpy()
        .sum()
    )
    context.log.info(
        f"Replaced {n_replaced} automated crosswalk row(s) ({n_excluded} of which were "
        f"dropped with no replacement, per a reviewed exclusion) and added {n_added} "
        "new row(s) with manually-reviewed mapping(s) (counted per report_year "
        "covered)."
    )
    context.add_output_metadata(
        {"manual_crosswalk_rows_replaced": n_replaced}
        | {"manual_crosswalk_rows_added": n_added}
        | {"manual_crosswalk_rows_excluded": n_excluded}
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


CROSSWALK_EDGE_COLS = [
    "plant_id_epa",
    "emissions_unit_id_epa",
    "plant_id_eia",
    "generator_id",
]
"""Columns identifying one EPA unit -> EIA generator association (an "edge")."""

CROSSWALK_UNIT_COLS = ["plant_id_epa", "emissions_unit_id_epa"]
"""Columns identifying one EPA emissions unit, independent of what it maps to."""

PRE_CROSSWALK_SENTINEL_YEAR = min(
    int(year_quarter[:4])
    for year_quarter in DataSource.from_id("epacems").working_partitions[
        "year_quarters"
    ]
)
"""Stand-in ``report_year`` for a mapping with no known earlier boundary.

EPA's automated crosswalk only exists from 2018 on, but a mapping it first observes
in 2018 isn't necessarily *new* in 2018 -- that's just where the automated source's
own history happens to start. When nothing (automated or manual) claims an earlier
year for an EPA unit, its earliest segment should apply to all relevant historical
years, not just from its first observed year forward (#5777). This sentinel, rather
than a null bound, expresses that "as far back as relevant." It's derived from EPA
CEMS's own declared earliest working year (not hardcoded) so it can never drift out
of sync with the extraction pipeline's own idea of how far back real data goes, while
still keeping ``report_year`` non-null like every other bound in this table.
"""


def _segment_crosswalk_by_year(
    core_epa__assn_eia_epacamd: pd.DataFrame,
    _core_epa__assn_eia_epacamd_manual: pd.DataFrame,
) -> pd.DataFrame:
    """Collapse per-``report_year`` crosswalk rows into a changelog.

    The crosswalk can show a single EPA unit mapped to different plant_id_eia/
    generator_id values in different years -- repowers, ownership changes, plant-ID
    reassignments (#5777). Rather than picking one "current" mapping, this collapses
    each EPA unit -> EIA generator edge down to one row per contiguous run of years
    it was valid for, with ``report_year``/``valid_until_year`` columns describing a
    half-open ``[report_year, valid_until_year)`` interval of years it applied for --
    the same convention PUDL's ``changelog`` tables use for ``report_date``/
    ``valid_until_date`` (see :func:`pudl.helpers.make_changelog`), just at annual
    granularity to match this table family's existing ``report_year`` columns. This
    isn't built by calling that helper directly, though: it assumes a single stable
    entity key and a single tracked "value" per period, and neither holds here --
    ``plant_id_epa`` itself isn't a stable identifier for a unit (see the CAMD-rename
    handling below), and one EPA unit can legitimately map to several EIA generators
    at once.

    Two disjoint sources of segments are concatenated:

    * Manual segments: every non-``"exclude"`` row of
      ``_core_epa__assn_eia_epacamd_manual`` becomes one output segment.
      ``report_year`` comes from the manual row's own ``start_year`` when given --
      always kept verbatim, since a declared ``start_year`` is an authoritative
      claim that the mapping didn't apply before then (e.g. a known repower date)
      -- or, when blank, :data:`PRE_CROSSWALK_SENTINEL_YEAR`, the same backward
      extension an automated segment gets (see below) for the same reason: a blank
      ``start_year`` isn't a claim about anything, so there's no reason to assume
      the mapping didn't also hold for earlier, unobserved years. A manual row's
      own ``end_year``, when given, is authoritative and converted directly to the
      exclusive ``valid_until_year`` (``end_year + 1``); a blank ``end_year`` is
      resolved the same way as an automated segment's (see below). ``"exclude"``
      rows never emit a segment of their own -- by the time this function runs,
      :func:`apply_manual_crosswalk_overrides` has already dropped the automated
      rows they cover with no replacement, so there's nothing left to segment for
      that span.
    * Automated segments: run-length-encoded over the remainder of
      ``core_epa__assn_eia_epacamd`` whose ``(plant_id_epa, emissions_unit_id_epa,
      report_year)`` isn't manually covered. For each remaining edge, consecutive
      observed ``report_year``s are grouped into one run unless a gap between them
      is "claimed" by something else for the same EPA unit (another edge, or a
      manual override) -- in which case the gap is a real boundary, not just a
      reporting gap to bridge over. A segment's ``report_year`` is its own first
      observed year, *unless* nothing (automated or manual) claims an earlier year
      for that unit at all, in which case it's :data:`PRE_CROSSWALK_SENTINEL_YEAR`
      instead -- EPA's automated crosswalk only exists from 2018 on, so a mapping
      first observed in 2018 isn't necessarily new in 2018, just unobserved before
      then; see that constant's docstring for why extending it back to all
      relevant years matters (#5777).

    Every segment's ``valid_until_year`` (unless a manual row's own ``end_year``
    already fixed it) is the *next* segment's ``report_year`` for the same EPA
    unit -- regardless of which edge that next segment represents, since the EPA
    unit is the "entity" whose current mapping is changing, not any one edge -- or,
    for a unit's last-ever segment, one year past the last year we have any data for
    that unit at all. This mirrors :func:`pudl.helpers.make_changelog`'s own
    ``valid_until_date`` computation.

    An automated edge that changes ``plant_id_eia`` across years with no manual
    override explaining the change raises loudly -- this forces a human to add a
    reviewed override for any new, unexplained drift rather than silently guessing
    at a boundary.

    Args:
        core_epa__assn_eia_epacamd: Cleaned crosswalk, one row per EPA unit/EIA
            generator association per ``report_year``.
        _core_epa__assn_eia_epacamd_manual: the manual override table.

    Returns:
        One row per ``(plant_id_epa, emissions_unit_id_epa, plant_id_eia,
        generator_id)`` segment, with ``report_year``/``valid_until_year`` columns
        in place of ``report_year``.
    """
    # Drop exact duplicate rows only -- do NOT drop_duplicates on every column but
    # report_year, which would collapse every year a mapping repeats down to one
    # arbitrary row and destroy the per-year presence information segmentation
    # depends on.
    core_epa__assn_eia_epacamd = core_epa__assn_eia_epacamd.drop_duplicates()

    key_cols = [*CROSSWALK_UNIT_COLS, "report_year"]
    expanded_manual = _expand_manual_overrides_by_year(
        _core_epa__assn_eia_epacamd_manual, core_epa__assn_eia_epacamd["report_year"]
    )
    is_manually_covered = (
        core_epa__assn_eia_epacamd.merge(
            expanded_manual[key_cols].drop_duplicates(),
            on=key_cols,
            how="left",
            indicator=True,
        )["_merge"]
        == "both"
    ).to_numpy()
    automated = core_epa__assn_eia_epacamd[~is_manually_covered]

    # Every remaining ambiguous automated group is unreviewed by definition, since
    # manually-covered (unit, report_year) rows were already excluded above.
    unexplained = (
        automated.sort_values("report_year")
        .groupby(CROSSWALK_UNIT_COLS)
        .filter(
            lambda x: (
                x.plant_id_eia.nunique() > 1  # noqa: PD101
                and x.report_year.nunique() > 1  # noqa: PD101
            )
        )
    )
    if not unexplained.empty:
        raise AssertionError(
            "Found automated (non-manually-reviewed) EPA-EIA crosswalk matches that "
            "change plant_id_eia across report_years. Add a reviewed entry to "
            f"epa_eia_crosswalk_manual.csv to explain this remap:\n{unexplained}"
        )

    # Every report_year any row -- automated or manual -- claims for a given EPA
    # unit, regardless of what it maps to. Used both to tell a real plant-id-change
    # boundary apart from an ordinary reporting gap (below), and to resolve a blank
    # manual start_year / a unit's final valid_until_year.
    all_unit_years = pd.concat(
        [
            core_epa__assn_eia_epacamd[[*CROSSWALK_UNIT_COLS, "report_year"]],
            expanded_manual[[*CROSSWALK_UNIT_COLS, "report_year"]],
        ],
        ignore_index=True,
    ).drop_duplicates()
    unit_claimed_years = all_unit_years.groupby(CROSSWALK_UNIT_COLS)["report_year"].agg(
        frozenset
    )
    unit_min_year = (
        all_unit_years.groupby(CROSSWALK_UNIT_COLS)["report_year"].min().to_dict()
    )
    unit_max_year = (
        all_unit_years.groupby(CROSSWALK_UNIT_COLS)["report_year"].max().to_dict()
    )

    automated_segments = []
    for edge_key, edge_rows in automated.groupby(
        CROSSWALK_EDGE_COLS, dropna=False, sort=False
    ):
        unit_key = edge_key[:2]
        claimed_years = unit_claimed_years.get(unit_key, frozenset())
        edge_rows = edge_rows.sort_values("report_year")
        years = edge_rows["report_year"].tolist()

        # Split years into runs: start a new run whenever the gap since the previous
        # observed year is claimed by something else for this unit (a different
        # edge, or a manual override) -- otherwise bridge over it, since an
        # unclaimed gap is just a reporting gap in the same, unchanged mapping.
        run_boundaries = [0]
        for i in range(1, len(years)):
            gap_years = range(years[i - 1] + 1, years[i])
            if len(gap_years) > 0 and set(gap_years) & claimed_years:
                run_boundaries.append(i)
        run_boundaries.append(len(years))

        for start_idx, end_idx in zip(
            run_boundaries[:-1], run_boundaries[1:], strict=True
        ):
            run_rows = edge_rows.iloc[start_idx:end_idx]
            representative = run_rows.iloc[-1]
            run_min_year = run_rows["report_year"].min()
            automated_segments.append(
                {
                    **dict(zip(CROSSWALK_EDGE_COLS, edge_key, strict=True)),
                    "generator_id_epa": representative["generator_id_epa"],
                    "boiler_id": representative["boiler_id"],
                    # Nothing (automated or manual) claims an earlier year for this
                    # unit, so extend this segment back to the sentinel rather than
                    # pinning it to the automated source's own first observed year.
                    "report_year": (
                        PRE_CROSSWALK_SENTINEL_YEAR
                        if run_min_year == unit_min_year[unit_key]
                        else run_min_year
                    ),
                    "_declared_valid_until_year": pd.NA,
                }
            )

    output_cols = [
        *CROSSWALK_EDGE_COLS,
        "generator_id_epa",
        "boiler_id",
        "report_year",
        "_declared_valid_until_year",
    ]
    automated_segments = pd.DataFrame(automated_segments, columns=output_cols)

    manual_segments = _core_epa__assn_eia_epacamd_manual.query(
        "mapping_type != 'exclude'"
    )[[*CROSSWALK_EDGE_COLS, "start_year", "end_year"]].drop_duplicates()
    # A blank start_year is never an authoritative declaration -- extend it back to
    # the sentinel just like an automated segment with nothing claiming an earlier
    # year, rather than merely to the earliest year any data happens to exist for
    # this unit. A *declared* start_year is authoritative and always kept verbatim,
    # even if it happens to equal that earliest year (e.g. a known repower date).
    manual_segments["report_year"] = manual_segments["start_year"].fillna(
        PRE_CROSSWALK_SENTINEL_YEAR
    )
    manual_segments["_declared_valid_until_year"] = manual_segments["end_year"] + 1
    manual_segments["generator_id_epa"] = pd.NA
    manual_segments["boiler_id"] = pd.NA
    manual_segments = manual_segments[output_cols]

    segments = pd.concat(
        [automated_segments, manual_segments], ignore_index=True
    ).astype({"report_year": "Int64", "_declared_valid_until_year": "Int64"})

    # valid_until_year is a half-open upper bound: a segment is valid until the
    # *next* segment for the same EPA unit begins (whichever edge that is), or, for
    # a unit's last-ever segment, one year past the last year we have any data for
    # that unit at all. A manually-declared end_year overrides this computed value.
    segments = segments.sort_values(
        [*CROSSWALK_UNIT_COLS, "report_year"], kind="stable"
    )
    next_report_year = segments.groupby(CROSSWALK_UNIT_COLS)["report_year"].shift(-1)
    segment_unit_key = pd.Series(
        list(
            zip(
                segments["plant_id_epa"], segments["emissions_unit_id_epa"], strict=True
            )
        ),
        index=segments.index,
    )
    computed_valid_until_year = next_report_year.fillna(
        segment_unit_key.map(unit_max_year) + 1
    )
    segments["valid_until_year"] = segments["_declared_valid_until_year"].fillna(
        computed_valid_until_year
    )
    return segments.drop(columns="_declared_valid_until_year").astype(
        {"report_year": "Int64", "valid_until_year": "Int64"}
    )[
        [
            *CROSSWALK_EDGE_COLS,
            "generator_id_epa",
            "boiler_id",
            "report_year",
            "valid_until_year",
        ]
    ]


@dg.asset
def _core_epa__assn_eia_epacamd_unique(
    core_epa__assn_eia_epacamd: pd.DataFrame,
    _core_epa__assn_eia_epacamd_manual: pd.DataFrame,
) -> pd.DataFrame:
    """Intermediate asset with one row per EPA unit/EIA generator *segment*.

    The core_epa__assn_eia_epacamd asset contains crosswalk matches from 2018 through
    the latest full year of EIA 860 data, one row per ``report_year``. Several
    downstream assets (subplant ID assignment, the EPA CEMS/MATS join) need this
    collapsed down to a manageable, deduplicated shape, but must still be able to
    tell which years a given mapping applied to -- a single EPA unit can map to a
    different plant_id_eia/generator_id in different years (#5777). See
    :func:`_segment_crosswalk_by_year` for how that collapsing/segmenting works.

    This asset will not itself be written to the PUDL DB.

    Args:
        core_epa__assn_eia_epacamd: Cleaned crosswalk with duplicate matches.
        _core_epa__assn_eia_epacamd_manual: the manual override table, used both to
            take precedence over conflicting automated matches and to tell a
            legitimate, reviewed year-to-year remap apart from an unreviewed,
            surprising one in the automated crosswalk.

    Returns:
        One row per EPA unit/EIA generator segment, with ``report_year``/
        ``valid_until_year`` columns describing the half-open range of years it
        applies for, in place of one row per ``report_year``.
    """
    return _segment_crosswalk_by_year(
        core_epa__assn_eia_epacamd, _core_epa__assn_eia_epacamd_manual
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
    # report_year/valid_until_year are part of this check (unlike the actual,
    # as-yet-undeclared primary key) because a unit with more than one time segment --
    # e.g. a plant that moved and later moved back (#5777) -- legitimately produces
    # more than one row sharing every other column.
    if (
        epacamd_eia_dupe_mask := subplant_ids_updated.duplicated(
            subset=[
                "plant_id_epa",
                "emissions_unit_id_epa",
                "plant_id_eia",
                "generator_id",
                "subplant_id",
                "report_year",
                "valid_until_year",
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

    ``crosswalk`` can carry more than one row for the same structural
    ``(plant_id_eia, emissions_unit_id_epa, generator_id, unit_id_pudl)`` edge, each
    valid for a different ``report_year``/``valid_until_year`` range (#5777) -- e.g.
    a unit that moved to a different plant and later moved back. Graph/component
    identity doesn't depend on time at all (see :func:`_prep_for_networkx`), so
    ``subplant_id`` is computed once per *structural* edge and then re-attached to
    every row of ``crosswalk`` that shares it, including every time segment, rather
    than being computed from a deduplicated-by-time frame that would silently drop
    all but one segment's row.

    Args:
        crosswalk: The core_epa__assn_eia_epacamd crosswalk

    Returns:
        ``crosswalk`` with a ``subplant_id`` column added, one row per input row.
    """
    structural_cols = [
        "plant_id_eia",
        "emissions_unit_id_epa",
        "generator_id",
        "unit_id_pudl",
    ]
    # Rows that are duplicates with respect to the EPA unit/EIA generator
    # association -- e.g. two crosswalk rows that only differ in plant_id_epa,
    # generator_id_epa, boiler_id, or the time range they're valid for -- are
    # collapsed here explicitly, since silently leaving that to the graph
    # construction below would make its row-count guarantee (see
    # _subplant_ids_from_prepped_crosswalk) fail on real data. plant_id_epa is
    # excluded (rather than just omitted from the output, like generator_id_epa/
    # boiler_id) because the same EPA unit/EIA generator edge can legitimately show
    # up tagged with more than one plant_id_epa -- e.g. EPA renaming a CAMD plant ID
    # over time, independent of any EIA-side plant ID change -- and node identity
    # here is keyed on plant_id_eia, not plant_id_epa (see the note above).
    structural = crosswalk.drop_duplicates(subset=structural_cols)
    edge_list = _prep_for_networkx(structural)
    edge_list = _subplant_ids_from_prepped_crosswalk(edge_list)
    return crosswalk.merge(
        edge_list[[*structural_cols, "subplant_id"]],
        on=structural_cols,
        how="left",
        validate="m:1",
    )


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
