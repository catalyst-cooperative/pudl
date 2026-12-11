"""Module to perform data cleaning functions on EPA CEMS data tables."""

import datetime as dt
from pathlib import Path

import dagster as dg
import pandas as pd
import polars as pl
import pytz

import pudl.logging_helpers
from pudl.extract.epacems import extract_quarter
from pudl.metadata.dtypes import apply_pudl_dtypes_polars
from pudl.workspace.setup import PudlPaths

logger = pudl.logging_helpers.get_logger(__name__)


###############################################################################
###############################################################################
# DATATABLE TRANSFORM FUNCTIONS
###############################################################################
###############################################################################
def _collapse_crosswalk_to_plant_id_eia_ranges(
    crosswalk_df: pl.DataFrame,
) -> pl.DataFrame:
    """Collapse per-edge crosswalk segments to per-(EPA unit, plant_id_eia) ranges.

    core_epa__assn_eia_epacamd's segments are one row per (plant_id_epa,
    emissions_unit_id_epa, plant_id_eia, generator_id) edge (#5777) -- finer than
    this module needs, since EPACEMS/MATS only assign plant_id_eia, not
    generator_id. The same EPA unit routinely maps to more than one generator_id
    at once (e.g. one unit feeding several generators, or a generator retiring and
    being replaced while the unit keeps reporting), which looks like "overlapping
    segments" at the edge level even though every edge agrees on plant_id_eia and
    there's no real ambiguity for this join. This merges touching/overlapping
    edge-level segments that share the same plant_id_eia into a single range per
    (plant_id_epa, emissions_unit_id_epa, plant_id_eia), leaving only genuine
    ambiguity -- more than one plant_id_eia active in the same year, e.g. a unit
    that actually moved plants -- for :func:`_validate_crosswalk_uniqueness` to
    catch.

    Known limitation: this only bridges segments that touch or overlap; it won't
    bridge a genuine multi-year *reporting gap* between two same-plant_id_eia
    segments that isn't claimed by anything else. That's a rare, narrower version
    of the same "can't always infer a null boundary" limitation already noted for
    the segmentation step itself -- a CEMS row landing in such a gap falls through
    to the plant_id_epa fallback instead of getting the right plant_id_eia, rather
    than silently assuming the wrong boundary.

    Args:
        crosswalk_df: A polars DataFrame of the core_epa__assn_eia_epacamd table
            (edge-level, with start_year/end_year).

    Returns:
        One row per merged (plant_id_epa, emissions_unit_id_epa, plant_id_eia)
        range.
    """
    group_cols = ["plant_id_epa", "emissions_unit_id_epa", "plant_id_eia"]
    pdf = (
        crosswalk_df.select([*group_cols, "start_year", "end_year"])
        .unique()
        .sort([*group_cols, "start_year"], nulls_last=False)
        .to_pandas()
    )

    neg_inf, pos_inf = -999_999, 999_999
    merged_rows = []
    for key, group in pdf.groupby(group_cols, dropna=False, sort=False):
        intervals = sorted(
            zip(
                group["start_year"].fillna(neg_inf),
                group["end_year"].fillna(pos_inf),
                strict=True,
            )
        )
        merged = [intervals[0]]
        for start, end in intervals[1:]:
            prev_start, prev_end = merged[-1]
            if start <= prev_end + 1:  # touching or overlapping -- merge
                merged[-1] = (prev_start, max(prev_end, end))
            else:
                merged.append((start, end))
        merged_rows.extend(
            {
                **dict(zip(group_cols, key, strict=True)),
                "start_year": None if start == neg_inf else start,
                "end_year": None if end == pos_inf else end,
            }
            for start, end in merged
        )
    return pl.DataFrame(
        merged_rows,
        schema={
            "plant_id_epa": crosswalk_df.schema["plant_id_epa"],
            "emissions_unit_id_epa": crosswalk_df.schema["emissions_unit_id_epa"],
            "plant_id_eia": crosswalk_df.schema["plant_id_eia"],
            "start_year": pl.Int64,
            "end_year": pl.Int64,
        },
    )


def harmonize_eia_epa_orispl(
    lf: pl.LazyFrame,
    crosswalk_lf: pl.LazyFrame,
) -> pl.LazyFrame:
    """Harmonize the ORISPL code to match the EIA data.

    The EIA plant IDs and CEMS ORISPL codes almost match, but not quite. EPA has
    compiled a crosswalk that maps one set of IDs to the other. The crosswalk is
    integrated into the PUDL db.

    This function merges the crosswalk with the cems data thus adding the official
    plant_id_eia column to CEMS. In cases where there is no plant_id_eia value for a
    given plant_id_epa (i.e., this plant isn't in the crosswalk yet), we use
    fillna() to add the plant_id_epa value to the plant_id_eia column. Because the
    plant_id_epa is almost always correct this is reasonable.

    EIA IDs are more correct so use the crosswalk to fix any erronious EPA IDs and get
    rid of that column to avoid confusion.

    https://github.com/USEPA/camd-eia-crosswalk

    Note that this transformation needs to be run *before* convert_to_utc, because
    convert_to_utc uses the plant ID to look up timezones.

    A single EPA unit can map to a different plant_id_eia in different years --
    repowers, ownership changes, plant-ID reassignments (#5777). The crosswalk
    carries this as one row per ``(plant_id_epa, emissions_unit_id_epa)`` *segment*,
    with ``start_year``/``end_year`` columns recording which years each segment
    applies to (either bound null meaning open-ended). A unit's segments don't
    always cover its entire reporting history, though: a manual override's
    ``start_year``/``end_year`` are trusted verbatim (see
    :func:`pudl.dagster.assets.core.glue._segment_crosswalk_by_year`), so a unit
    whose only known segment is manually dated (e.g. "repowered starting 2014")
    can leave earlier CEMS years with no covering segment at all, even though the
    unit itself is otherwise known to the crosswalk.

    The join below first finds, for each CEMS row, the one segment (if any) whose
    year range covers that row's own ``year`` -- it can never need to pick among
    more than one such segment, since the crosswalk is validated upstream (see
    :func:`_validate_crosswalk_uniqueness`) to never have two overlapping segments
    for the same EPA unit. A CEMS row with no covering segment -- whether its EPA
    unit is entirely unknown to the crosswalk, or known but only for other years --
    is treated the same way: it falls back to the uncorrected ``plant_id_epa``
    value rather than being dropped or assigned a segment from the wrong year.

    Args:
        lf: A CEMS hourly LazyFrame for one year-month-state. Must have a ``year``
            column (assigned at extraction, before this runs).
        crosswalk_lf: The core_epa__assn_eia_epacamd table as a Polars LazyFrame.

    Returns:
        The same data, with the ORISPL plant codes corrected to match the EIA plant IDs.
    """
    crosswalk_lf = crosswalk_lf.select(
        [
            "plant_id_eia",
            "plant_id_epa",
            "emissions_unit_id_epa",
            "start_year",
            "end_year",
        ]
    ).unique()

    lf = lf.with_row_index("_cems_row_idx")
    # Rows whose EPA unit has a segment covering their own year -- by construction,
    # at most one segment can match (see the non-overlap invariant above), so this
    # join can never fan a CEMS row out into more than one row.
    matched = (
        lf.join(
            crosswalk_lf,
            on=["plant_id_epa", "emissions_unit_id_epa"],
            how="inner",
            maintain_order="left",
        )
        .filter(
            pl.col("year").is_between(
                pl.col("start_year").fill_null(-999_999),
                pl.col("end_year").fill_null(999_999),
            )
        )
        .drop(["start_year", "end_year"])
    )
    # Every other CEMS row -- no crosswalk entry for its EPA unit at all, or entries
    # that exist but don't cover its year -- falls back to the uncorrected
    # plant_id_epa value instead of being silently dropped or misassigned.
    unmatched = lf.join(
        matched.select("_cems_row_idx"), on="_cems_row_idx", how="anti"
    ).with_columns(pl.col("plant_id_epa").alias("plant_id_eia"))

    return (
        pl.concat([matched, unmatched], how="vertical_relaxed")
        .sort("_cems_row_idx")
        .drop("_cems_row_idx")
    )


def convert_to_utc(lf: pl.LazyFrame, plant_utc_offset: pl.LazyFrame) -> pl.LazyFrame:
    """Convert CEMS datetime data to UTC timezones.

    Transformations include:

    * Account for timezone differences with offset from UTC.

    Args:
        lf: CEMS hourly data for one year-state as a Polars LazyFrame.
        plant_utc_offset: Associated plant UTC offsets as a Polars LazyFrame.

    Returns:
        The same data, with an op_datetime_utc column added and the op_date and op_hour
        columns removed.
    """
    return (
        lf.with_columns(
            op_datetime_naive=pl.col("op_date").dt.combine(
                pl.time(hour=pl.col("op_hour"))
            )
        )
        .join(
            plant_utc_offset.sort("plant_id_eia"),
            how="left",
            on="plant_id_eia",
            coalesce=True,
        )
        # Add the offset from UTC. CEMS data don't have DST, so the offset is always the
        # same for a given plant. The result is a timezone naive datetime column that
        # contains values in UTC. Storing timezone info in Numpy datetime64 objects is
        # deprecated, but the PyArrow schema stores this data as UTC. See:
        # https://numpy.org/devdocs/reference/arrays.datetime.html#basic-datetimes
        .with_columns(
            operating_datetime_utc=pl.col("op_datetime_naive") - pl.col("utc_offset")
        )
        .drop(["op_date", "op_hour", "op_datetime_naive", "utc_offset"])
    )


def _load_plant_utc_offset(core_eia__entity_plants: pl.DataFrame) -> pl.DataFrame:
    """Load the UTC offset for each EIA plant.

    CEMS times don't change for DST, so we get the UTC offset by using the
    offset for the plants' timezones in January.

    Args:
        core_eia__entity_plants: EIA plants DataFrame.

    Returns:
        Polars DataFrame of applicable timezones taken from the core_eia__entity_plants
        table.
    """
    logger.debug("Creating plant UTC offset DataFrame")

    # Create a mapping of unique timezones to offsets to avoid repeated calculations
    jan1 = dt.datetime(2011, 1, 1)

    timezone_offset_map = {
        tz: pytz.timezone(tz).localize(jan1).utcoffset()
        for tz in core_eia__entity_plants.get_column("timezone")
        .drop_nulls()
        .unique()
        .to_list()
    }

    return (
        core_eia__entity_plants.select(["plant_id_eia", "timezone"])
        .drop_nulls()
        .unique()
        .with_columns(
            utc_offset=pl.col("timezone").replace_strict(
                timezone_offset_map, default=None
            )
        )
        .select(["plant_id_eia", "utc_offset"])
    )


def _validate_crosswalk_uniqueness(crosswalk_df: pl.DataFrame) -> None:
    """Validate that no EPA plant/unit has overlapping start_year/end_year segments.

    A single EPA unit can legitimately map to more than one plant_id_eia across
    different years (#5777), so uniqueness is no longer checked per EPA plant/unit
    overall -- instead, every segment (one row per distinct start_year/end_year
    range) for a given EPA plant/unit must cover a disjoint span of years. This is
    exactly the invariant :func:`harmonize_eia_epa_orispl`'s join relies on to
    guarantee at most one matching segment per CEMS row.

    This validation is done separately to avoid materializing the LazyFrame during
    transformation.

    Args:
        crosswalk_df: A polars DataFrame of the core_epa__assn_eia_epacamd table.

    Raises:
        AssertionError: If crosswalk has overlapping start_year/end_year segments
        for some (plant_id_epa, emissions_unit_id_epa) group.
    """
    logger.debug("Validating crosswalk segment non-overlap")

    group_cols = ["plant_id_epa", "emissions_unit_id_epa"]
    sorted_segments = (
        crosswalk_df.select([*group_cols, "start_year", "end_year"])
        .unique()
        .sort([*group_cols, "start_year"], nulls_last=False)
        .with_columns(
            _segment_index=pl.int_range(pl.len()).over(group_cols),
            _prev_end_year=pl.col("end_year").shift(1).over(group_cols),
        )
    )
    # A segment overlaps the one before it (in start_year order, nulls sorting
    # first) if: the previous segment's end_year is null (open-ended forward, so
    # nothing should follow it), this segment's start_year is null (open-ended
    # backward, so nothing should precede it, but something does), or the two
    # spans explicitly overlap.
    violations = sorted_segments.filter(
        (pl.col("_segment_index") > 0)
        & (
            pl.col("_prev_end_year").is_null()
            | pl.col("start_year").is_null()
            | (pl.col("start_year") <= pl.col("_prev_end_year"))
        )
    )

    if violations.height > 0:
        logger.error(
            f"Found {violations.height} overlapping EPA-EIA crosswalk segments"
        )
        raise AssertionError(
            "The core_epa__assn_eia_epacamd crosswalk has overlapping "
            "start_year/end_year segments for some plant_id_epa and "
            f"emissions_unit_id_epa group:\n{violations}"
        )


def transform_epacems(
    raw_lf: pl.LazyFrame,
    core_epa__assn_eia_epacamd: pl.DataFrame,
    plant_utc_offset: pl.DataFrame,
) -> pl.LazyFrame:
    """Transform EPA CEMS hourly data and ready it for export to Parquet.

    Args:
        raw_lf: LazyFrame pointing to raw EPA CEMS data.
        core_epa__assn_eia_epacamd: EPA-EIA crosswalk DataFrame.
        core_eia__entity_plants: EIA plants DataFrame.

    Returns:
        A single year_quarter of EPA CEMS data
    """
    measurement_cols = [
        "nox_mass_measurement_code",
        "so2_mass_measurement_code",
        "co2_mass_measurement_code",
    ]
    mapped_measurement_codes = {
        "CALC": "Calculated",
        "OTHER": "Other",
        "MEASSUB": "Measured and Substitute",
        "MEASURE": "Measured",
        "SUB": "Substitute",
        "Unknown Code": None,
        "Not Applicable": None,
        "Undetermined": None,
    }
    return (
        raw_lf.with_columns(
            pl.col(col).replace(mapped_measurement_codes).alias(col)
            for col in measurement_cols
        )
        .pipe(apply_pudl_dtypes_polars, resource="core_epacems__hourly_emissions")
        .with_columns(
            # Strip leading zeros from strings
            # TODO: Update method in helpers.py with polars implementation from here.
            emissions_unit_id_epa=pl.when(
                pl.col("emissions_unit_id_epa").str.contains(r"^\d+$")
            )
            .then(pl.col("emissions_unit_id_epa").str.strip_chars_start("0"))
            .otherwise(pl.col("emissions_unit_id_epa"))
        )
        .pipe(harmonize_eia_epa_orispl, core_epa__assn_eia_epacamd.lazy())
        .pipe(convert_to_utc, plant_utc_offset=plant_utc_offset.lazy())
        # Fix gross load that is orders of magnitude too high
        .with_columns(
            gross_load_mw=pl.when(pl.col("gross_load_mw") > 2000)
            .then(pl.col("gross_load_mw") / 1000)
            .otherwise(pl.col("gross_load_mw")),
            # transform steam_load_1000_lbs to lbs
            steam_load_lbs=(pl.col("steam_load_1000_lbs") * 1000),
        )
        .drop("steam_load_1000_lbs")  # drop original
        .pipe(apply_pudl_dtypes_polars, resource="core_epacems__hourly_emissions")
    )


def _partitioned_path(pudl_paths: PudlPaths) -> Path:
    partitioned_path = (
        pudl_paths.pudl_output / "parquet" / "raw_epacems__hourly_emissions"
    )
    partitioned_path.mkdir(exist_ok=True)
    return partitioned_path


@dg.asset(
    required_resource_keys={"datastore", "global_data_config", "pudl_paths"},
    io_manager_key="parquet_io_manager",
    op_tags={"memory-use": "high"},
)
def core_epacems__hourly_emissions(
    context,
    _core_epa__assn_eia_epacamd_unique: pd.DataFrame,
    core_eia__entity_plants: pd.DataFrame,
) -> pl.LazyFrame:
    """Extract EPA CEMS data by quarter and write to partitioned Parquet files."""
    # Validate uniqueness once before processing all partitions
    unique_crosswalk = _collapse_crosswalk_to_plant_id_eia_ranges(
        pl.DataFrame(_core_epa__assn_eia_epacamd_unique)
    )
    _validate_crosswalk_uniqueness(unique_crosswalk)
    plant_utc_offset = _load_plant_utc_offset(pl.DataFrame(core_eia__entity_plants))
    partitioned_path = _partitioned_path(context.resources.pudl_paths)

    # Iterate over all the partitions we are processing, since polars is parallelized
    # internally and this will save us significant dagster process startup overhead and
    # avoid CPU resource contention.
    output_paths = []
    for year_quarter in context.resources.global_data_config.pudl.epacems.year_quarters:
        output_path = partitioned_path / f"{year_quarter}.parquet"
        logger.info(f"Processing EPA CEMS {year_quarter}")

        extract_quarter(context, year_quarter).pipe(
            transform_epacems,
            core_epa__assn_eia_epacamd=unique_crosswalk,
            plant_utc_offset=plant_utc_offset,
        ).sink_parquet(
            output_path,
            engine="streaming",
            compression=pudl.PARQUET_COMPRESSION,
            compression_level=pudl.PARQUET_COMPRESSION_LEVEL,
            row_group_size=100_000,
        )

        output_paths.append(output_path)

    return pl.scan_parquet(output_paths, low_memory=True)


@dg.asset(
    ins={
        "core_epacems__hourly_emissions": dg.AssetIn(
            input_manager_key="parquet_io_manager"
        ),
    },
)
def _core_epacems__emissions_unit_ids(
    core_epacems__hourly_emissions: pl.LazyFrame,
) -> pd.DataFrame:
    """Make unique annual plant_id_eia and emissions_unit_id_epa.

    Returns:
        dataframe with unique set of: "plant_id_eia", "year" and "emissions_unit_id_epa"
    """
    return (
        core_epacems__hourly_emissions.select(
            ["plant_id_eia", "year", "emissions_unit_id_epa"]
        )
        .unique()
        .collect(engine="streaming")
    ).to_pandas()
