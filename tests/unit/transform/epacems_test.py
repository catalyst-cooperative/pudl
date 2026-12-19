"""Unit tests for the pudl.transform.epacems module."""

import pandas as pd
import polars as pl
import pytest

import pudl.dagster.assets.core.glue as glue_assets
import pudl.transform.epacems as epacems


def test_harmonize_eia_epa_orispl():
    """Make sure that incorrect EPA ORISPL codes are fixed, respecting year ranges."""
    # The test df includes a value for plant_id_epa whose value for plant_id_eia
    # is different. Because the crosswalk gets trancated for the short tests based
    # on available plant/gen and plant/boiler keys, not all of the plant ids are
    # included. I had to find an example (2713-->58697) that would exist in the
    # version of the crosswalk created by the fast etl (i.e. the last few years).
    #
    # Unit 3/"1" additionally exercises a unit that moved plants and back (#5777):
    # plant_id_eia is 3 through 2019, 4 for 2020-2021, and back to 3 from 2022 on.
    cems_test_df = pl.DataFrame(
        {
            "plant_id_epa": [2713, 3, 3, 3, 10, 1111],
            "emissions_unit_id_epa": ["01A", "1", "1", "1", "2", "no-match"],
            "year": [2020, 2019, 2020, 2022, 2020, 2020],
        }
    )
    crosswalk_test_df = pl.DataFrame(
        {
            "plant_id_epa": [2713, 3, 3, 3, 10],
            "plant_id_eia": [58697, 3, 4, 3, 10],
            "emissions_unit_id_epa": ["01A", "1", "1", "1", "2"],
            "report_year": [2000, 2000, 2020, 2022, 2000],
            "valid_until_year": [2030, 2020, 2022, 2030, 2030],
        }
    )
    # The harmonize_eia_epa_orispl function should create a new column for the
    # official plant_id_eia values (picking the segment whose year range covers
    # each row's own year) and the combined id values for instances where there is
    # no match for the plant_id_epa/emissions_unit_id_epa combination.
    expected_df = pl.DataFrame(
        {
            "plant_id_epa": [2713, 3, 3, 3, 10, 1111],
            "emissions_unit_id_epa": ["01A", "1", "1", "1", "2", "no-match"],
            "year": [2020, 2019, 2020, 2022, 2020, 2020],
            "plant_id_eia": [58697, 3, 4, 3, 10, 1111],
        }
    )
    actual_df = (
        epacems.harmonize_eia_epa_orispl(cems_test_df.lazy(), crosswalk_test_df.lazy())
    ).collect()
    assert expected_df.equals(actual_df)


def test_harmonize_eia_epa_orispl_falls_back_outside_known_segment_years():
    """A CEMS row outside every known segment's years falls back to plant_id_epa.

    Mirrors a real case (plant 10298): a manual override only dates a unit's
    mapping starting from a repower year (e.g. 2014), with no segment at all for
    that same EPA unit's earlier years. A naive year-range join would drop those
    earlier rows entirely instead of falling back to the uncorrected plant_id_epa,
    silently losing real CEMS data (#5777).
    """
    cems_test_df = pl.DataFrame(
        {
            "plant_id_epa": [10298, 10298],
            "emissions_unit_id_epa": ["CG801", "CG801"],
            "year": [2010, 2014],
        }
    )
    crosswalk_test_df = pl.DataFrame(
        {
            "plant_id_epa": [10298],
            "plant_id_eia": [10298],
            "emissions_unit_id_epa": ["CG801"],
            "report_year": [2014],
            "valid_until_year": [2030],
        }
    )
    expected_df = pl.DataFrame(
        {
            "plant_id_epa": [10298, 10298],
            "emissions_unit_id_epa": ["CG801", "CG801"],
            "year": [2010, 2014],
            "plant_id_eia": [10298, 10298],
        }
    )
    actual_df = (
        epacems.harmonize_eia_epa_orispl(cems_test_df.lazy(), crosswalk_test_df.lazy())
    ).collect()
    assert expected_df.equals(actual_df)


def test_harmonize_eia_epa_orispl_extends_earliest_segment_to_sentinel_year():
    """A pre-2018 CEMS row still gets the benefit of the crosswalk's earliest segment.

    End-to-end check for the exact regression this guards against (#5777): EPA's
    automated crosswalk only has data from 2018 on, so without the sentinel-year
    backward extension in :func:`pudl.dagster.assets.core.glue._segment_crosswalk_by_year`,
    a CEMS row from before a unit's first automated-observed year would fall
    through to the unmatched fallback (the uncorrected ``plant_id_epa``) even
    though the mapping was almost certainly also valid earlier. This builds a
    segmented crosswalk the same way the real ETL does -- rather than hand-writing
    ``report_year``/``valid_until_year`` values -- and feeds it into the CEMS join,
    to prove the two pieces compose correctly and not just that each works alone.
    """
    core_epa__assn_eia_epacamd = pd.DataFrame(
        {
            "report_year": [2018, 2019, 2020],
            "plant_id_epa": [5000, 5000, 5000],
            "emissions_unit_id_epa": ["A", "A", "A"],
            "generator_id_epa": ["A", "A", "A"],
            "plant_id_eia": [6000, 6000, 6000],
            "boiler_id": pd.array([pd.NA, pd.NA, pd.NA], dtype="Int64"),
            "generator_id": ["G1", "G1", "G1"],
        }
    )
    no_manual_overrides = pd.DataFrame(
        columns=[
            "plant_id_epa",
            "emissions_unit_id_epa",
            "plant_id_eia",
            "generator_id",
            "start_year",
            "end_year",
            "mapping_type",
            "notes",
        ]
    ).astype({"start_year": "Int64", "end_year": "Int64"})

    # dg.asset-decorated functions type-check as returning `object`, not their
    # declared return type, when called directly.
    crosswalk: pd.DataFrame = glue_assets._core_epa__assn_eia_epacamd_unique(  # type: ignore[bad-return]
        core_epa__assn_eia_epacamd=core_epa__assn_eia_epacamd,
        _core_epa__assn_eia_epacamd_manual=no_manual_overrides,
    )
    segment = crosswalk.iloc[0]
    assert segment["report_year"] == glue_assets.PRE_CROSSWALK_SENTINEL_YEAR, (
        f"\n{crosswalk}"
    )

    # Well before 2018 (the automated crosswalk's own first observed year for this
    # unit), but after the sentinel year, so it should still match this segment.
    pre_2018_year = (glue_assets.PRE_CROSSWALK_SENTINEL_YEAR + 2018) // 2
    cems_test_df = pl.DataFrame(
        {
            "plant_id_epa": [5000],
            "emissions_unit_id_epa": ["A"],
            "year": [pre_2018_year],
        }
    )
    actual_df = epacems.harmonize_eia_epa_orispl(
        cems_test_df.lazy(), pl.from_pandas(crosswalk).lazy()
    ).collect()

    assert actual_df["plant_id_eia"].to_list() == [6000], f"\n{actual_df}"


def test_validate_crosswalk_uniqueness_passes_non_overlapping_segments():
    """Non-overlapping report_year/valid_until_year segments shouldn't raise.

    The two segments touch exactly (one ends where the next begins), which is a
    legitimate, non-overlapping adjacency under the half-open interval convention.
    """
    crosswalk_df = pl.DataFrame(
        {
            "plant_id_epa": [3, 3],
            "emissions_unit_id_epa": ["1", "1"],
            "plant_id_eia": [3, 4],
            "report_year": [2000, 2020],
            "valid_until_year": [2020, 2030],
        }
    )
    epacems._validate_crosswalk_uniqueness(crosswalk_df)


def test_validate_crosswalk_uniqueness_raises_on_overlap():
    """Two segments claiming the same year for one EPA unit should raise."""
    crosswalk_df = pl.DataFrame(
        {
            "plant_id_epa": [3, 3],
            "emissions_unit_id_epa": ["1", "1"],
            "plant_id_eia": [3, 4],
            "report_year": [2000, 2019],
            "valid_until_year": [2021, 2030],
        }
    )
    with pytest.raises(AssertionError, match="overlapping"):
        epacems._validate_crosswalk_uniqueness(crosswalk_df)


def test_collapse_crosswalk_to_plant_id_eia_ranges_merges_same_plant_edges():
    """Edge-level segments that agree on plant_id_eia collapse without raising.

    Mirrors a real false-positive case (plant 664/"CC1"): the same EPA unit maps to
    more than one generator_id at once, with each edge's own report_year/
    valid_until_year boundary -- these should never look like a plant_id_eia
    conflict, since every edge agrees on plant_id_eia.
    """
    crosswalk_df = pl.DataFrame(
        {
            "plant_id_epa": [664, 664, 664],
            "emissions_unit_id_epa": ["CC1", "CC1", "CC1"],
            "plant_id_eia": [664, 664, 664],
            "generator_id": ["8", "GT2", "8.2"],
            "report_year": [2000, 2019, 2021],
            "valid_until_year": [2019, 2021, 2030],
        }
    )

    collapsed = epacems._collapse_crosswalk_to_plant_id_eia_ranges(crosswalk_df)

    assert collapsed.height == 1, f"Expected one merged range: \n{collapsed}"
    row = collapsed.row(0, named=True)
    assert (row["report_year"], row["valid_until_year"]) == (2000, 2030)
    epacems._validate_crosswalk_uniqueness(collapsed)


def test_collapse_crosswalk_to_plant_id_eia_ranges_keeps_real_conflicts_separate():
    """A genuine plant_id_eia change across years isn't merged away."""
    crosswalk_df = pl.DataFrame(
        {
            "plant_id_epa": [1571, 1571, 1571],
            "emissions_unit_id_epa": ["SMECO", "SMECO", "SMECO"],
            "plant_id_eia": [1571, 65285, 1571],
            "generator_id": ["GT1", "GT1", "GT1"],
            "report_year": [2000, 2021, 2023],
            "valid_until_year": [2021, 2023, 2030],
        }
    )

    collapsed = epacems._collapse_crosswalk_to_plant_id_eia_ranges(crosswalk_df)

    assert collapsed.height == 3, (
        f"Expected the round-trip's 3 segments to stay separate: \n{collapsed}"
    )
    epacems._validate_crosswalk_uniqueness(collapsed)
