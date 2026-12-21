"""Unit tests for the pudl.transform.eia module."""

import numpy as np
import pandas as pd
import pytest
import timezonefinder

from pudl.settings import (
    Eia860DataConfig,
    Eia861DataConfig,
    Eia923DataConfig,
    EiaDataConfig,
)
from pudl.transform.eia import (
    SPECIAL_CASE_HARVESTERS,
    _assign_unit_ids_from_bga_graph,
    _restrict_years,
    find_timezone,
    occurrence_consistency,
)


def _bga_rows(rows: list[dict]) -> pd.DataFrame:
    """Build a minimal ``bga_out``-shaped input for :func:`_assign_unit_ids_from_bga_graph`.

    Fills in ``report_date`` and ``unit_id_eia`` with defaults when a test case
    doesn't care about them, since the real caller always supplies all five columns.
    Casts id columns to ``pd.StringDtype()``, matching what the real caller passes
    in: the pyarrow-backed string dtype behaves differently from plain object-dtype
    strings for some pandas operations (see the ``.agg(set)``/``.apply(set)`` note
    in ``_assign_unit_ids_from_bga_graph``), so tests built on plain Python strings
    can pass while the real pipeline fails.
    """
    df = pd.DataFrame(
        [
            {
                "report_date": pd.Timestamp("2020-01-01"),
                "unit_id_eia": pd.NA,
                **row,
            }
            for row in rows
        ]
    )
    return df.astype(
        {
            "generator_id": pd.StringDtype(),
            "boiler_id": pd.StringDtype(),
            "unit_id_eia": pd.StringDtype(),
        }
    )


def _tied_rows(codes: tuple[str, ...]) -> list[dict]:
    """Build 50 plants each reporting ``codes`` tied 1-1-...-1 across N tables.

    Insertion order of the codes rotates by plant so that a winner which merely
    tracked insertion order (rather than value) would not accidentally look
    alphabetical.
    """
    rows = []
    n = len(codes)
    for plant_id in range(50):
        shift = plant_id % n
        ordered = codes[shift:] + codes[:shift]
        for table_i, code in enumerate(ordered):
            rows.append(
                {
                    "plant_id_eia": plant_id,
                    "generator_id": "1",
                    "report_date": pd.Timestamp("2011-01-01"),
                    "prime_mover_code": code,
                    "table": f"table_{table_i}",
                }
            )
    return rows


def _winners(col_df: pd.DataFrame, cols_to_consit: list[str], col: str) -> pd.Series:
    """Pick the winning value per entity the way harvest_entity_tables does.

    harvest_entity_tables takes ``col_df[col_df["is_candidate"]]`` straight from
    :func:`occurrence_consistency` and keeps the first row per entity
    (``drop_duplicates``), relying on that function's documented consistent_rate/col
    sort to make the "first row" the alphabetically first tied value. This mirrors that
    same "first row wins" contract directly, instead of copying harvest_entity_tables'
    exact drop_duplicates/subset call, so this test doesn't need to change in lockstep
    with unrelated refactors of that function.
    """
    return (
        col_df[col_df["is_candidate"]]
        .groupby(cols_to_consit, observed=True)[col]
        .first()
    )


def test_occurrence_consistency_tiebreak_is_alphabetical():
    """Exactly-tied candidate values must resolve ties deterministically.

    Regression test: previously ``occurrence_consistency`` sorted only by
    consistent_rate, so values exactly tied on it (e.g. a column harvested with
    ``strictness=0``, where every distinct value is a candidate) resolved to whichever
    value happened to come first, which isn't guaranteed to be stable across
    pandas/numpy versions or upstream row order. Real production data hit this:
    plant_id_eia=50973/generator_id="GN27" reported ``prime_mover_code`` as "CA" in one
    source table and "ST" in another for report_date 2011-01-01, tied 1-1.
    :func:`occurrence_consistency` should always resolve such ties to the alphabetically
    first value, per :ref:`entity_resolution`.

    To prove the winner tracks the *value* rather than some incidental artifact of row
    order, we run the same tied entities twice: once with the original codes, and once
    with a different set of tied codes (frequencies untouched) so the alphabetically
    first value flips. The winner must flip too.
    """
    cols_to_consit = ["plant_id_eia", "generator_id", "report_date"]

    compiled_df = pd.DataFrame(_tied_rows(("CA", "ST")))
    col_df = occurrence_consistency(
        ["plant_id_eia", "generator_id"],
        compiled_df,
        "prime_mover_code",
        cols_to_consit,
        strictness=0.0,
    )
    winners = _winners(col_df, cols_to_consit, "prime_mover_code")
    assert (winners == "CA").all(), (
        f"Expected 'CA' (alphabetically first) to win every tie, got:\n{winners}"
    )

    # Generate a new dataframe with a different, larger set of tied values so the
    # alphabetically first one flips, without touching how often each value occurs.
    relabeled_df = pd.DataFrame(_tied_rows(("ZZ", "AA", "MM")))
    relabeled_col_df = occurrence_consistency(
        ["plant_id_eia", "generator_id"],
        relabeled_df,
        "prime_mover_code",
        cols_to_consit,
        strictness=0.0,
    )
    relabeled_winners = _winners(relabeled_col_df, cols_to_consit, "prime_mover_code")
    assert (relabeled_winners == "AA").all(), (
        "Expected the winner to track the alphabetically first value even "
        f"after relabeling, got:\n{relabeled_winners}"
    )


@pytest.mark.parametrize(
    "lng,lat,state,expected",
    [
        (-122.3, 47.6, "WA", "America/Los_Angeles"),
        (np.nan, np.nan, "WA", "America/Los_Angeles"),
        (None, None, "WA", "America/Los_Angeles"),
        (pd.NA, pd.NA, "WA", "America/Los_Angeles"),
        (200.0, 47.6, "WA", "America/Los_Angeles"),
        (np.nan, np.nan, None, None),
    ],
)
def test_find_timezone_falls_back_to_state(lng, lat, state, expected):
    """Missing or invalid coordinates fall back to the state's approximate zone."""
    tz = find_timezone(
        lng=lng,
        lat=lat,
        state=state,
        strict=False,
        tz_finder=timezonefinder.TimezoneFinder(),
    )
    assert tz == expected


def test_find_timezone_strict_raises_on_missing_coordinates():
    """With strict=True, missing coordinates raise instead of using the state."""
    with pytest.raises(ValueError, match="Can't find timezone"):
        find_timezone(
            lng=np.nan,
            lat=np.nan,
            state="WA",
            strict=True,
            tz_finder=timezonefinder.TimezoneFinder(),
        )


def test_restrict_years_keeps_years_in_both_860_and_923():
    """Only report years configured for both EIA-860 and EIA-923 are retained."""
    eia_data_config = EiaDataConfig(
        eia860=Eia860DataConfig(years=[2018, 2019, 2020], eia860m=False),
        eia923=Eia923DataConfig(years=[2019, 2020, 2021]),
    )
    df = pd.DataFrame(
        {"report_date": pd.to_datetime([f"{year}-01-01" for year in range(2017, 2023)])}
    )
    out = _restrict_years(df, eia_data_config)
    assert pd.DatetimeIndex(out["report_date"]).year.tolist() == [2019, 2020]


def test_restrict_years_requires_eia860_and_eia923():
    """A config selecting neither EIA-860 nor EIA-923 raises a clear error."""
    eia_data_config = EiaDataConfig(eia861=Eia861DataConfig())
    assert eia_data_config.eia860 is None
    with pytest.raises(ValueError, match="requires both EIA-860 and EIA-923"):
        _restrict_years(pd.DataFrame({"report_date": []}), eia_data_config)


@pytest.mark.parametrize("col", ["latitude", "longitude"])
def test_special_case_lat_long_harvesters_round_to_one_decimal(col):
    """Lat/long harvesters bind round_to=1, recovering a value that is only
    consistent once rounded."""
    dirty_df = pd.DataFrame(
        {
            "plant_id_eia": [1] * 4,
            "report_date": pd.to_datetime(["2020-01-01"] * 4),
            "table": ["a", "b", "c", "d"],
            col: [40.11, 40.12, 40.13, 40.17],
        }
    )
    entity_id_df = pd.DataFrame({"plant_id_eia": [1]})
    clean_df = entity_id_df.assign(**{col: np.nan})
    out = SPECIAL_CASE_HARVESTERS[col](
        dirty_df, clean_df, entity_id_df, ["plant_id_eia"], col, ["plant_id_eia"]
    )
    assert out[col].tolist() == [40.1]


def test_assign_unit_ids_from_bga_graph_merges_generators_sharing_a_boiler():
    """Two generators wired to the same boiler get the same unit_id_pudl.

    This is the BGA graph's core job: a boiler is a real physical link, so any
    generators that share one belong in the same unit regardless of what unit code,
    if any, EIA reported for them.
    """
    bga_out = _bga_rows(
        [
            {"plant_id_eia": 1, "generator_id": "1", "boiler_id": "1A"},
            {"plant_id_eia": 1, "generator_id": "2", "boiler_id": "1A"},
        ]
    )
    out = _assign_unit_ids_from_bga_graph(bga_out)
    unit_ids = out.set_index("generator_id")["unit_id_pudl"]
    assert unit_ids["1"] == unit_ids["2"]


def test_assign_unit_ids_from_bga_graph_separates_generators_with_distinct_boilers():
    """Generators wired to different, unconnected boilers get different unit_id_pudl."""
    bga_out = _bga_rows(
        [
            {"plant_id_eia": 1, "generator_id": "1", "boiler_id": "1A"},
            {"plant_id_eia": 1, "generator_id": "2", "boiler_id": "2A"},
        ]
    )
    out = _assign_unit_ids_from_bga_graph(bga_out)
    unit_ids = out.set_index("generator_id")["unit_id_pudl"]
    assert unit_ids["1"] != unit_ids["2"]


def test_assign_unit_ids_from_bga_graph_resets_unit_id_counter_per_plant():
    """unit_id_pudl values start over at 1 within each plant, not globally."""
    bga_out = _bga_rows(
        [
            {"plant_id_eia": 1, "generator_id": "1", "boiler_id": "1A"},
            {"plant_id_eia": 1, "generator_id": "2", "boiler_id": "2A"},
            {"plant_id_eia": 2, "generator_id": "1", "boiler_id": "1A"},
        ]
    )
    out = _assign_unit_ids_from_bga_graph(bga_out)
    plant_2_unit = out[(out.plant_id_eia == 2) & (out.generator_id == "1")]
    assert plant_2_unit["unit_id_pudl"].iloc[0] == 1


def test_assign_unit_ids_from_bga_graph_merges_boilerless_generators_sharing_a_unit_code():
    """Two generators with no boiler at all, but a shared EIA "Unit Code"
    (unit_id_eia), get the same unit_id_pudl.

    This is the fix for
    `catalyst-cooperative/pudl#5778 <https://github.com/catalyst-cooperative/pudl/issues/5778>`__:
    boilerless generators (e.g. the combustion turbines of a combined-cycle plant,
    which have no boiler of their own) previously never became graph nodes at all,
    so they could never be connected to their sibling generators even when EIA's
    "Unit Code" said they belonged together.
    """
    bga_out = _bga_rows(
        [
            {
                "plant_id_eia": 1,
                "generator_id": "1",
                "boiler_id": pd.NA,
                "unit_id_eia": "UNIT1",
            },
            {
                "plant_id_eia": 1,
                "generator_id": "2",
                "boiler_id": pd.NA,
                "unit_id_eia": "UNIT1",
            },
        ]
    )
    out = _assign_unit_ids_from_bga_graph(bga_out)
    unit_ids = out.set_index("generator_id")["unit_id_pudl"]
    assert unit_ids["1"] == unit_ids["2"]


def test_assign_unit_ids_from_bga_graph_bridges_boiler_and_unit_code_links():
    """A unit-code link can bridge two generators that each have their own,
    otherwise-unconnected boiler.

    Generator "1" (boiler "1A") and generator "2" (boiler "2A") share no boiler, so
    without the unit-code link they'd be in separate units; sharing unit_id_eia
    "UNIT1" merges them into one.
    """
    bga_out = _bga_rows(
        [
            {
                "plant_id_eia": 1,
                "generator_id": "1",
                "boiler_id": "1A",
                "unit_id_eia": "UNIT1",
            },
            {
                "plant_id_eia": 1,
                "generator_id": "2",
                "boiler_id": "2A",
                "unit_id_eia": "UNIT1",
            },
        ]
    )
    out = _assign_unit_ids_from_bga_graph(bga_out)
    unit_ids = out.set_index("generator_id")["unit_id_pudl"]
    assert unit_ids["1"] == unit_ids["2"]


def test_assign_unit_ids_from_bga_graph_unit_codes_dont_cross_plants():
    """The same raw unit_id_eia string reported at two different plants must not
    merge generators across plants -- unit codes are only meaningful within a
    single plant.
    """
    bga_out = _bga_rows(
        [
            {
                "plant_id_eia": 1,
                "generator_id": "1",
                "boiler_id": pd.NA,
                "unit_id_eia": "UNIT1",
            },
            {
                "plant_id_eia": 2,
                "generator_id": "1",
                "boiler_id": pd.NA,
                "unit_id_eia": "UNIT1",
            },
        ]
    )
    out = _assign_unit_ids_from_bga_graph(bga_out)
    assert out["plant_id_eia"].tolist() == [1, 2]
    # Each plant's counter restarts at 1, so both being "1" reflects two separate
    # singleton units, not one merged unit spanning both plants.
    assert (out["unit_id_pudl"] == 1).all()


def test_assign_unit_ids_from_bga_graph_gives_every_generator_a_unit():
    """A generator with neither a boiler nor a unit code still gets a unit_id_pudl
    of its own, rather than being dropped or left null.

    This is the other half of comprehensive coverage: every generator that reaches
    this function ends up with a usable unit_id_pudl, even an isolated one.
    """
    bga_out = _bga_rows(
        [
            {"plant_id_eia": 1, "generator_id": "1", "boiler_id": pd.NA},
        ]
    )
    out = _assign_unit_ids_from_bga_graph(bga_out)
    assert out["unit_id_pudl"].notna().all()


def test_assign_unit_ids_from_bga_graph_logs_multiple_eia_unit_codes(caplog):
    """A unit_id_pudl spanning more than one raw unit_id_eia value logs a warning.

    This happens when two generators share a boiler (so the graph merges them into
    one unit_id_pudl) but EIA reported different unit codes for them -- a data-quality
    inconsistency worth flagging, not an error worth raising on.
    """
    bga_out = _bga_rows(
        [
            {
                "plant_id_eia": 1,
                "generator_id": "1",
                "boiler_id": "1A",
                "unit_id_eia": "UNIT1",
            },
            {
                "plant_id_eia": 1,
                "generator_id": "2",
                "boiler_id": "1A",
                "unit_id_eia": "UNIT2",
            },
        ]
    )
    _assign_unit_ids_from_bga_graph(bga_out)
    assert "Multiple EIA unit codes" in caplog.text
