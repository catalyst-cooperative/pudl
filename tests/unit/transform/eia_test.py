"""Unit tests for the pudl.transform.eia module."""

import numpy as np
import pandas as pd
import pytest
import timezonefinder

from pudl.extract.excel import ExcelMetadata
from pudl.metadata.resources import EiaEntity
from pudl.settings import (
    Eia860DataConfig,
    Eia861DataConfig,
    Eia923DataConfig,
    EiaDataConfig,
)
from pudl.transform.eia import (
    SPECIAL_CASE_HARVESTERS,
    _compile_all_entity_records,
    _restrict_years,
    find_timezone,
    occurrence_consistency,
)


@pytest.mark.parametrize("n_owners", [1, 3])
def test_utility_state_excludes_plant_state(n_owners: int) -> None:
    """Plant states must neither tie nor outvote the operator's address."""
    date = pd.Timestamp("2024-01-01")
    ownership = pd.DataFrame(
        {
            "report_date": date,
            "utility_id": 18642,
            "utility_name": "TVA",
            "state": "MS",
            "ownership_id": range(1, n_owners + 1),
            "owner_name": "Owner",
            "owner_state": "AL",
            "owner_country": "USA",
            "owner_street_address": "1 Main St",
            "owner_city": "Mobile",
            "owner_zip": "36602",
        }
    ).rename(columns=ExcelMetadata("eia860").get_column_map("ownership", year=2024))
    utilities = pd.DataFrame(
        {"report_date": [date], "utility_id_eia": [18642], "state": ["TN"]}
    )
    records = _compile_all_entity_records(
        EiaEntity.UTILITIES, {"ownership": ownership, "utilities": utilities}
    )
    operators = records.loc[records.utility_id_eia == 18642, "utility_name_eia"]
    assert operators.dropna().tolist() == ["TVA"] * n_owners
    keys = ["utility_id_eia", "report_date"]
    votes = occurrence_consistency(["utility_id_eia"], records, "state", keys)
    states = _winners(votes, keys, "state")
    assert states[1, date] == "AL"
    assert states.get((18642, date)) == "TN"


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
