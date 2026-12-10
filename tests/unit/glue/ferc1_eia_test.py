"""Unit tests for the glue subpackage."""

import pandas as pd
import pytest

from pudl.glue import ferc1_eia
from pudl.glue.ferc1_eia import (
    find_disconnected_pudl_ids,
    get_baseline_disconnected_pudl_ids,
    get_core_eia923_plant_ids,
    get_missing_ids,
    get_util_ids_eia_unmapped,
    get_utility_map_pudl,
    get_utility_most_recent_capacity,
    label_missing_ids_for_manual_mapping,
)


def test_get_missing_ids():
    """Test that missing IDs grabs the missing IDs in the right table only."""
    id_col = "id_col"
    ids_left = pd.DataFrame({id_col: [1, 2, 3, 4]})
    ids_right = pd.DataFrame({id_col: [2, 3, 4, 5]})

    pd.testing.assert_index_equal(
        pd.Index([5], name=id_col),
        get_missing_ids(ids_left=ids_left, ids_right=ids_right, id_cols=[id_col]),
    )


def test_label_missing_ids_for_manual_mapping():
    """Missing IDs get labeled with the corresponding rows of the label table."""
    id_col = "id_col"
    missing_ids = pd.Index([2, 3], name=id_col)
    label_df = pd.DataFrame({id_col: [1, 2, 3], "name": ["a", "b", "c"]})

    labeled = label_missing_ids_for_manual_mapping(missing_ids, label_df)

    pd.testing.assert_frame_equal(
        labeled,
        pd.DataFrame({"name": ["b", "c"]}, index=pd.Index([2, 3], name=id_col)),
    )


def test_get_utility_most_recent_capacity():
    """Only the most recent report_date's capacity should be summed per utility."""
    core_eia860__scd_generators = pd.DataFrame(
        {
            "utility_id_eia": [1, 1, 1, 2],
            "capacity_mw": [10.0, 20.0, 5.0, 100.0],
            "report_date": pd.to_datetime(
                ["2020-01-01", "2020-01-01", "2019-01-01", "2020-01-01"]
            ),
        }
    )

    util_recent_cap = get_utility_most_recent_capacity(core_eia860__scd_generators)

    pd.testing.assert_series_equal(
        util_recent_cap.sort_index(),
        pd.Series(
            [30.0, 100.0],
            index=pd.Index([1, 2], name="utility_id_eia"),
            name="capacity_mw",
        ),
    )


def test_get_core_eia923_plant_ids():
    """Plant IDs are pooled across all provided EIA-923 tables."""
    eia923_dfs = {
        "core_eia923__monthly_generation_fuel": pd.DataFrame({"plant_id_eia": [1, 2]}),
        "core_eia923__monthly_boiler_fuel": pd.DataFrame({"plant_id_eia": [2, 3]}),
    }

    assert get_core_eia923_plant_ids(eia923_dfs) == {1, 2, 3}


def test_get_util_ids_eia_unmapped():
    """Unmapped EIA utilities are labeled with capacity and FERC1-linkage flags."""
    out_eia__yearly_utilities = pd.DataFrame(
        {
            "utility_id_eia": [1, 2, 3],
            "utility_name_eia": ["mapped_util", "linked_util", "unlinked_util"],
        }
    )
    out_eia__yearly_generators = pd.DataFrame(
        {
            "utility_id_eia": [2, 3],
            "plant_id_eia": [100, 200],
        }
    )
    utilities_eia_mapped = pd.DataFrame({"utility_id_eia": [1]})
    eia923_plant_ids = {100}
    util_recent_cap = pd.Series(
        [5.0, 7.0], index=pd.Index([2, 3], name="utility_id_eia"), name="capacity_mw"
    )

    unmapped = get_util_ids_eia_unmapped(
        out_eia__yearly_utilities=out_eia__yearly_utilities,
        out_eia__yearly_generators=out_eia__yearly_generators,
        utilities_eia_mapped=utilities_eia_mapped,
        eia923_plant_ids=eia923_plant_ids,
        util_recent_cap=util_recent_cap,
    )

    assert set(unmapped.index) == {2, 3}
    assert unmapped.loc[2, "link_to_ferc1"]
    assert not unmapped.loc[3, "link_to_ferc1"]


def _utility_map(rows: list[tuple]) -> pd.DataFrame:
    """Make a utility map from (utility_id_pudl, utility_id_ferc1, utility_id_eia)."""
    return pd.DataFrame(
        rows, columns=["utility_id_pudl", "utility_id_ferc1", "utility_id_eia"]
    ).convert_dtypes()


@pytest.mark.parametrize(
    "rows, expected",
    [
        pytest.param([(1, 10, 100), (2, 20, 200)], [], id="one-record-per-pudl-id"),
        pytest.param(
            # Two EIA IDs for one FERC ID, chained by the shared FERC ID.
            [(1, 10, 100), (1, 10, 101), (1, 10, pd.NA)],
            [],
            id="linked-by-shared-ferc-id",
        ),
        pytest.param(
            # Chained through both kinds of ID: 10-100, 100-11, 11-101.
            [(1, 10, 100), (1, 11, 100), (1, 11, 101)],
            [],
            id="linked-through-chain",
        ),
        pytest.param(
            # Unrelated records that were given the same PUDL ID.
            [(1, 10, 100), (1, pd.NA, 200), (2, 20, 300)],
            [1],
            id="unrelated-records-same-pudl-id",
        ),
        pytest.param(
            # A FERC-only record that shares nothing with the linked records.
            [(1, 10, 100), (1, 10, pd.NA), (1, 11, pd.NA)],
            [1],
            id="ferc-only-record-not-linked",
        ),
        pytest.param(
            [(2, 10, 100), (2, 11, 200), (1, 20, 300), (1, 21, 400)],
            [1, 2],
            id="sorted-and-multiple",
        ),
    ],
)
def test_find_disconnected_pudl_ids(rows, expected):
    """Only PUDL IDs with records that share no FERC or EIA ID are found."""
    assert find_disconnected_pudl_ids(_utility_map(rows)) == expected


@pytest.mark.parametrize(
    "baseline, should_raise",
    [([], True), ([1], False)],
    ids=["not-in-baseline", "in-baseline"],
)
def test_get_utility_map_pudl_rejects_unreviewed_disconnected_ids(
    mocker, tmp_path, baseline, should_raise
):
    """A new PUDL ID with disconnected records fails unless it is in the baseline."""
    csv_path = tmp_path / "utility_id_pudl.csv"
    pd.DataFrame(
        {
            "utility_id_pudl": [1, 1, 2],
            "utility_id_ferc1": [10, pd.NA, 20],
            "utility_name_ferc1": ["a", pd.NA, "c"],
            "utility_id_eia": [100, 200, 300],
            "utility_name_eia": ["a", "b", "c"],
        }
    ).to_csv(csv_path, index=False)
    mocker.patch.object(ferc1_eia, "UTIL_ID_PUDL_MAP_CSV", csv_path)
    mocker.patch.object(
        ferc1_eia, "get_baseline_disconnected_pudl_ids", return_value=set(baseline)
    )

    if should_raise:
        with pytest.raises(AssertionError, match="share FERC or EIA IDs"):
            get_utility_map_pudl()
    else:
        assert len(get_utility_map_pudl()) == 3


def test_baseline_disconnected_pudl_ids_match_the_utility_map():
    """The baseline lists exactly the disconnected PUDL IDs in the real mapping.

    Fixing an ID must also remove it from the baseline, so the baseline only shrinks.
    """
    utility_map = pd.read_csv(ferc1_eia.UTIL_ID_PUDL_MAP_CSV).convert_dtypes()
    assert (
        set(find_disconnected_pudl_ids(utility_map))
        == get_baseline_disconnected_pudl_ids()
    )
