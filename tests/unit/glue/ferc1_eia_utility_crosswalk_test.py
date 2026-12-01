"""Unit tests for the FERC1-EIA utility crosswalk promote step."""

import pandas as pd
import pandas.testing as tm

from pudl.glue.ferc1_eia_utility_crosswalk import build_status, promote

PUDL = "utility_id_pudl"
FERC = "utility_id_ferc1"
FERC_NAME = "utility_name_ferc1"
EIA = "utility_id_eia"
EIA_NAME = "utility_name_eia"
NOTES = "notes"


def _map(rows: list[dict]) -> pd.DataFrame:
    """Build a ``utility_id_pudl.csv`` DataFrame with a fixed column order."""
    return pd.DataFrame(rows, columns=[PUDL, FERC, FERC_NAME, EIA, EIA_NAME, NOTES])


def _decisions(rows: list[dict]) -> pd.DataFrame:
    """Build a decisions DataFrame with the canonical columns."""
    cols = [
        "utility_id_ferc1",
        "outcome",
        "utility_ids_eia",
        "uncertain",
        "numeric_informed",
        "notes",
        "decided_at",
    ]
    base = {
        "utility_id_ferc1": 0,
        "outcome": "matched",
        "utility_ids_eia": "",
        "uncertain": False,
        "numeric_informed": False,
        "notes": "",
        "decided_at": "2026-01-01T00:00:00+00:00",
    }
    return pd.DataFrame([{**base, **r} for r in rows], columns=cols)


def _ferc(pudl: int, ferc: int, name: str | None = None) -> dict:
    return {
        PUDL: pudl,
        FERC: ferc,
        FERC_NAME: name if name is not None else f"ferc {ferc}",
        EIA: pd.NA,
        EIA_NAME: pd.NA,
        NOTES: "",
    }


def _eia(pudl: int, eia: int, name: str | None = None) -> dict:
    return {
        PUDL: pudl,
        FERC: pd.NA,
        FERC_NAME: pd.NA,
        EIA: eia,
        EIA_NAME: name if name is not None else f"eia {eia}",
        NOTES: "",
    }


def test_build_status_sorts_and_preserves_outcomes():
    decisions = _decisions(
        [
            {"utility_id_ferc1": 3, "outcome": "skipped"},
            {"utility_id_ferc1": 1, "outcome": "no_match"},
            {"utility_id_ferc1": 2, "outcome": "matched", "utility_ids_eia": "10;20"},
        ]
    )
    status = build_status(decisions)
    assert list(status["utility_id_ferc1"]) == [1, 2, 3]
    assert set(status["outcome"]) == {"matched", "no_match", "skipped"}
    assert status.loc[1, "utility_ids_eia"] == "10;20"


def test_promote_merges_ferc_and_eia_components():
    existing = _map([_ferc(5, 100), _eia(9, 200)])
    decisions = _decisions(
        [{"utility_id_ferc1": 100, "utility_ids_eia": "200", "outcome": "matched"}]
    )

    updated, status, _ = promote(decisions, existing)

    # Both utilities now share the smallest PUDL ID (5).
    assert updated.loc[updated[FERC] == 100, PUDL].iloc[0] == 5
    assert updated.loc[updated[EIA] == 200, PUDL].iloc[0] == 5
    assert (updated[PUDL] == 5).all()
    assert len(status) == 1


def test_promote_is_idempotent():
    existing = _map([_ferc(5, 100), _eia(9, 200), _ferc(7, 101)])
    decisions = _decisions(
        [{"utility_id_ferc1": 100, "utility_ids_eia": "200", "outcome": "matched"}]
    )

    once, _, _ = promote(decisions, existing)
    twice, _, _ = promote(decisions, once)

    tm.assert_frame_equal(once, twice)


def test_promote_skipped_leaves_utility_unmatched():
    existing = _map([_ferc(5, 100), _eia(9, 200)])
    decisions = _decisions([{"utility_id_ferc1": 100, "outcome": "skipped"}])

    updated, status, _ = promote(decisions, existing)

    # No link added: FERC 100 stays at PUDL 5, EIA 200 stays at PUDL 9.
    assert updated.loc[updated[FERC] == 100, PUDL].iloc[0] == 5
    assert updated.loc[updated[EIA] == 200, PUDL].iloc[0] == 9
    assert updated[PUDL].nunique() == 2
    # ...but the skipped decision is recorded in the status.
    assert list(status["outcome"]) == ["skipped"]


def test_promote_no_match_is_recorded_but_not_linked():
    existing = _map([_ferc(5, 100), _eia(9, 200)])
    decisions = _decisions([{"utility_id_ferc1": 100, "outcome": "no_match"}])

    updated, status, _ = promote(decisions, existing)

    assert updated[PUDL].nunique() == 2
    assert list(status["outcome"]) == ["no_match"]


def test_promote_uncertain_match_is_still_promoted():
    existing = _map([_ferc(5, 100), _eia(9, 200)])
    decisions = _decisions(
        [
            {
                "utility_id_ferc1": 100,
                "utility_ids_eia": "200",
                "outcome": "matched",
                "uncertain": True,
            }
        ]
    )

    updated, status, _ = promote(decisions, existing)

    assert (updated[PUDL] == 5).all()
    assert bool(status.loc[0, "uncertain"]) is True


def test_promote_merges_existing_multi_eia_group():
    # EIA 200 and 201 are already grouped at PUDL 9 (a duplicated-EIA entity).
    existing = _map([_ferc(5, 100), _eia(9, 200), _eia(9, 201)])
    decisions = _decisions(
        [{"utility_id_ferc1": 100, "utility_ids_eia": "200", "outcome": "matched"}]
    )

    updated, _, _ = promote(decisions, existing)

    # The whole EIA group (200 *and* 201) follows 200 into FERC 100's PUDL ID.
    assert updated.loc[updated[EIA] == 200, PUDL].iloc[0] == 5
    assert updated.loc[updated[EIA] == 201, PUDL].iloc[0] == 5
    assert (updated[PUDL] == 5).all()


def test_promote_adds_brand_new_utilities():
    existing = _map([_ferc(5, 100)])
    names = _map([_eia(0, 300, name="brand new eia")])
    decisions = _decisions(
        [{"utility_id_ferc1": 100, "utility_ids_eia": "300", "outcome": "matched"}]
    )

    updated, _, _ = promote(decisions, existing, names=names)

    # EIA 300 did not exist yet; it is added and linked to FERC 100's PUDL ID.
    assert (updated[EIA] == 300).any()
    assert updated.loc[updated[EIA] == 300, PUDL].iloc[0] == 5
    assert updated.loc[updated[EIA] == 300, EIA_NAME].iloc[0] == "brand new eia"


def test_promote_merges_many_ferc_and_eia_utilities():
    # A many-to-many match: FERC 100 & 101 (PUDL 5, 6) and EIA 200 & 201 (PUDL 9, 10).
    existing = _map([_ferc(5, 100), _ferc(6, 101), _eia(9, 200), _eia(10, 201)])
    decisions = _decisions(
        [
            {
                "utility_id_ferc1": 100,
                "utility_ids_eia": "200;201",
                "outcome": "matched",
            },
            {"utility_id_ferc1": 101, "utility_ids_eia": "200", "outcome": "matched"},
        ]
    )

    updated, _, _ = promote(decisions, existing)

    # Everything collapses into the single smallest PUDL ID (5).
    assert (updated[PUDL] == 5).all()


def test_promote_preserves_unrelated_rows():
    existing = _map([_ferc(5, 100), _ferc(7, 101), _eia(9, 200), _eia(11, 201)])
    decisions = _decisions(
        [{"utility_id_ferc1": 100, "utility_ids_eia": "200", "outcome": "matched"}]
    )

    updated, _, _ = promote(decisions, existing)

    # FERC 101 (PUDL 7) and EIA 201 (PUDL 11) are untouched.
    assert updated.loc[updated[FERC] == 101, PUDL].iloc[0] == 7
    assert updated.loc[updated[EIA] == 201, PUDL].iloc[0] == 11


def test_promote_marks_many_to_many_components_in_notes():
    # FERC 100 & 101 both match EIA 200 & 201 -> one many-to-many component.
    existing = _map([_ferc(5, 100), _ferc(6, 101), _eia(9, 200), _eia(10, 201)])
    decisions = _decisions(
        [
            {
                "utility_id_ferc1": 100,
                "utility_ids_eia": "200;201",
                "outcome": "matched",
            },
            {"utility_id_ferc1": 101, "utility_ids_eia": "200", "outcome": "matched"},
        ]
    )

    updated, _, _ = promote(decisions, existing)

    assert (updated[PUDL] == 5).all()
    assert updated[NOTES].str.contains("many-to-many crosswalk match").all()


def test_promote_many_to_many_note_is_idempotent():
    existing = _map([_ferc(5, 100), _ferc(6, 101), _eia(9, 200), _eia(10, 201)])
    decisions = _decisions(
        [
            {
                "utility_id_ferc1": 100,
                "utility_ids_eia": "200;201",
                "outcome": "matched",
            },
            {"utility_id_ferc1": 101, "utility_ids_eia": "200", "outcome": "matched"},
        ]
    )

    once, _, _ = promote(decisions, existing)
    twice, _, _ = promote(decisions, once)

    tm.assert_frame_equal(once, twice)
    # The marker appears exactly once per note, even after re-promoting.
    assert once[NOTES].str.count("many-to-many crosswalk match").eq(1).all()


def test_promote_does_not_mark_one_to_many_components():
    # One FERC matched to two EIA utilities is one-to-many, not many-to-many.
    existing = _map([_ferc(5, 100), _eia(9, 200), _eia(9, 201)])
    decisions = _decisions(
        [{"utility_id_ferc1": 100, "utility_ids_eia": "200;201", "outcome": "matched"}]
    )

    updated, _, _ = promote(decisions, existing)

    assert (updated[NOTES] == "").all()


def test_promote_logs_many_to_many_warning(caplog):
    existing = _map([_ferc(5, 100), _ferc(6, 101), _eia(9, 200), _eia(10, 201)])
    decisions = _decisions(
        [
            {
                "utility_id_ferc1": 100,
                "utility_ids_eia": "200;201",
                "outcome": "matched",
            },
            {"utility_id_ferc1": 101, "utility_ids_eia": "200", "outcome": "matched"},
        ]
    )

    with caplog.at_level("WARNING"):
        promote(decisions, existing)

    assert "many-to-many crosswalk match" in caplog.text.lower()


def test_promote_returns_complex_components():
    existing = _map([_ferc(5, 100), _ferc(6, 101), _eia(9, 200), _eia(10, 201)])
    decisions = _decisions(
        [
            {
                "utility_id_ferc1": 100,
                "utility_ids_eia": "200;201",
                "outcome": "matched",
            },
            {"utility_id_ferc1": 101, "utility_ids_eia": "200", "outcome": "matched"},
        ]
    )

    _, _, complex_components = promote(decisions, existing)

    assert complex_components == {5: ([100, 101], [200, 201])}
