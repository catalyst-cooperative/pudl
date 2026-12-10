import pandas as pd
import pytest
from click.testing import CliRunner

from pudl.scripts import auto_match_utilities as amu


@pytest.mark.parametrize(
    "raw, expected_nonnull_count",
    [
        (
            [
                "ACME, Inc.",
                "  Acme inc ",
                "Acme, Incorporated",
                "",
                None,
            ],
            1,
        ),
        (
            [
                "The Quick-Brown_Fox (LLC)",
                "quick brown fox llc",
                "Quick-Brown Fox, L.L.C.",  # DEBUG ME!
                "",
            ],
            1,
        ),
    ],
    ids=["acme-variants", "quick-brown-variants"],
)
def test_clean_utility_name_variations_param(raw, expected_nonnull_count):
    """Multiple textual variants of the same company should clean to a single canonical form."""
    series = pd.Series(raw)
    cleaned = amu.clean_utility_name(series)

    non_null = cleaned.dropna().unique()
    # Expect the non-empty variants to collapse to a single canonical string
    assert len(non_null) == expected_nonnull_count
    # Canonical string should be stripped
    if len(non_null) > 0:
        assert non_null[0] == non_null[0].strip()
    # Ensure empty string and None become pd.NA somewhere in the result
    assert cleaned.iloc[len(raw) - 2 :].isna().any()


@pytest.mark.parametrize(
    "eia_rows, ferc_rows, false_matches, expected_names",
    [
        # case: 'acme' already matched (same pudl ID), 'globex' differs -> only globex returned
        (
            [
                {
                    "utility_id_eia": 10,
                    "utility_id_pudl": 1,
                    "cleaned_utility_name": "acme",
                },
                {
                    "utility_id_eia": 20,
                    "utility_id_pudl": 2,
                    "cleaned_utility_name": "globex",
                },
            ],
            [
                {
                    "utility_id_ferc1": 100,
                    "utility_id_pudl": 1,
                    "cleaned_utility_name": "acme",
                },
                {
                    "utility_id_ferc1": 200,
                    "utility_id_pudl": 3,
                    "cleaned_utility_name": "globex",
                },
            ],
            [
                {
                    "utility_id_eia": 999,
                    "utility_id_ferc1": 999,
                    "notes": "bad match!",
                }
            ],
            ["globex"],
        ),
        # case: globex matches but is labelled false match --> no matches
        (
            [
                {
                    "utility_id_eia": 20,
                    "utility_id_pudl": 2,
                    "cleaned_utility_name": "globex",
                },
            ],
            [
                {
                    "utility_id_ferc1": 200,
                    "utility_id_pudl": 3,
                    "cleaned_utility_name": "globex",
                },
            ],
            [
                {
                    "utility_id_eia": 20,
                    "utility_id_ferc1": 200,
                    "notes": "bad match!",
                }
            ],
            [],
        ),
        # case: one name present only in eia and one only in ferc -> no matches
        (
            [
                {
                    "utility_id_eia": 11,
                    "utility_id_pudl": 1,
                    "cleaned_utility_name": "solo_eia",
                },
            ],
            [
                {
                    "utility_id_ferc1": 222,
                    "utility_id_pudl": 2,
                    "cleaned_utility_name": "solo_ferc",
                },
            ],
            [
                {
                    "utility_id_eia": 999,
                    "utility_id_ferc1": 999,
                    "notes": "bad match!",
                }
            ],
            [],
        ),
    ],
    ids=["test-existing-match", "test-false-match", "test-no-match"],
)
def test_match_utility_names_param(eia_rows, ferc_rows, false_matches, expected_names):
    """Test match_utility_names with multiple scenarios via parameterization."""
    eia = pd.DataFrame(eia_rows)
    ferc = pd.DataFrame(ferc_rows)
    false_matches = pd.DataFrame(false_matches)

    matches = amu.match_utility_names(
        eia_df=eia, ferc_df=ferc, false_matches=false_matches
    )

    returned_names = (
        sorted(matches.cleaned_utility_name.unique().tolist())
        if not matches.empty
        else []
    )
    assert returned_names == sorted(expected_names)


@pytest.mark.parametrize(
    "entity, overrides_rows, matches_rows, remaining_expected_ids",
    [
        # Drop unmatched ferc (entity='ferc1')
        (
            "ferc1",
            [
                {"utility_id_ferc1": 100, "utility_id_eia": 10, "utility_id_pudl": 1},
                {
                    "utility_id_ferc1": 200,
                    "utility_id_eia": pd.NA,
                    "utility_id_pudl": 3,
                },
                {"utility_id_ferc1": pd.NA, "utility_id_eia": 20, "utility_id_pudl": 4},
            ],
            [
                {
                    "utility_id_ferc1": 200,
                    "utility_id_eia": 20,
                    "utility_id_pudl_ferc1": 3,
                    "utility_id_pudl_eia": 4,
                    "cleaned_utility_name": "globex",
                }
            ],
            [
                100,
                pd.NA,
                pd.NA,
            ],  # remaining utility_id_ferc1 values (approx; check absence of 200)
        ),
        # Drop unmatched eia (entity='eia')
        (
            "eia",
            [
                {"utility_id_ferc1": 101, "utility_id_eia": 11, "utility_id_pudl": 5},
                {"utility_id_ferc1": pd.NA, "utility_id_eia": 22, "utility_id_pudl": 6},
                {
                    "utility_id_ferc1": 303,
                    "utility_id_eia": pd.NA,
                    "utility_id_pudl": 7,
                },
            ],
            [
                {
                    "utility_id_ferc1": 303,
                    "utility_id_eia": 22,
                    "utility_id_pudl_ferc1": 7,
                    "utility_id_pudl_eia": 6,
                    "cleaned_utility_name": "alpha",
                }
            ],
            [
                101,
                303,
                pd.NA,
            ],  # check that 22 was used to drop the unmatched eia row (22 should be gone)
        ),
    ],
    ids=["drop-ferc-unmatched", "drop-eia-unmatched"],
)
def test_drop_records_with_matches_param(
    entity, overrides_rows, matches_rows, remaining_expected_ids
):
    """Parametrized tests ensuring drop_records_with_matches drops only the intended rows."""
    overrides = pd.DataFrame(overrides_rows)
    matches = pd.DataFrame(matches_rows)

    override_matches = overrides[
        overrides.utility_id_eia.notnull() & overrides.utility_id_ferc1.notnull()
    ]
    override_unmatched = overrides[
        ~(overrides.utility_id_eia.notnull() & overrides.utility_id_ferc1.notnull())
    ]

    remaining = amu.drop_records_with_matches(
        entity=entity,
        matches_new=matches,
        existing_glue_df=overrides,
        matches_existing=override_matches,
        unmatched_existing=override_unmatched,
    )
    # Ensure that the id from the matches input that should be dropped is not present in the remaining df.
    if entity == "ferc1":
        # For the first case we expected 200 to be dropped
        assert 200 not in remaining.utility_id_ferc1.dropna().to_numpy()
    else:
        # For the second case we expected the row with EIA id 22 to be dropped; ensure 22 not in utility_id_eia
        assert 22 not in remaining.utility_id_eia.dropna().to_numpy()


@pytest.mark.parametrize(
    "sibling_ferc_id, sibling_eia_id",
    [(pd.NA, 20), (11, pd.NA)],
    ids=["eia-sibling", "ferc-sibling"],
)
def test_drop_records_with_matches_will_not_split_a_pudl_id(
    sibling_ferc_id, sibling_eia_id
):
    """A record can't be replaced if another utility shares its PUDL ID."""
    glue = pd.DataFrame(
        {
            "utility_id_ferc1": [10, sibling_ferc_id],
            "utility_id_eia": [pd.NA, sibling_eia_id],
            "utility_id_pudl": [1, 1],
        }
    )
    matches_new = pd.DataFrame([_match(10, 30, "acme", pudl_ferc1=1)])

    with pytest.raises(AssertionError, match="split up a PUDL utility ID"):
        amu.drop_records_with_matches(
            entity="ferc1",
            matches_new=matches_new,
            existing_glue_df=glue,
            matches_existing=glue.iloc[:0],
            unmatched_existing=glue,
        )


def _match(ferc_id, eia_id, name, pudl_ferc1=pd.NA, pudl_eia=pd.NA):
    return {
        "utility_id_ferc1": ferc_id,
        "utility_id_eia": eia_id,
        "utility_id_pudl_ferc1": pudl_ferc1,
        "utility_id_pudl_eia": pudl_eia,
        "cleaned_utility_name": name,
    }


def test_add_new_matches_allocates_pudl_ids():
    """Known utilities keep their PUDL ID; new names get the next unused ones (#5823)."""
    existing_glue_df = pd.DataFrame(
        [
            {"utility_id_ferc1": 100, "utility_id_eia": pd.NA, "utility_id_pudl": 1},
            {"utility_id_ferc1": pd.NA, "utility_id_eia": 200, "utility_id_pudl": 5},
        ]
    )
    matches_new = pd.DataFrame(
        [
            _match(100, 300, "alpha", pudl_ferc1=1),
            _match(400, 200, "beta", pudl_eia=5),
            _match(500, 600, "gamma"),
            _match(501, 601, "gamma"),
            _match(700, 800, "delta"),
        ]
    )

    updated = amu.add_new_matches_to_dataframe(matches_new, existing_glue_df)

    assert updated is not None
    added = updated[updated.notes.notna()]
    assert dict(zip(added.utility_id_ferc1, added.utility_id_pudl, strict=True)) == {
        100: 1,  # Known FERC ID keeps its PUDL ID.
        400: 5,  # Known EIA ID keeps its PUDL ID.
        700: 6,  # New IDs start after the maximum, with no gaps.
        500: 7,
        501: 7,  # Records with the same name share a new ID.
    }


@pytest.mark.parametrize(
    "overrides_rows, matches_rows",
    [
        # FERC and EIA present in overrides with different PUDL ids -> raise
        (
            [
                {
                    "utility_id_ferc1": 100,
                    "utility_id_eia": pd.NA,
                    "utility_id_pudl": 1,
                },
                {
                    "utility_id_ferc1": pd.NA,
                    "utility_id_eia": 200,
                    "utility_id_pudl": 2,
                },
            ],
            [
                {
                    "utility_id_ferc1": 100,
                    "utility_id_eia": 200,
                    "utility_id_pudl_ferc1": 1,
                    "utility_id_pudl_eia": 2,
                    "cleaned_utility_name": "complicated inc",
                }
            ],
        ),
        # Swapped roles: still should raise
        (
            [
                {
                    "utility_id_ferc1": 500,
                    "utility_id_eia": pd.NA,
                    "utility_id_pudl": 7,
                },
                {
                    "utility_id_ferc1": pd.NA,
                    "utility_id_eia": 600,
                    "utility_id_pudl": 8,
                },
            ],
            [
                {
                    "utility_id_ferc1": 500,
                    "utility_id_eia": 600,
                    "utility_id_pudl_ferc1": 7,
                    "utility_id_pudl_eia": 8,
                    "cleaned_utility_name": "another complex",
                }
            ],
        ),
    ],
    ids=["complex-match-1", "complex-match-2"],
)
def test_add_new_matches_raises_on_complex_match_param(overrides_rows, matches_rows):
    """Parametrized cases where the match is complex and should raise a ValueError."""
    existing_glue_df = pd.DataFrame(overrides_rows)
    matches_new = pd.DataFrame(matches_rows)

    with pytest.raises(ValueError):
        amu.add_new_matches_to_dataframe(
            matches_new=matches_new, existing_glue_df=existing_glue_df
        )


@pytest.mark.parametrize(
    "ferc_name, expect_write",
    [("Acme Power", True), ("Something Else", False)],
    ids=["new-match-is-written", "no-match-writes-nothing"],
)
def test_main_writes_updated_matches_only_when_there_are_new_matches(
    mocker, ferc_name, expect_write
):
    """The script writes the updated glue only if it found new matches."""
    eia_df = pd.DataFrame(
        {
            "utility_id_eia": [20],
            "utility_id_pudl": [5],
            "utility_name_eia": ["Acme Power"],
        }
    )
    ferc_df = pd.DataFrame(
        {
            "utility_id_ferc1": [10],
            "utility_id_pudl": [4],
            "utility_name_ferc1": [ferc_name],
        }
    )
    mocker.patch.object(amu, "get_parquet_table", side_effect=[eia_df, ferc_df])
    mocker.patch.object(
        amu,
        "get_existing_glue_df",
        return_value=pd.DataFrame(
            [{"utility_id_ferc1": 1, "utility_id_eia": 2, "utility_id_pudl": 3}]
        ),
    )
    mocker.patch.object(
        amu,
        "get_false_matches",
        return_value=pd.DataFrame(
            {
                "utility_id_ferc1": pd.Series(dtype="int64"),
                "utility_id_eia": pd.Series(dtype="int64"),
            }
        ),
    )
    write = mocker.patch.object(amu, "write_updated_matches")

    result = CliRunner().invoke(amu.main, [])

    assert result.exit_code == 0, result.output
    assert write.called == expect_write
