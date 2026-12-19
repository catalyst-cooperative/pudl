"""Tests for Glue functions."""

from io import StringIO
from typing import Any

import pandas as pd
import pytest

import pudl.dagster.assets.core.glue as glue_assets

_UNSET = object()


def _crosswalk_row(
    plant_id_eia: int,
    emissions_unit_id_epa: str,
    generator_id: str,
    boiler_id: str | None = _UNSET,  # type: ignore[assignment]
    report_year: int = 2000,
    valid_until_year: int = 2030,
) -> dict:
    """Build one crosswalk row, mirroring ``_core_epa__assn_eia_epacamd_unique``.

    In every test scenario ``plant_id_epa`` equals ``plant_id_eia`` and
    ``generator_id_epa`` equals ``generator_id``, and ``boiler_id`` usually just
    equals ``emissions_unit_id_epa`` -- so those are filled in automatically unless
    a test needs something different (e.g. a null ``boiler_id``). ``report_year``/
    ``valid_until_year`` default to a wide-open single segment, the right default
    for any test not specifically exercising multi-segment behavior (#5777).
    """
    return {
        "plant_id_epa": plant_id_eia,
        "emissions_unit_id_epa": emissions_unit_id_epa,
        "generator_id_epa": generator_id,
        "plant_id_eia": plant_id_eia,
        "boiler_id": emissions_unit_id_epa if boiler_id is _UNSET else boiler_id,
        "generator_id": generator_id,
        "report_year": report_year,
        "valid_until_year": valid_until_year,
    }


def _make_subplant_ids(
    crosswalk_rows: list[dict],
    generator_rows: list[dict],
    emissions_unit_rows: list[dict],
    bga_rows: list[dict],
) -> pd.DataFrame:
    """Run core_epa__assn_eia_epacamd_subplant_ids on hand-built minimal inputs.

    Each argument is a list of row dicts for one of the four input tables, using
    only the columns that function actually reads:

    * crosswalk_rows: plant_id_epa, emissions_unit_id_epa, generator_id_epa,
      plant_id_eia, boiler_id, generator_id (mirrors ``_core_epa__assn_eia_epacamd_unique``)
    * generator_rows: plant_id_eia, generator_id (mirrors ``core_eia860__scd_generators``)
    * emissions_unit_rows: plant_id_eia, emissions_unit_id_epa (mirrors
      ``_core_epacems__emissions_unit_ids``)
    * bga_rows: plant_id_eia, generator_id, unit_id_pudl (mirrors
      ``core_eia860__assn_boiler_generator``)
    """
    crosswalk_columns = [
        "plant_id_epa",
        "emissions_unit_id_epa",
        "generator_id_epa",
        "plant_id_eia",
        "boiler_id",
        "generator_id",
        "report_year",
        "valid_until_year",
    ]
    # dg.asset-decorated functions type-check as returning `object`, not their
    # declared return type, when called directly.
    return glue_assets.core_epa__assn_eia_epacamd_subplant_ids(  # type: ignore[bad-return]
        _core_epa__assn_eia_epacamd_unique=pd.DataFrame(
            crosswalk_rows, columns=crosswalk_columns
        ),
        core_eia860__scd_generators=pd.DataFrame(
            generator_rows, columns=["plant_id_eia", "generator_id"]
        ),
        _core_epacems__emissions_unit_ids=pd.DataFrame(
            emissions_unit_rows, columns=["plant_id_eia", "emissions_unit_id_epa"]
        ),
        core_eia860__assn_boiler_generator=pd.DataFrame(
            bga_rows, columns=["plant_id_eia", "generator_id", "unit_id_pudl"]
        ),
    )


def _rows_mask(actual: pd.DataFrame, row: dict, id_cols: list[str]) -> pd.Series:
    mask = pd.Series(True, index=actual.index)
    for col in id_cols:
        mask &= actual[col] == row[col]
    return mask


def _assert_present_with_subplant_id(
    actual: pd.DataFrame, rows: list[dict], id_cols: list[str], entity_label: str
) -> None:
    """Assert every row's (id_cols) combination appears at least once, non-null."""
    for row in rows:
        matches = actual[_rows_mask(actual, row, id_cols)]
        assert not matches.empty, (
            f"{entity_label} {row} is missing from the subplant ID table entirely."
        )
        assert matches.subplant_id.notna().all(), (
            f"{entity_label} {row} appears with a null subplant_id: \n{matches}"
        )


def _assert_single_subplant_id_per_row(
    actual: pd.DataFrame, rows: list[dict], id_cols: list[str], entity_label: str
) -> None:
    """Assert every row's (id_cols) combination maps to exactly one subplant_id."""
    for row in rows:
        matches = actual[_rows_mask(actual, row, id_cols)]
        subplant_ids = matches.subplant_id.to_numpy()
        assert (subplant_ids == subplant_ids[0]).all(), (
            f"{entity_label} {row} maps to more than one subplant_id: \n{matches}"
        )


def _subplant_id_for(actual: pd.DataFrame, plant_id_eia: int, **id_filter: Any) -> int:
    """Look up the subplant_id for a single (plant_id_eia, id_col=id_value) row.

    ``id_filter`` must contain exactly one keyword, naming the id column to filter
    on (e.g. ``generator_id="G1"`` or ``emissions_unit_id_epa="U1"``).
    """
    [(id_col, id_value)] = id_filter.items()
    matches = actual[
        (actual.plant_id_eia == plant_id_eia) & (actual[id_col] == id_value)
    ]
    return matches.subplant_id.iloc[0]


def test_every_eia_generator_appears_with_a_subplant_id():
    """Every (plant_id_eia, generator_id) known to EIA-860 should get a subplant_id.

    This covers generators that never show up in the EPA crosswalk or CEMS at all
    (e.g. renewables that don't report to CEMS, or generators the crosswalk simply
    missed), which are only introduced into the pipeline via the outer merge in
    ``augment_crosswalk_with_generators_eia860``.
    """
    generator_rows = [
        {"plant_id_eia": 1392, "generator_id": "1A"},
        {"plant_id_eia": 1392, "generator_id": "2A"},
        # This generator never appears in the crosswalk, CEMS, or BGA inputs at all.
        {"plant_id_eia": 1392, "generator_id": "SOLAR1"},
    ]
    crosswalk_rows = [
        _crosswalk_row(1392, "1A", "1A"),
        _crosswalk_row(1392, "2A", "2A"),
    ]
    emissions_unit_rows = [
        {"plant_id_eia": 1392, "emissions_unit_id_epa": "1A"},
        {"plant_id_eia": 1392, "emissions_unit_id_epa": "2A"},
    ]
    bga_rows = [
        {"plant_id_eia": 1392, "generator_id": "1A", "unit_id_pudl": 1},
        {"plant_id_eia": 1392, "generator_id": "2A", "unit_id_pudl": 1},
    ]

    actual = _make_subplant_ids(
        crosswalk_rows, generator_rows, emissions_unit_rows, bga_rows
    )

    _assert_present_with_subplant_id(
        actual, generator_rows, ["plant_id_eia", "generator_id"], "Generator"
    )


def test_every_eia_generator_gets_exactly_one_subplant_id():
    """Every (plant_id_eia, generator_id) should map to exactly one subplant_id.

    A generator that reports emissions through more than one EPA CAMD unit (e.g. it
    feeds two separate smokestacks) appears on more than one row of the subplant ID
    table -- one per emissions_unit_id_epa it's matched to. Those rows must all agree
    on subplant_id, since it's the same physical generator.
    """
    generator_rows = [
        {"plant_id_eia": 5000, "generator_id": "G1"},
        {"plant_id_eia": 5000, "generator_id": "G2"},
    ]
    crosswalk_rows = [
        # G1 reports through two different EPA units.
        _crosswalk_row(5000, "U1", "G1"),
        _crosswalk_row(5000, "U2", "G1"),
        _crosswalk_row(5000, "U3", "G2"),
    ]
    emissions_unit_rows = [
        {"plant_id_eia": 5000, "emissions_unit_id_epa": "U1"},
        {"plant_id_eia": 5000, "emissions_unit_id_epa": "U2"},
        {"plant_id_eia": 5000, "emissions_unit_id_epa": "U3"},
    ]
    bga_rows = [
        {"plant_id_eia": 5000, "generator_id": "G1", "unit_id_pudl": 1},
        {"plant_id_eia": 5000, "generator_id": "G2", "unit_id_pudl": 2},
    ]

    actual = _make_subplant_ids(
        crosswalk_rows, generator_rows, emissions_unit_rows, bga_rows
    )

    _assert_single_subplant_id_per_row(
        actual, generator_rows, ["plant_id_eia", "generator_id"], "Generator"
    )


def test_every_epa_emissions_unit_appears_with_a_subplant_id():
    """Every (plant_id_eia, emissions_unit_id_epa) known to CEMS should get a subplant_id.

    EPA's crosswalk is known to be incomplete: the docs for
    core_epa__assn_eia_epacamd_subplant_ids note that ~2% of EPA CAMD records never
    get matched to an EIA generator. Those unmatched units still report to CEMS and
    still need a subplant_id, and are only introduced into the pipeline via the outer
    merge in augment_crosswalk_with_epacamd_ids.
    """
    emissions_unit_rows = [
        {"plant_id_eia": 6000, "emissions_unit_id_epa": "U1"},
        # This EPA unit never matches any EIA generator in the crosswalk.
        {"plant_id_eia": 6000, "emissions_unit_id_epa": "U_ORPHAN"},
    ]
    crosswalk_rows = [
        _crosswalk_row(6000, "U1", "G1"),
    ]
    generator_rows = [
        {"plant_id_eia": 6000, "generator_id": "G1"},
    ]
    bga_rows = [
        {"plant_id_eia": 6000, "generator_id": "G1", "unit_id_pudl": 1},
    ]

    actual = _make_subplant_ids(
        crosswalk_rows, generator_rows, emissions_unit_rows, bga_rows
    )

    _assert_present_with_subplant_id(
        actual,
        emissions_unit_rows,
        ["plant_id_eia", "emissions_unit_id_epa"],
        "EPA unit",
    )


def test_every_epa_emissions_unit_gets_exactly_one_subplant_id():
    """Every (plant_id_eia, emissions_unit_id_epa) should map to exactly one subplant_id.

    An EPA unit that feeds more than one EIA generator (e.g. a single smokestack shared
    by two combustion turbines) appears on more than one row of the subplant ID table --
    one per generator_id it's matched to. Those rows must all agree on subplant_id,
    since it's the same physical EPA unit.
    """
    emissions_unit_rows = [
        {"plant_id_eia": 7000, "emissions_unit_id_epa": "U1"},
        {"plant_id_eia": 7000, "emissions_unit_id_epa": "U2"},
    ]
    crosswalk_rows = [
        # U1 feeds two different generators.
        _crosswalk_row(7000, "U1", "G1"),
        _crosswalk_row(7000, "U1", "G2"),
        _crosswalk_row(7000, "U2", "G3"),
    ]
    generator_rows = [
        {"plant_id_eia": 7000, "generator_id": "G1"},
        {"plant_id_eia": 7000, "generator_id": "G2"},
        {"plant_id_eia": 7000, "generator_id": "G3"},
    ]
    bga_rows = [
        {"plant_id_eia": 7000, "generator_id": "G1", "unit_id_pudl": 1},
        {"plant_id_eia": 7000, "generator_id": "G2", "unit_id_pudl": 1},
        {"plant_id_eia": 7000, "generator_id": "G3", "unit_id_pudl": 2},
    ]

    actual = _make_subplant_ids(
        crosswalk_rows, generator_rows, emissions_unit_rows, bga_rows
    )

    _assert_single_subplant_id_per_row(
        actual,
        emissions_unit_rows,
        ["plant_id_eia", "emissions_unit_id_epa"],
        "EPA unit",
    )


def test_subplant_id_is_never_null():
    """No row of the subplant ID table should ever have a null subplant_id.

    This is a stronger, whole-table version of the completeness checks above: rather
    than checking that specific known entities show up with a subplant_id, it checks
    that *no* row -- across a mix of the edge cases those tests exercise individually
    (an EIA-only generator, an EPA-only unit, multiple plants) -- is missing one.
    """
    generator_rows = [
        {"plant_id_eia": 1392, "generator_id": "1A"},
        # This generator never appears in the crosswalk, CEMS, or BGA inputs at all.
        {"plant_id_eia": 1392, "generator_id": "SOLAR1"},
        {"plant_id_eia": 8000, "generator_id": "G1"},
    ]
    crosswalk_rows = [
        _crosswalk_row(1392, "1A", "1A"),
        _crosswalk_row(8000, "U1", "G1"),
    ]
    emissions_unit_rows = [
        {"plant_id_eia": 1392, "emissions_unit_id_epa": "1A"},
        {"plant_id_eia": 8000, "emissions_unit_id_epa": "U1"},
        # This EPA unit never matches any EIA generator in the crosswalk.
        {"plant_id_eia": 8000, "emissions_unit_id_epa": "U_ORPHAN"},
    ]
    bga_rows = [
        {"plant_id_eia": 1392, "generator_id": "1A", "unit_id_pudl": 1},
        {"plant_id_eia": 8000, "generator_id": "G1", "unit_id_pudl": 1},
    ]

    actual = _make_subplant_ids(
        crosswalk_rows, generator_rows, emissions_unit_rows, bga_rows
    )

    assert actual.subplant_id.notna().all(), (
        f"Found rows with a null subplant_id: \n{actual[actual.subplant_id.isna()]}"
    )


def test_unmatched_epa_units_are_not_spuriously_merged():
    """Unrelated unmatched EPA units shouldn't get merged into the same subplant.

    EPA units that never match an EIA generator have no generator_id at all, so
    _prep_for_networkx keys their generator_node with a synthetic, per-row-unique
    value (see its docstring) rather than one derived from the missing generator_id.
    Two such units with no other connection to each other must still land in
    different subplants.
    """
    generator_rows = [
        {"plant_id_eia": 9000, "generator_id": "G1"},
    ]
    crosswalk_rows = [
        _crosswalk_row(9000, "U1", "G1"),
    ]
    emissions_unit_rows = [
        {"plant_id_eia": 9000, "emissions_unit_id_epa": "U1"},
        # Neither of these ever matches a generator, and they have no connection to
        # each other or to U1.
        {"plant_id_eia": 9000, "emissions_unit_id_epa": "U_ORPHAN1"},
        {"plant_id_eia": 9000, "emissions_unit_id_epa": "U_ORPHAN2"},
    ]
    bga_rows = [
        {"plant_id_eia": 9000, "generator_id": "G1", "unit_id_pudl": 1},
    ]

    actual = _make_subplant_ids(
        crosswalk_rows, generator_rows, emissions_unit_rows, bga_rows
    )

    assert _subplant_id_for(
        actual, 9000, emissions_unit_id_epa="U_ORPHAN1"
    ) != _subplant_id_for(actual, 9000, emissions_unit_id_epa="U_ORPHAN2"), (
        "Two unrelated unmatched EPA units were merged into the same subplant: "
        f"\n{actual}"
    )


def test_shared_unit_id_pudl_reconciliation_handles_multiple_groups():
    """Every generator sharing a unit_id_pudl should end up in the same subplant_id.

    _subplant_ids_from_prepped_crosswalk folds EIA-860's boiler-generator association
    (BGA) unit_id_pudl values into the same graph as the EPA crosswalk, so generators
    that share a unit_id_pudl land in the same subplant even though the EPA crosswalk
    doesn't connect them directly.

    This plant has two independent pairs of subplants that each need to be merged
    because they share a unit_id_pudl (10 for one pair, 20 for the other), plus one
    generator in each original subplant with no BGA match at all (unit_id_pudl is
    null), to confirm that the two independent merges don't interfere with each other.
    """
    generator_rows = [
        {"plant_id_eia": 4002, "generator_id": g}
        for g in ["Aa1", "Aa2", "Ab1", "Ac1", "Ac2", "Ad1"]
    ]
    crosswalk_rows = [
        # Combustor Ca feeds both Aa1 (unit_id_pudl=10) and Aa2 (no BGA match).
        _crosswalk_row(4002, "Ca", "Aa1"),
        _crosswalk_row(4002, "Ca", "Aa2"),
        # Combustor Cb feeds only Ab1 (unit_id_pudl=10, same unit as Aa1 above).
        _crosswalk_row(4002, "Cb", "Ab1"),
        # Combustor Cc feeds both Ac1 (unit_id_pudl=20) and Ac2 (no BGA match).
        _crosswalk_row(4002, "Cc", "Ac1"),
        _crosswalk_row(4002, "Cc", "Ac2"),
        # Combustor Cd feeds only Ad1 (unit_id_pudl=20, same unit as Ac1 above).
        _crosswalk_row(4002, "Cd", "Ad1"),
    ]
    emissions_unit_rows = [
        {"plant_id_eia": 4002, "emissions_unit_id_epa": u}
        for u in ["Ca", "Cb", "Cc", "Cd"]
    ]
    bga_rows = [
        {"plant_id_eia": 4002, "generator_id": "Aa1", "unit_id_pudl": 10},
        {"plant_id_eia": 4002, "generator_id": "Ab1", "unit_id_pudl": 10},
        {"plant_id_eia": 4002, "generator_id": "Ac1", "unit_id_pudl": 20},
        {"plant_id_eia": 4002, "generator_id": "Ad1", "unit_id_pudl": 20},
    ]

    actual = _make_subplant_ids(
        crosswalk_rows, generator_rows, emissions_unit_rows, bga_rows
    )

    assert _subplant_id_for(actual, 4002, generator_id="Ac1") == _subplant_id_for(
        actual, 4002, generator_id="Ad1"
    ), (
        "Ac1 and Ad1 share unit_id_pudl=20 but landed in different subplants: "
        f"\n{actual}"
    )
    assert _subplant_id_for(actual, 4002, generator_id="Ac1") != _subplant_id_for(
        actual, 4002, generator_id="Aa1"
    ), (
        "Ac1 (unit_id_pudl=20) was incorrectly merged into the unrelated "
        f"unit_id_pudl=10 group: \n{actual}"
    )


@pytest.mark.parametrize(
    "target_group_has_orphan,moving_group_has_orphan",
    [
        pytest.param(False, False, id="neither_group_has_an_orphan"),
        pytest.param(True, False, id="target_group_has_an_orphan"),
        pytest.param(False, True, id="moving_group_has_an_orphan"),
        pytest.param(True, True, id="both_groups_have_an_orphan"),
    ],
)
def test_unit_id_pudl_reconciliation_moves_orphaned_siblings_too(
    target_group_has_orphan: bool, moving_group_has_orphan: bool
):
    """A generator with no BGA match must move with its combustor's other generator.

    Whenever EIA-860's boiler-generator association (BGA) table says two generators
    share a ``unit_id_pudl``, _subplant_ids_from_prepped_crosswalk merges their two
    subplants into one, even though the EPA crosswalk didn't connect them directly.
    One of the two groups keeps its original ``subplant_id`` (the "target"); the other
    is remapped onto it (the "mover").

    Each group here has one generator with a real BGA match (``unit_id_pudl`` is not
    null) -- these are the two whose shared ``unit_id_pudl`` triggers the merge -- and
    optionally a second generator sharing the *same EPA combustor* as the first, but
    with no BGA match of its own (``unit_id_pudl`` is null, an "orphan"). Because the
    crosswalk graph already groups the orphan with its BGA-matched sibling via their
    shared combustor, both must land in the same final ``subplant_id`` as everything
    else in the merge, regardless of which group is the target and which is the
    mover, and regardless of whether an orphan is present in neither, either, or both
    groups.

    This is exhaustive over the two dimensions that could plausibly leave an orphan
    behind: which group it's in (target vs. mover), and whether it's present at all.
    """
    plant_id_eia = 5001
    generator_rows = [{"plant_id_eia": plant_id_eia, "generator_id": "A1"}]
    crosswalk_rows = [
        _crosswalk_row(plant_id_eia, "CA", "A1"),
        _crosswalk_row(plant_id_eia, "CB", "B1"),
    ]
    emissions_unit_rows = [
        {"plant_id_eia": plant_id_eia, "emissions_unit_id_epa": "CA"},
        {"plant_id_eia": plant_id_eia, "emissions_unit_id_epa": "CB"},
    ]
    bga_rows = [
        {"plant_id_eia": plant_id_eia, "generator_id": "A1", "unit_id_pudl": 99},
        {"plant_id_eia": plant_id_eia, "generator_id": "B1", "unit_id_pudl": 99},
    ]
    generator_ids = ["A1", "B1"]

    if target_group_has_orphan:
        generator_rows.append({"plant_id_eia": plant_id_eia, "generator_id": "A2"})
        crosswalk_rows.append(_crosswalk_row(plant_id_eia, "CA", "A2"))
        generator_ids.append("A2")

    if moving_group_has_orphan:
        generator_rows.append({"plant_id_eia": plant_id_eia, "generator_id": "B2"})
        crosswalk_rows.append(_crosswalk_row(plant_id_eia, "CB", "B2"))
        generator_ids.append("B2")

    actual = _make_subplant_ids(
        crosswalk_rows, generator_rows, emissions_unit_rows, bga_rows
    )

    subplant_ids = {
        generator_id: actual.loc[
            (actual.plant_id_eia == plant_id_eia)
            & (actual.generator_id == generator_id),
            "subplant_id",
        ].iloc[0]
        for generator_id in generator_ids
    }
    assert len(set(subplant_ids.values())) == 1, (
        "All generators connected (directly or via a shared unit_id_pudl) should "
        f"land in one subplant_id, but got {subplant_ids}: \n{actual}"
    )


def test_merged_groups_orphans_join_the_merged_group_not_each_other():
    """Orphans from two different merging groups must not form their own subplant.

    This is a second, distinct test for the same scenario shape (structured on
    plant_id_eia 2708) as test_unit_id_pudl_reconciliation_moves_orphaned_siblings_too
    above, exercising two independent merging groups within a single plant rather than
    just one.

    Two independent pairs of combustors each feed one BGA-matched generator
    (unit_id_pudl=1, shared, triggering a merge) and one orphan (no BGA match) that
    shares a combustor with the matched generator. Two more unrelated, unmerged
    generators (unit_id_pudl 2 and 3) are also present, to confirm they aren't swept
    into the merge.

    The invariant: once the crosswalk graph has connected an orphan to a matched
    generator via a shared combustor, and that matched generator is merged into a
    different subplant_id via unit_id_pudl, the orphan must move into that same merged
    subplant_id too -- not get stranded with the *other* group's orphan in a subplant
    of their own.
    """
    plant_id_eia = 2708
    generator_ids = ["1", "1A", "1B", "2", "2A", "2B", "5", "6"]
    generator_rows = [
        {"plant_id_eia": plant_id_eia, "generator_id": g} for g in generator_ids
    ]
    crosswalk_rows = [
        # Combustor "1A" feeds both "1" (unit_id_pudl=1) and orphan "1A".
        _crosswalk_row(plant_id_eia, "1A", "1", boiler_id=None),
        _crosswalk_row(plant_id_eia, "1A", "1A", boiler_id=None),
        # Combustor "1B" feeds both "1" and orphan "1B".
        _crosswalk_row(plant_id_eia, "1B", "1", boiler_id=None),
        _crosswalk_row(plant_id_eia, "1B", "1B", boiler_id=None),
        # Combustor "2A" feeds both "2" (unit_id_pudl=1, same as "1" -- triggers the
        # merge) and orphan "2A".
        _crosswalk_row(plant_id_eia, "2A", "2", boiler_id=None),
        _crosswalk_row(plant_id_eia, "2A", "2A", boiler_id=None),
        # Combustor "2B" feeds both "2" and orphan "2B".
        _crosswalk_row(plant_id_eia, "2B", "2", boiler_id=None),
        _crosswalk_row(plant_id_eia, "2B", "2B", boiler_id=None),
        # Two unrelated, unmerged single-generator subplants -- present in the real
        # plant, and load-bearing for reproducing the bug (they change what
        # unit_id_pudl_connected.max() evaluates to).
        _crosswalk_row(plant_id_eia, "5", "5"),
        _crosswalk_row(plant_id_eia, "6", "6"),
    ]
    emissions_unit_rows = [
        {"plant_id_eia": plant_id_eia, "emissions_unit_id_epa": u}
        for u in ["1A", "1B", "2A", "2B", "5", "6"]
    ]
    bga_rows = [
        {"plant_id_eia": plant_id_eia, "generator_id": "1", "unit_id_pudl": 1},
        {"plant_id_eia": plant_id_eia, "generator_id": "2", "unit_id_pudl": 1},
        {"plant_id_eia": plant_id_eia, "generator_id": "5", "unit_id_pudl": 2},
        {"plant_id_eia": plant_id_eia, "generator_id": "6", "unit_id_pudl": 3},
    ]

    actual = _make_subplant_ids(
        crosswalk_rows, generator_rows, emissions_unit_rows, bga_rows
    )

    merged_group = {
        g: _subplant_id_for(actual, plant_id_eia, generator_id=g)
        for g in ["1", "1A", "1B", "2", "2A", "2B"]
    }
    assert len(set(merged_group.values())) == 1, (
        "generators 1/1A/1B/2/2A/2B are all connected -- directly by a shared "
        f"combustor, or transitively via unit_id_pudl=1 -- but landed in more than "
        f"one subplant_id: {merged_group}: \n{actual}"
    )
    assert (
        _subplant_id_for(actual, plant_id_eia, generator_id="5")
        not in merged_group.values()
    ), (
        f"generator 5 (unrelated, unit_id_pudl=2) was incorrectly merged into the "
        f"1/2 group: \n{actual}"
    )
    assert (
        _subplant_id_for(actual, plant_id_eia, generator_id="6")
        not in merged_group.values()
    ), (
        f"generator 6 (unrelated, unit_id_pudl=3) was incorrectly merged into the "
        f"1/2 group: \n{actual}"
    )


def test_subplant_id_table_preserves_row_count():
    """The subplant ID table should have one row per crosswalk association.

    core_epa__assn_eia_epacamd_subplant_ids shouldn't silently gain or lose rows
    relative to the augmented crosswalk that feeds make_subplant_ids -- every
    (EPA unit, EIA generator) association from the input should show up exactly once
    in the output, with none dropped and none duplicated.
    """
    generator_rows = [
        {"plant_id_eia": 6500, "generator_id": "G1"},
        {"plant_id_eia": 6500, "generator_id": "G2"},
    ]
    crosswalk_rows = [
        _crosswalk_row(6500, "U1", "G1"),
        _crosswalk_row(6500, "U2", "G2"),
    ]
    emissions_unit_rows = [
        {"plant_id_eia": 6500, "emissions_unit_id_epa": "U1"},
        {"plant_id_eia": 6500, "emissions_unit_id_epa": "U2"},
    ]
    bga_rows = [
        {"plant_id_eia": 6500, "generator_id": "G1", "unit_id_pudl": 1},
        {"plant_id_eia": 6500, "generator_id": "G2", "unit_id_pudl": 2},
    ]

    actual = _make_subplant_ids(
        crosswalk_rows, generator_rows, emissions_unit_rows, bga_rows
    )

    assert len(actual) == len(crosswalk_rows), (
        f"Expected {len(crosswalk_rows)} rows (one per crosswalk association), got "
        f"{len(actual)}: \n{actual}"
    )


def test_subplant_id_is_stable_across_time_segments():
    """A unit with multiple time segments gets the same subplant_id in each.

    Mirrors the real plant 1571/65285 round trip (#5777): an EPA unit that moved to
    a different plant_id_eia and back should keep the same subplant_id for both of
    its segments at the original plant, since subplant_id is a structural property
    (which generators/units are connected) rather than a time-varying one --
    make_subplant_ids computes it once per structural edge and re-attaches it to
    every segment sharing that edge, rather than per-segment.
    """
    crosswalk_columns = [
        "plant_id_epa",
        "emissions_unit_id_epa",
        "generator_id_epa",
        "plant_id_eia",
        "boiler_id",
        "generator_id",
        "report_year",
        "valid_until_year",
    ]
    crosswalk_rows = [
        dict(
            zip(
                crosswalk_columns,
                (9000, "U1", "U1", 9000, "U1", "G1", 2000, 2021),
                strict=True,
            )
        ),
        dict(
            zip(
                crosswalk_columns,
                (9000, "U1", "U1", 9001, "U1", "G1", 2021, 2023),
                strict=True,
            )
        ),
        dict(
            zip(
                crosswalk_columns,
                (9000, "U1", "U1", 9000, "U1", "G1", 2023, 2030),
                strict=True,
            )
        ),
    ]
    generator_rows = [
        {"plant_id_eia": 9000, "generator_id": "G1"},
        {"plant_id_eia": 9001, "generator_id": "G1"},
    ]
    emissions_unit_rows = [
        {"plant_id_eia": 9000, "emissions_unit_id_epa": "U1"},
        {"plant_id_eia": 9001, "emissions_unit_id_epa": "U1"},
    ]
    bga_rows = [
        {"plant_id_eia": 9000, "generator_id": "G1", "unit_id_pudl": 1},
        {"plant_id_eia": 9001, "generator_id": "G1", "unit_id_pudl": 1},
    ]

    actual = _make_subplant_ids(
        crosswalk_rows, generator_rows, emissions_unit_rows, bga_rows
    )

    assert len(actual) == len(crosswalk_rows), (
        f"Expected one output row per input segment, got {len(actual)}: \n{actual}"
    )
    segments_at_9000 = actual[actual.plant_id_eia == 9000]
    assert len(segments_at_9000) == 2, (
        f"Expected both pre- and post-round-trip segments at plant 9000: \n{actual}"
    )
    subplant_ids = segments_at_9000.subplant_id.to_numpy()
    assert (subplant_ids == subplant_ids[0]).all(), (
        f"Expected the same subplant_id for both time segments at plant 9000: "
        f"\n{actual}"
    )


def test_duplicate_crosswalk_edges_raise_instead_of_silently_dropping_rows():
    """A duplicated (EPA unit, EIA generator) edge should raise, not vanish.

    make_subplant_ids builds a networkx graph with one edge per crosswalk row. A
    plain nx.Graph silently collapses duplicate edges between the same pair of nodes,
    keeping only the last one's attributes -- so a duplicated (combustor_node,
    generator_node) pair would otherwise make a row disappear with no warning.

    make_subplant_ids itself already deduplicates its input before this can happen in
    normal use (see test_subplant_id_table_preserves_row_count above and
    make_subplant_ids's docstring), so this exercises the lower-level function
    directly to confirm its own row-count guarantee holds independent of that
    caller-side protection.
    """
    prepped = pd.DataFrame(
        {
            "plant_id_eia": [6501, 6501],
            "emissions_unit_id_epa": ["U1", "U1"],
            "generator_id": ["G1", "G1"],
            "combustor_node": [("combustor", 6501, "U1"), ("combustor", 6501, "U1")],
            "generator_node": [("generator", 6501, "G1"), ("generator", 6501, "G1")],
        }
    )

    with pytest.raises(AssertionError, match="row"):
        glue_assets._subplant_ids_from_prepped_crosswalk(prepped)


def test_subplant_id_is_one_indexed_and_contiguous_per_plant():
    """subplant_id should start at 1 and have no gaps within each plant_id_eia.

    subplant_id is only meaningful in combination with plant_id_eia, so each plant's
    subplant_ids should independently form a contiguous 1..n sequence -- not just be
    non-negative, and not share a single contiguous sequence across plants.
    """
    generator_rows = [
        {"plant_id_eia": 8100, "generator_id": g} for g in ["G1", "G2", "G3"]
    ]
    # Three mutually disconnected generators/EPA units at the same plant, so they
    # should land in three distinct subplants.
    crosswalk_rows = [_crosswalk_row(8100, f"U{i}", f"G{i}") for i in (1, 2, 3)]
    emissions_unit_rows = [
        {"plant_id_eia": 8100, "emissions_unit_id_epa": f"U{i}"} for i in (1, 2, 3)
    ]
    bga_rows = [
        {"plant_id_eia": 8100, "generator_id": f"G{i}", "unit_id_pudl": i}
        for i in (1, 2, 3)
    ]

    actual = _make_subplant_ids(
        crosswalk_rows, generator_rows, emissions_unit_rows, bga_rows
    )

    subplant_ids = sorted(actual[actual.plant_id_eia == 8100].subplant_id.unique())
    assert subplant_ids == [1, 2, 3], (
        f"Expected subplant_id 1..3 with no gaps, got {subplant_ids}: \n{actual}"
    )


class _FakeLogger:
    """Minimal stand-in for a dagster ``context.log``, recording calls for assertions."""

    def __init__(self):
        self.infos: list[str] = []
        self.warnings: list[str] = []

    def info(self, msg: str) -> None:
        self.infos.append(msg)

    def warning(self, msg: str) -> None:
        self.warnings.append(msg)


class _FakeContext:
    """Minimal stand-in for a dagster asset's ``context``, enough for the functions
    under test, which only log and record output metadata."""

    def __init__(self):
        self.log = _FakeLogger()
        self.output_metadata: dict = {}

    def add_output_metadata(self, metadata: dict) -> None:
        self.output_metadata.update(metadata)


def _manual_override_row(
    plant_id_epa: int,
    emissions_unit_id_epa: str,
    plant_id_eia: int | None,
    generator_id: str | None,
    mapping_type: str = "correction",
    start_year: int | None = None,
    end_year: int | None = None,
    notes: str = "test row",
) -> dict:
    return {
        "plant_id_epa": plant_id_epa,
        "emissions_unit_id_epa": emissions_unit_id_epa,
        "plant_id_eia": plant_id_eia,
        "generator_id": generator_id,
        "start_year": start_year,
        "end_year": end_year,
        "mapping_type": mapping_type,
        "notes": notes,
    }


def _manual_overrides_df(rows: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(
        rows,
        columns=[
            "plant_id_epa",
            "emissions_unit_id_epa",
            "plant_id_eia",
            "generator_id",
            "start_year",
            "end_year",
            "mapping_type",
            "notes",
        ],
    ).astype({"start_year": "Int64", "end_year": "Int64"})


def test_manual_crosswalk_override_corrects_an_existing_row():
    """A "correction" row should overwrite the crosswalk's existing (wrong) mapping.

    Mirrors the real Tait plant case (#5776): plant_id_epa 55248's unit CT4 is wrongly
    left mapped to plant_id_eia 55248 instead of 2847.
    """
    crosswalk = pd.DataFrame(
        {
            "report_year": [2020],
            "plant_id_epa": [55248],
            "emissions_unit_id_epa": ["CT4"],
            "generator_id_epa": ["CT4"],
            "plant_id_eia": [55248],
            "boiler_id": [pd.NA],
            "generator_id": ["GT4"],
        }
    )
    manual = _manual_overrides_df(
        [_manual_override_row(55248, "CT4", 2847, "GT4", start_year=2019)]
    )

    actual = glue_assets.apply_manual_crosswalk_overrides(
        _FakeContext(), crosswalk, manual
    )

    assert len(actual) == 1, (
        f"Expected the one row to be corrected in place: \n{actual}"
    )
    assert actual.iloc[0]["plant_id_eia"] == 2847
    assert actual.iloc[0]["generator_id"] == "GT4"


def test_manual_crosswalk_override_adds_a_missing_row():
    """An "addition" row should add a new row for a unit the raw crosswalk lacks.

    Mirrors the "38 units with no row at all" case from #5776.
    """
    crosswalk = pd.DataFrame(
        {
            "report_year": [2020],
            "plant_id_epa": [1],
            "emissions_unit_id_epa": ["A"],
            "generator_id_epa": ["A"],
            "plant_id_eia": [1],
            "boiler_id": [pd.NA],
            "generator_id": ["A"],
        }
    )
    manual = _manual_overrides_df(
        [_manual_override_row(999, "U1", 999, "G1", mapping_type="addition")]
    )

    actual = glue_assets.apply_manual_crosswalk_overrides(
        _FakeContext(), crosswalk, manual
    )

    added = actual[actual["plant_id_epa"] == 999]
    assert len(added) == 1, f"Expected exactly one added row: \n{actual}"
    assert added.iloc[0]["plant_id_eia"] == 999
    assert added.iloc[0]["generator_id"] == "G1"
    # The pre-existing, unrelated row must survive untouched.
    assert len(actual[actual["plant_id_epa"] == 1]) == 1


def test_manual_crosswalk_override_respects_year_range():
    """A manual row should only apply to report_years inside [start_year, end_year].

    Mirrors the real Tait case: pre-2019 rows must keep plant_id_eia 55248, and
    2019-onward rows must become 2847 -- a single unconditional override (like the
    hardcoded fix this replaced) would get the earlier years wrong.
    """
    crosswalk = pd.DataFrame(
        {
            "report_year": [2018, 2019, 2020],
            "plant_id_epa": [55248, 55248, 55248],
            "emissions_unit_id_epa": ["CT4", "CT4", "CT4"],
            "generator_id_epa": ["CT4", "CT4", "CT4"],
            "plant_id_eia": [55248, 55248, 55248],
            "boiler_id": [pd.NA, pd.NA, pd.NA],
            "generator_id": ["GT4", "GT4", "GT4"],
        }
    )
    manual = _manual_overrides_df(
        [
            _manual_override_row(55248, "CT4", 55248, "GT4", end_year=2018),
            _manual_override_row(55248, "CT4", 2847, "GT4", start_year=2019),
        ]
    )

    actual = glue_assets.apply_manual_crosswalk_overrides(
        _FakeContext(), crosswalk, manual
    ).set_index("report_year")

    assert actual.loc[2018, "plant_id_eia"] == 55248
    assert actual.loc[2019, "plant_id_eia"] == 2847
    assert actual.loc[2020, "plant_id_eia"] == 2847


def test_manual_crosswalk_override_supports_one_unit_feeding_two_generators():
    """One EPA unit can simultaneously map to two different EIA generators.

    Real reviewed data has units shared by a combustion turbine and a steam turbine
    (e.g. plant 55524 unit "5" -> both CTG5 and STG2), so two manual rows for the same
    (plant_id_epa, emissions_unit_id_epa) with overlapping year ranges but different
    targets is a legitimate simultaneous fan-out, not an ambiguous conflict -- both
    must survive, replacing whichever (possibly incomplete) automated rows existed.
    """
    crosswalk = pd.DataFrame(
        {
            "report_year": [2020],
            "plant_id_epa": [1],
            "emissions_unit_id_epa": ["A"],
            "generator_id_epa": ["A"],
            "plant_id_eia": [1],
            "boiler_id": [pd.NA],
            "generator_id": ["ONLY_ONE"],  # The automated match only found one.
        }
    )
    manual = _manual_overrides_df(
        [
            _manual_override_row(1, "A", 1, "GEN_B"),
            _manual_override_row(1, "A", 1, "GEN_C"),
        ]
    )

    actual = glue_assets.apply_manual_crosswalk_overrides(
        _FakeContext(), crosswalk, manual
    )

    assert set(actual["generator_id"]) == {"GEN_B", "GEN_C"}, (
        f"Expected both manually reviewed generators to survive, got: \n{actual}"
    )


def test_manual_crosswalk_override_excludes_a_row_with_no_replacement():
    """An "exclude" row should drop the automated row(s) it covers with no
    replacement, unlike "correction"/"addition" which always substitute a value.

    Mirrors the real plant 2953/63628 case (#5777): EPA's own published crosswalk
    file mislabels this unit as plant_id_epa=63628 for years before that facility ID
    was ever used in a real CEMS submission, with no correct plant_id_eia to assert
    for those years -- the right fix is to drop them, not substitute a guess.
    """
    crosswalk = pd.DataFrame(
        {
            "report_year": [2018, 2019, 2021],
            "plant_id_epa": [63628, 63628, 63628],
            "emissions_unit_id_epa": ["5A-1", "5A-1", "5A-1"],
            "generator_id_epa": ["5A", "5A", "5A"],
            "plant_id_eia": [2953, 63628, 63628],
            "boiler_id": [pd.NA, pd.NA, pd.NA],
            "generator_id": ["5A", "5A", "5A"],
        }
    )
    manual = _manual_overrides_df(
        [
            _manual_override_row(
                63628, "5A-1", None, None, mapping_type="exclude", end_year=2019
            ),
            _manual_override_row(63628, "5A-1", 63628, "5A", start_year=2021),
        ]
    )

    actual = glue_assets.apply_manual_crosswalk_overrides(
        _FakeContext(), crosswalk, manual
    )

    assert actual["report_year"].tolist() == [2021], (
        f"Expected the 2018/2019 excluded rows to be dropped with no replacement, "
        f"leaving only the real 2021 row: \n{actual}"
    )


def test_stale_correction_override_is_flagged_as_redundant():
    """A "correction" whose mapping the raw crosswalk now already matches should warn.

    This is the review-over-time mechanism from #5776/#5777: as EPA republishes its
    crosswalk, a manual fix can become unnecessary, and that should be surfaced
    instead of the override silently sitting in the table forever.
    """
    crosswalk = pd.DataFrame(
        {
            "report_year": [2024],
            "plant_id_epa": [55248],
            "emissions_unit_id_epa": ["CT4"],
            "generator_id_epa": ["CT4"],
            "plant_id_eia": [2847],  # Upstream now agrees with the manual override.
            "boiler_id": [pd.NA],
            "generator_id": ["GT4"],
        }
    )
    manual = _manual_overrides_df(
        [_manual_override_row(55248, "CT4", 2847, "GT4", start_year=2019)]
    )
    context = _FakeContext()

    glue_assets.apply_manual_crosswalk_overrides(context, crosswalk, manual)

    assert any("safe to remove" in w for w in context.log.warnings), (
        f"Expected a 'safe to remove' warning about the now-redundant correction, "
        f"got: {context.log.warnings}"
    )


def test_stale_addition_override_is_flagged_for_review():
    """An "addition" the raw crosswalk now has *some* row for should warn, even if the
    new upstream row disagrees with the manual mapping.

    The addition's original justification -- no upstream data at all -- no longer
    holds, regardless of whether upstream's new answer happens to agree.
    """
    crosswalk = pd.DataFrame(
        {
            "report_year": [2024],
            "plant_id_epa": [999],
            "emissions_unit_id_epa": ["U1"],
            "generator_id_epa": ["U1"],
            "plant_id_eia": [111],  # Disagrees with the manual addition below.
            "boiler_id": [pd.NA],
            "generator_id": ["G_OTHER"],
        }
    )
    manual = _manual_overrides_df(
        [_manual_override_row(999, "U1", 999, "G1", mapping_type="addition")]
    )
    context = _FakeContext()

    glue_assets.apply_manual_crosswalk_overrides(context, crosswalk, manual)

    assert any("worth reviewing" in w for w in context.log.warnings), (
        f"Expected a 'worth reviewing' warning about the now-stale addition, got: "
        f"{context.log.warnings}"
    )


def test_manual_crosswalk_override_validation_rejects_unknown_generator():
    """A manual row for a (plant_id_eia, generator_id) EIA doesn't know about should
    raise, rather than silently feeding a typo'd generator_id into the crosswalk."""
    manual = _manual_overrides_df([_manual_override_row(1, "A", 1, "DOES_NOT_EXIST")])
    core_eia__entity_generators = pd.DataFrame(
        {"plant_id_eia": [1], "generator_id": ["A"]}
    )
    raw_pudl__assn_eia_epacamd = pd.DataFrame(
        {"camd_plant_id": [1], "camd_unit_id": ["A"]}
    )

    with pytest.raises(AssertionError, match="core_eia__entity_generators"):
        glue_assets._validate_manual_crosswalk_overrides(
            manual, raw_pudl__assn_eia_epacamd, core_eia__entity_generators
        )


def test_manual_crosswalk_override_validation_rejects_correction_with_no_raw_match():
    """A "correction" row for an EPA unit the raw crosswalk never mentions at all
    should raise -- it has nothing to correct, so it's probably mislabeled and should
    be mapping_type="addition" instead."""
    manual = _manual_overrides_df(
        [_manual_override_row(1, "NEVER_IN_RAW", 1, "A", mapping_type="correction")]
    )
    core_eia__entity_generators = pd.DataFrame(
        {"plant_id_eia": [1], "generator_id": ["A"]}
    )
    raw_pudl__assn_eia_epacamd = pd.DataFrame(
        {"camd_plant_id": [1], "camd_unit_id": ["SOME_OTHER_UNIT"]}
    )

    with pytest.raises(AssertionError, match="mapping_type='addition'"):
        glue_assets._validate_manual_crosswalk_overrides(
            manual, raw_pudl__assn_eia_epacamd, core_eia__entity_generators
        )


def test_manual_crosswalk_override_validation_rejects_exclude_with_plant_id_eia_set():
    """An "exclude" row must leave plant_id_eia/generator_id blank -- it asserts no
    replacement mapping, so a value there would be contradictory."""
    manual = _manual_overrides_df(
        [_manual_override_row(1, "A", 1, "A", mapping_type="exclude")]
    )
    core_eia__entity_generators = pd.DataFrame(
        {"plant_id_eia": [1], "generator_id": ["A"]}
    )
    raw_pudl__assn_eia_epacamd = pd.DataFrame(
        {"camd_plant_id": [1], "camd_unit_id": ["A"]}
    )

    with pytest.raises(AssertionError, match="must leave plant_id_eia"):
        glue_assets._validate_manual_crosswalk_overrides(
            manual, raw_pudl__assn_eia_epacamd, core_eia__entity_generators
        )


def test_manual_crosswalk_override_validation_rejects_exclude_with_no_raw_match():
    """An "exclude" row for an EPA unit the raw crosswalk never mentions at all
    should raise -- same reasoning as a "correction" with nothing to correct, there's
    nothing for it to exclude."""
    manual = _manual_overrides_df(
        [_manual_override_row(1, "NEVER_IN_RAW", None, None, mapping_type="exclude")]
    )
    core_eia__entity_generators = pd.DataFrame(
        {"plant_id_eia": [1], "generator_id": ["A"]}
    )
    raw_pudl__assn_eia_epacamd = pd.DataFrame(
        {"camd_plant_id": [1], "camd_unit_id": ["SOME_OTHER_UNIT"]}
    )

    with pytest.raises(AssertionError, match="mapping_type='addition'"):
        glue_assets._validate_manual_crosswalk_overrides(
            manual, raw_pudl__assn_eia_epacamd, core_eia__entity_generators
        )


def test_manual_crosswalk_override_validation_rejects_bad_year_range():
    """A row with start_year after end_year should raise."""
    manual = _manual_overrides_df(
        [_manual_override_row(1, "A", 1, "A", start_year=2022, end_year=2020)]
    )
    core_eia__entity_generators = pd.DataFrame(
        {"plant_id_eia": [1], "generator_id": ["A"]}
    )
    raw_pudl__assn_eia_epacamd = pd.DataFrame(
        {"camd_plant_id": [1], "camd_unit_id": ["A"]}
    )

    with pytest.raises(AssertionError, match="start_year <= end_year"):
        glue_assets._validate_manual_crosswalk_overrides(
            manual, raw_pudl__assn_eia_epacamd, core_eia__entity_generators
        )


def test_unique_crosswalk_segments_a_manually_explained_plant_move():
    """A manual-override-explained year/plant_id_eia split becomes two segments.

    Mirrors the real Tait case (plant 55248 -> 2847): the manual override table
    (#5776) maps the same EPA unit to a different plant_id_eia starting in 2019.
    Rather than collapsing to the latest year's mapping (the old, lossy behavior),
    this should produce one segment per plant_id_eia with correct report_year/
    valid_until_year boundaries (#5777), one row per segment rather than one row
    per input report_year. The pre-2019 segment's own report_year should extend
    back to PRE_CROSSWALK_SENTINEL_YEAR, not its first observed year (2018) --
    nothing claims an earlier mapping for this unit, so it should apply to all
    relevant historical years, not just from the automated crosswalk's own start.
    """
    crosswalk = pd.DataFrame(
        {
            "report_year": [2018, 2019, 2020],
            "plant_id_epa": [55248, 55248, 55248],
            "emissions_unit_id_epa": ["CT4", "CT4", "CT4"],
            "generator_id_epa": ["CT4", "CT4", "CT4"],
            "plant_id_eia": [55248, 2847, 2847],
            "boiler_id": [pd.NA, pd.NA, pd.NA],
            "generator_id": ["GT4", "GT4", "GT4"],
        }
    )
    manual = _manual_overrides_df(
        [_manual_override_row(55248, "CT4", 2847, "GT4", start_year=2019)]
    )

    # dg.asset-decorated functions type-check as returning `object`, not their
    # declared return type, when called directly.
    actual: pd.DataFrame = glue_assets._core_epa__assn_eia_epacamd_unique(  # type: ignore[bad-return]
        core_epa__assn_eia_epacamd=crosswalk,
        _core_epa__assn_eia_epacamd_manual=manual,
    )

    assert len(actual) == 2, (
        f"Expected one row per segment, not per report_year: \n{actual}"
    )
    actual = actual.sort_values("plant_id_eia")
    assert actual["plant_id_eia"].tolist() == [2847, 55248], f"\n{actual}"
    before, after = actual.set_index("plant_id_eia").loc[[55248, 2847]].itertuples()
    assert (before.report_year, before.valid_until_year) == (
        glue_assets.PRE_CROSSWALK_SENTINEL_YEAR,
        2019,
    ), f"\n{actual}"
    assert (after.report_year, after.valid_until_year) == (2019, 2021), f"\n{actual}"


def test_unique_crosswalk_manual_addition_with_blank_start_year_extends_to_sentinel():
    """A manual "addition" with a blank start_year applies to all relevant years.

    Unlike a declared start_year (which is an authoritative claim the mapping
    didn't hold earlier), a blank start_year isn't a claim about anything -- it
    should extend back to PRE_CROSSWALK_SENTINEL_YEAR just like an automated
    segment with nothing claiming an earlier year, rather than only to the
    earliest year any data happens to exist for this EPA unit (#5777).
    """
    crosswalk = pd.DataFrame(
        {
            "report_year": [2020],
            "plant_id_epa": [1],
            "emissions_unit_id_epa": ["A"],
            "generator_id_epa": ["A"],
            "plant_id_eia": [1],
            "boiler_id": [pd.NA],
            "generator_id": ["A"],
        }
    )
    manual = _manual_overrides_df(
        [_manual_override_row(999, "U1", 999, "G1", mapping_type="addition")]
    )

    # dg.asset-decorated functions type-check as returning `object`, not their
    # declared return type, when called directly.
    actual: pd.DataFrame = glue_assets._core_epa__assn_eia_epacamd_unique(  # type: ignore[bad-return]
        core_epa__assn_eia_epacamd=crosswalk,
        _core_epa__assn_eia_epacamd_manual=manual,
    )

    added = actual[actual["plant_id_epa"] == 999].iloc[0]
    assert added["report_year"] == glue_assets.PRE_CROSSWALK_SENTINEL_YEAR, (
        f"\n{actual}"
    )


def test_unique_crosswalk_still_raises_on_unexplained_mismatch():
    """A year/plant_id_eia split with no matching manual override should still raise.

    This is the pre-existing safety net: an unreviewed change in the *automated*
    crosswalk (not backed by a reviewed manual override row) must still be caught
    loudly rather than silently collapsed, since it could be a real upstream error.
    """
    crosswalk = pd.DataFrame(
        {
            "report_year": [2020, 2021, 2022, 2023, 2024],
            "plant_id_epa": [1, 1, 1, 1, 1],
            "emissions_unit_id_epa": ["A", "A", "A", "A", "A"],
            "generator_id_epa": ["A", "A", "A", "A", "A"],
            "plant_id_eia": [1, 1, 2, 2, 2],
            "boiler_id": [pd.NA] * 5,
            "generator_id": ["A", "A", "A", "A", "A"],
        }
    )
    # No manual override at all for (plant_id_epa=1, emissions_unit_id_epa="A").
    manual = _manual_overrides_df([])

    with pytest.raises(AssertionError, match="epa_eia_crosswalk_manual.csv"):
        glue_assets._core_epa__assn_eia_epacamd_unique(  # type: ignore[bad-return]
            core_epa__assn_eia_epacamd=crosswalk,
            _core_epa__assn_eia_epacamd_manual=manual,
        )


def test_unique_crosswalk_exclude_row_emits_no_segment():
    """An "exclude"-covered span should produce no output segment at all, not a
    segment with a substituted/fabricated value.

    Mirrors the real plant 2953/63628 case (#5777): the raw crosswalk's 2018/2019
    rows for plant_id_epa=63628 are a known artifact of EPA's own published file (no
    real CEMS submission ever used that facility ID that early), so they should
    simply disappear rather than turn into a segment that implies the facility
    existed before it really did.
    """
    crosswalk = pd.DataFrame(
        {
            "report_year": [2018, 2019, 2021],
            "plant_id_epa": [63628, 63628, 63628],
            "emissions_unit_id_epa": ["5A-1", "5A-1", "5A-1"],
            "generator_id_epa": ["5A", "5A", "5A"],
            "plant_id_eia": [2953, 63628, 63628],
            "boiler_id": [pd.NA, pd.NA, pd.NA],
            "generator_id": ["5A", "5A", "5A"],
        }
    )
    manual = _manual_overrides_df(
        [
            _manual_override_row(
                63628, "5A-1", None, None, mapping_type="exclude", end_year=2019
            ),
            _manual_override_row(63628, "5A-1", 63628, "5A", start_year=2021),
        ]
    )

    # dg.asset-decorated functions type-check as returning `object`, not their
    # declared return type, when called directly.
    actual: pd.DataFrame = glue_assets._core_epa__assn_eia_epacamd_unique(  # type: ignore[bad-return]
        core_epa__assn_eia_epacamd=crosswalk,
        _core_epa__assn_eia_epacamd_manual=manual,
    )

    assert len(actual) == 1, (
        f"Expected only the real 2021-onward segment, with no segment at all for the "
        f"excluded 2018/2019 artifact: \n{actual}"
    )
    assert actual.iloc[0]["plant_id_eia"] == 63628
    assert (actual.iloc[0]["report_year"], actual.iloc[0]["valid_until_year"]) == (
        2021,
        2022,
    )


def test_epacamd_eia_subplant_ids():
    """Ensure subplant_id gets applied appropriately to example plants."""
    epacamd_eia_test = pd.read_csv(
        StringIO(
            """
plant_id_epa,emissions_unit_id_epa,generator_id_epa,plant_id_eia,boiler_id,generator_id,report_year,valid_until_year
1392,1A,1A,1392,1A,1A,,
1392,2A,2A,1392,2A,2A,,
1392,3A,3A,1392,3A,3A,,
1392,4A,4A,1392,,4A,,
1392,5A,5A,1392,,5A,,
1,A,A,1,,A,,
"""
        )
    )

    emissions_unit_ids_epacems_test = pd.read_csv(
        StringIO(
            """
plant_id_eia,emissions_unit_id_epa
1392,1A
1392,2A
1392,3A
1392,4A
1392,5A
1,A
"""
        )
    )

    boiler_generator_assn_eia860_test = pd.read_csv(
        StringIO(
            """
plant_id_eia,generator_id,unit_id_pudl
1392,1A,1
1392,2A,1
1392,3A,1
1,A,1
"""
        )
    )

    generators_entity_eia_test = pd.read_csv(
        StringIO(
            """
plant_id_eia,generator_id
1392,1A
1392,2A
1392,3A
1392,4A
1392,5A
1,A
"""
        )
    )
    epacamd_eia_subplant_ids_expected = pd.read_csv(
        StringIO(
            """
plant_id_eia,plant_id_epa,unit_id_pudl,emissions_unit_id_epa,generator_id,subplant_id
1392,1392,1,1A,1A,1
1392,1392,1,2A,2A,1
1392,1392,1,3A,3A,1
1392,1392,,4A,4A,2
1392,1392,,5A,5A,3
1,1,1,A,A,1
"""
        )
    )
    expected = epacamd_eia_subplant_ids_expected.convert_dtypes()
    # dg.asset-decorated functions type-check as returning `object`, not their
    # declared return type, when called directly.
    actual = glue_assets.core_epa__assn_eia_epacamd_subplant_ids(  # type: ignore[bad-return]
        _core_epa__assn_eia_epacamd_unique=epacamd_eia_test,
        core_eia860__scd_generators=generators_entity_eia_test,
        _core_epacems__emissions_unit_ids=emissions_unit_ids_epacems_test,
        core_eia860__assn_boiler_generator=boiler_generator_assn_eia860_test,
    )[expected.columns].convert_dtypes()
    crosswalk_index = [
        "plant_id_eia",
        "plant_id_epa",
        "unit_id_pudl",
        "emissions_unit_id_epa",
        "generator_id",
    ]
    pd.testing.assert_frame_equal(
        expected.set_index(crosswalk_index),
        actual.set_index(crosswalk_index),
        check_like=True,
    )
