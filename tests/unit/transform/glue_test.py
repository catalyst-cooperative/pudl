"""Tests for Glue functions."""

from collections.abc import Sequence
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
) -> dict:
    """Build one crosswalk row, mirroring ``_core_epa__assn_eia_epacamd_unique``.

    In every test scenario ``plant_id_epa`` equals ``plant_id_eia`` and
    ``generator_id_epa`` equals ``generator_id``, and ``boiler_id`` usually just
    equals ``emissions_unit_id_epa`` -- so those are filled in automatically unless
    a test needs something different (e.g. a null ``boiler_id``).
    """
    return {
        "plant_id_epa": plant_id_eia,
        "emissions_unit_id_epa": emissions_unit_id_epa,
        "generator_id_epa": generator_id,
        "plant_id_eia": plant_id_eia,
        "boiler_id": emissions_unit_id_epa if boiler_id is _UNSET else boiler_id,
        "generator_id": generator_id,
    }


def _make_subplant_ids(
    crosswalk_rows: list[dict],
    generator_rows: list[dict],
    emissions_unit_rows: list[dict],
    bga_rows: list[dict],
    entity_generator_rows: Sequence[dict] = (),
) -> pd.DataFrame:
    """Run core_epa__assn_eia_epacamd_subplant_ids on hand-built minimal inputs.

    Each argument is a list of row dicts for one of the five input tables, using
    only the columns that function actually reads:

    * crosswalk_rows: plant_id_epa, emissions_unit_id_epa, generator_id_epa,
      plant_id_eia, boiler_id, generator_id (mirrors ``_core_epa__assn_eia_epacamd_unique``)
    * generator_rows: plant_id_eia, generator_id, report_date,
      generator_retirement_date (mirrors ``core_eia860__scd_generators``, minus
      unit_id_pudl)
    * emissions_unit_rows: plant_id_eia, emissions_unit_id_epa (mirrors
      ``_core_epacems__emissions_unit_ids``)
    * bga_rows: plant_id_eia, generator_id, unit_id_pudl -- combined with
      generator_rows (outer, on plant_id_eia/generator_id) to build the
      ``core_eia860__scd_generators`` stand-in, since that's now where
      ``unit_id_pudl`` comes from.
    * entity_generator_rows: plant_id_eia, generator_id, generator_operating_date,
      original_planned_generator_operating_date (mirrors
      ``core_eia__entity_generators``). Defaults to empty, i.e. no age data at all,
      which leaves subplant_id ties in their original networkx discovery order.
    """
    crosswalk_columns = [
        "plant_id_epa",
        "emissions_unit_id_epa",
        "generator_id_epa",
        "plant_id_eia",
        "boiler_id",
        "generator_id",
    ]
    scd_generators = pd.DataFrame(
        generator_rows,
        columns=[
            "plant_id_eia",
            "generator_id",
            "report_date",
            "generator_retirement_date",
        ],
    ).merge(
        pd.DataFrame(
            bga_rows, columns=["plant_id_eia", "generator_id", "unit_id_pudl"]
        ),
        on=["plant_id_eia", "generator_id"],
        how="outer",
    )
    # dg.asset-decorated functions type-check as returning `object`, not their
    # declared return type, when called directly.
    actual: pd.DataFrame = glue_assets.core_epa__assn_eia_epacamd_subplant_ids(  # type: ignore[bad-return]
        _core_epa__assn_eia_epacamd_unique=pd.DataFrame(
            crosswalk_rows, columns=crosswalk_columns
        ),
        core_eia860__scd_generators=scd_generators,
        core_eia__entity_generators=pd.DataFrame(
            list(entity_generator_rows),
            columns=[
                "plant_id_eia",
                "generator_id",
                "generator_operating_date",
                "original_planned_generator_operating_date",
            ],
        ),
        _core_epacems__emissions_unit_ids=pd.DataFrame(
            emissions_unit_rows, columns=["plant_id_eia", "emissions_unit_id_epa"]
        ),
    )
    return actual


def _rows_mask(actual: pd.DataFrame, row: dict, id_cols: list[str]) -> pd.Series:
    mask = pd.Series(True, index=actual.index)
    for col in id_cols:
        # .fillna(False): a null entry elsewhere in a nullable-dtype column compares
        # to pd.NA, not False, which otherwise makes the chained `&=` below raise
        # ("boolean value of NA is ambiguous") once mixed with a differently-backed
        # nullable-boolean column.
        mask &= (actual[col] == row[col]).fillna(False)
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
    # .fillna(False): see the comment in _rows_mask -- the same mixed-nullable-dtype
    # issue applies here whenever id_col has a null entry elsewhere in the table.
    matches = actual[
        (actual.plant_id_eia == plant_id_eia).fillna(False)
        & (actual[id_col] == id_value).fillna(False)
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


def test_legitimate_duplicate_crosswalk_edges_are_collapsed_explicitly():
    """Two rows sharing one (combustor_node, generator_node) pair collapse to one.

    Some EPA units legitimately cover more than one physical sub-component that both
    map to the same EIA generator -- e.g. a combined-cycle unit reported to EPA as
    separate combustion- and steam-turbine generator_id_epa values, both pointing to
    the same emissions_unit_id_epa and EIA generator_id. _prep_for_networkx discards
    generator_id_epa/boiler_id, so such rows are indistinguishable as graph edges.
    _subplant_ids_from_prepped_crosswalk should collapse them to one row rather than
    raise, since this is expected on real data, not a sign of a genuine conflict.
    """
    prepped = pd.DataFrame(
        {
            "plant_id_eia": [6501, 6501],
            "emissions_unit_id_epa": ["U1", "U1"],
            "generator_id": ["G1", "G1"],
            "unit_id_pudl": [None, None],
            "generator_sort_date": [None, None],
            "first_report_date": [None, None],
            "combustor_node": [("combustor", 6501, "U1"), ("combustor", 6501, "U1")],
            "generator_node": [("generator", 6501, "G1"), ("generator", 6501, "G1")],
            "unit_node": [("unit", 6501, None), ("unit", 6501, None)],
        }
    )

    actual = glue_assets._subplant_ids_from_prepped_crosswalk(prepped)

    assert len(actual) == 1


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


def test_subplant_id_orders_subplants_from_oldest_to_newest():
    """Subplants should be numbered oldest to newest, not by discovery order.

    Every input row list below lists the newest generator first, so the pre-#5775
    discovery-order numbering would have assigned it subplant_id 1. The oldest
    generator's subplant must get subplant_id 1 instead.
    """
    plant_id_eia = 9101
    ages_newest_first = [
        ("NEW", pd.Timestamp("2020-06-01")),
        ("MID", pd.Timestamp("2005-03-01")),
        ("OLD", pd.Timestamp("1990-01-01")),
    ]
    generator_rows = [
        {"plant_id_eia": plant_id_eia, "generator_id": gen}
        for gen, _ in ages_newest_first
    ]
    entity_generator_rows = [
        {
            "plant_id_eia": plant_id_eia,
            "generator_id": gen,
            "generator_operating_date": operating_date,
        }
        for gen, operating_date in ages_newest_first
    ]
    crosswalk_rows = [
        _crosswalk_row(plant_id_eia, f"U{gen}", gen) for gen, _ in ages_newest_first
    ]
    emissions_unit_rows = [
        {"plant_id_eia": plant_id_eia, "emissions_unit_id_epa": f"U{gen}"}
        for gen, _ in ages_newest_first
    ]
    bga_rows = [
        {"plant_id_eia": plant_id_eia, "generator_id": gen, "unit_id_pudl": i}
        for i, (gen, _) in enumerate(ages_newest_first)
    ]

    actual = _make_subplant_ids(
        crosswalk_rows,
        generator_rows,
        emissions_unit_rows,
        bga_rows,
        entity_generator_rows,
    )

    assert _subplant_id_for(actual, plant_id_eia, generator_id="OLD") == 1
    assert _subplant_id_for(actual, plant_id_eia, generator_id="MID") == 2
    assert _subplant_id_for(actual, plant_id_eia, generator_id="NEW") == 3


def test_subplant_id_order_is_invariant_to_crosswalk_row_order():
    """Reversing the crosswalk's row order shouldn't change any subplant_id.

    Before age-based ordering, subplant_id followed whichever order networkx
    happened to discover each connected component in while building the graph --
    which tracks the crosswalk's row order through several upstream outer merges,
    not any property of the plant itself. This calls make_subplant_ids directly
    (skipping the asset's own outer merges, which normalize these particular rows'
    order back to the left table's regardless of input order, since every row
    matches 1:1) so the row order actually reaching graph construction is reversed,
    not just the order of one of several inputs that get merged back into shape.
    """
    plant_id_eia = 9102
    ages_oldest_first = [
        ("OLD", pd.Timestamp("1985-01-01")),
        ("MID", pd.Timestamp("2000-01-01")),
        ("NEW", pd.Timestamp("2018-01-01")),
    ]
    crosswalk = pd.DataFrame(
        [
            {
                **_crosswalk_row(plant_id_eia, f"U{gen}", gen),
                "unit_id_pudl": None,
                "generator_sort_date": operating_date,
                "first_report_date": operating_date,
            }
            for gen, operating_date in ages_oldest_first
        ]
    )

    forward = glue_assets.make_subplant_ids(crosswalk)
    reversed_actual = glue_assets.make_subplant_ids(
        crosswalk.iloc[::-1].reset_index(drop=True)
    )

    forward_ids = forward.set_index("generator_id")["subplant_id"].to_dict()
    reversed_ids = reversed_actual.set_index("generator_id")["subplant_id"].to_dict()
    assert forward_ids == reversed_ids, (
        "Reversing crosswalk row order changed subplant_id assignment: "
        f"forward={forward_ids}, reversed={reversed_ids}"
    )


def test_adding_a_newer_generator_does_not_renumber_older_subplants():
    """Adding a newer, unconnected generator shouldn't change existing subplant_ids.

    A plant with two existing, unconnected subplants should keep their subplant_id
    when a third, newer generator is added, as long as the new generator doesn't
    connect to either of them.
    """
    plant_id_eia = 9103
    existing = {
        "crosswalk_rows": [
            _crosswalk_row(plant_id_eia, "U_OLD1", "OLD1"),
            _crosswalk_row(plant_id_eia, "U_OLD2", "OLD2"),
        ],
        "generator_rows": [
            {"plant_id_eia": plant_id_eia, "generator_id": gen}
            for gen in ("OLD1", "OLD2")
        ],
        "emissions_unit_rows": [
            {"plant_id_eia": plant_id_eia, "emissions_unit_id_epa": f"U_{gen}"}
            for gen in ("OLD1", "OLD2")
        ],
        "bga_rows": [
            {"plant_id_eia": plant_id_eia, "generator_id": "OLD1", "unit_id_pudl": 1},
            {"plant_id_eia": plant_id_eia, "generator_id": "OLD2", "unit_id_pudl": 2},
        ],
        "entity_generator_rows": [
            {
                "plant_id_eia": plant_id_eia,
                "generator_id": "OLD1",
                "generator_operating_date": pd.Timestamp("1980-01-01"),
            },
            {
                "plant_id_eia": plant_id_eia,
                "generator_id": "OLD2",
                "generator_operating_date": pd.Timestamp("1995-01-01"),
            },
        ],
    }

    before = _make_subplant_ids(**existing)
    after = _make_subplant_ids(
        crosswalk_rows=[
            *existing["crosswalk_rows"],
            _crosswalk_row(plant_id_eia, "U_NEW", "NEW"),
        ],
        generator_rows=[
            *existing["generator_rows"],
            {"plant_id_eia": plant_id_eia, "generator_id": "NEW"},
        ],
        emissions_unit_rows=[
            *existing["emissions_unit_rows"],
            {"plant_id_eia": plant_id_eia, "emissions_unit_id_epa": "U_NEW"},
        ],
        bga_rows=[
            *existing["bga_rows"],
            {"plant_id_eia": plant_id_eia, "generator_id": "NEW", "unit_id_pudl": 3},
        ],
        entity_generator_rows=[
            *existing["entity_generator_rows"],
            {
                "plant_id_eia": plant_id_eia,
                "generator_id": "NEW",
                "generator_operating_date": pd.Timestamp("2022-01-01"),
            },
        ],
    )

    for gen in ("OLD1", "OLD2"):
        assert _subplant_id_for(before, plant_id_eia, generator_id=gen) == (
            _subplant_id_for(after, plant_id_eia, generator_id=gen)
        ), f"adding a newer generator changed the existing subplant_id for {gen}"
    assert _subplant_id_for(after, plant_id_eia, generator_id="NEW") == 3


def test_cems_only_subplant_with_no_age_data_sorts_last():
    """A CEMS-only subplant (no EIA generator match) has no dates, so it sorts last.

    It's listed first in every input row list, to confirm it's the missing age data
    -- not its row position -- that pushes it to the end.
    """
    plant_id_eia = 9104
    emissions_unit_rows = [
        # Never matches any EIA generator, so it has no age data at all.
        {"plant_id_eia": plant_id_eia, "emissions_unit_id_epa": "U_ORPHAN"},
        {"plant_id_eia": plant_id_eia, "emissions_unit_id_epa": "U_DATED"},
    ]
    crosswalk_rows = [_crosswalk_row(plant_id_eia, "U_DATED", "DATED")]
    generator_rows = [{"plant_id_eia": plant_id_eia, "generator_id": "DATED"}]
    bga_rows = [
        {"plant_id_eia": plant_id_eia, "generator_id": "DATED", "unit_id_pudl": 1}
    ]
    entity_generator_rows = [
        {
            "plant_id_eia": plant_id_eia,
            "generator_id": "DATED",
            "generator_operating_date": pd.Timestamp("1990-01-01"),
        }
    ]

    actual = _make_subplant_ids(
        crosswalk_rows,
        generator_rows,
        emissions_unit_rows,
        bga_rows,
        entity_generator_rows,
    )

    assert _subplant_id_for(actual, plant_id_eia, generator_id="DATED") == 1
    assert _subplant_id_for(actual, plant_id_eia, emissions_unit_id_epa="U_ORPHAN") == 2


def test_merging_two_subplants_keeps_the_older_subplants_id():
    """When a shared unit_id_pudl merges two subplants, the older one's id wins.

    "OLD" and "ORPHAN_OLD" share combustor "C_OLD"; "NEW" and "ORPHAN_NEW" share
    combustor "C_NEW" -- two separate groups by the EPA crosswalk alone, connected
    into one subplant only via their shared unit_id_pudl=1. "NEW"'s rows come before
    "OLD"'s rows everywhere, so the pre-#5775 discovery-order numbering could easily
    have numbered this merged subplant as if it were "NEW"'s. A third, unconnected,
    middle-aged generator confirms the merged subplant's age reflects its oldest
    member ("OLD"), not whichever member's row happens to be visited first.
    """
    plant_id_eia = 9105
    crosswalk_rows = [
        _crosswalk_row(plant_id_eia, "C_NEW", "NEW"),
        _crosswalk_row(plant_id_eia, "C_NEW", "ORPHAN_NEW"),
        _crosswalk_row(plant_id_eia, "C_OLD", "OLD"),
        _crosswalk_row(plant_id_eia, "C_OLD", "ORPHAN_OLD"),
        _crosswalk_row(plant_id_eia, "U_MID", "MID"),
    ]
    generator_rows = [
        {"plant_id_eia": plant_id_eia, "generator_id": gen}
        for gen in ("NEW", "ORPHAN_NEW", "OLD", "ORPHAN_OLD", "MID")
    ]
    emissions_unit_rows = [
        {"plant_id_eia": plant_id_eia, "emissions_unit_id_epa": unit}
        for unit in ("C_NEW", "C_OLD", "U_MID")
    ]
    bga_rows = [
        # The shared unit_id_pudl=1 is what merges the OLD and NEW groups.
        {"plant_id_eia": plant_id_eia, "generator_id": "NEW", "unit_id_pudl": 1},
        {"plant_id_eia": plant_id_eia, "generator_id": "OLD", "unit_id_pudl": 1},
        {"plant_id_eia": plant_id_eia, "generator_id": "MID", "unit_id_pudl": 2},
    ]
    entity_generator_rows = [
        {
            "plant_id_eia": plant_id_eia,
            "generator_id": "NEW",
            "generator_operating_date": pd.Timestamp("2015-01-01"),
        },
        {
            "plant_id_eia": plant_id_eia,
            "generator_id": "OLD",
            "generator_operating_date": pd.Timestamp("1980-01-01"),
        },
        {
            "plant_id_eia": plant_id_eia,
            "generator_id": "MID",
            "generator_operating_date": pd.Timestamp("2000-01-01"),
        },
    ]

    actual = _make_subplant_ids(
        crosswalk_rows,
        generator_rows,
        emissions_unit_rows,
        bga_rows,
        entity_generator_rows,
    )

    merged_id = _subplant_id_for(actual, plant_id_eia, generator_id="OLD")
    for gen in ("NEW", "ORPHAN_OLD", "ORPHAN_NEW"):
        assert _subplant_id_for(actual, plant_id_eia, generator_id=gen) == merged_id, (
            f"generator {gen} should be in the same merged subplant as OLD: \n{actual}"
        )
    assert merged_id == 1, (
        "merged OLD/NEW subplant should keep OLD's older subplant_id=1 (ahead of "
        f"MID), got {merged_id}: \n{actual}"
    )
    assert _subplant_id_for(actual, plant_id_eia, generator_id="MID") == 2


def test_epacamd_eia_subplant_ids():
    """Ensure subplant_id gets applied appropriately to example plants."""
    epacamd_eia_test = pd.read_csv(
        StringIO(
            """
plant_id_epa,emissions_unit_id_epa,generator_id_epa,plant_id_eia,boiler_id,generator_id
1392,1A,1A,1392,1A,1A
1392,2A,2A,1392,2A,2A
1392,3A,3A,1392,3A,3A
1392,4A,4A,1392,,4A
1392,5A,5A,1392,,5A
1,A,A,1,,A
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
plant_id_eia,generator_id,report_date,generator_retirement_date
1392,1A,,
1392,2A,,
1392,3A,,
1392,4A,,
1392,5A,,
1,A,,
"""
        )
    )
    # No age data at all -- this test's expectations predate age-based ordering and
    # rely on ties (every key null) falling back to the original discovery order.
    entity_generators_eia_test = pd.DataFrame(
        columns=[
            "plant_id_eia",
            "generator_id",
            "generator_operating_date",
            "original_planned_generator_operating_date",
        ]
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
    scd_generators_test = generators_entity_eia_test.merge(
        boiler_generator_assn_eia860_test,
        on=["plant_id_eia", "generator_id"],
        how="outer",
    )
    # dg.asset-decorated functions type-check as returning `object`, not their
    # declared return type, when called directly.
    actual_full: pd.DataFrame = glue_assets.core_epa__assn_eia_epacamd_subplant_ids(  # type: ignore[bad-return]
        _core_epa__assn_eia_epacamd_unique=epacamd_eia_test,
        core_eia860__scd_generators=scd_generators_test,
        core_eia__entity_generators=entity_generators_eia_test,
        _core_epacems__emissions_unit_ids=emissions_unit_ids_epacems_test,
    )
    actual = actual_full[expected.columns].convert_dtypes()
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


def _crosswalk_row_with_year(
    plant_id_eia: int,
    emissions_unit_id_epa: str,
    generator_id: str,
    report_year: int,
) -> dict:
    """Build one crosswalk row with a ``report_year``, for the year-aware helpers."""
    return _crosswalk_row(plant_id_eia, emissions_unit_id_epa, generator_id) | {
        "report_year": report_year
    }


def test_crosswalk_report_years_spans_eia860_and_epacems_overlap():
    """_crosswalk_report_years() should be every year both EIA-860 and EPACEMS cover.

    This is the full range core_epa__assn_eia_epacamd is backfilled/forward-filled to
    (#5777) -- as of this writing that's 2001-2025, the full span of EIA-860's working
    partitions (EPACEMS covers a wider range, so EIA-860 is the binding constraint).
    """
    assert glue_assets._crosswalk_report_years() == list(range(2001, 2026))


def test_backfill_and_forward_fill_report_years_extends_native_years_outward():
    """Years outside the native range get the nearest native year's values, unchanged.

    Mirrors the real plant_id_epa 63628 case: the mapping genuinely changes partway
    through the native range (2015 -> 2016 here, standing in for 2018 -> 2019), and
    that change must be preserved -- years before it should see the earlier value,
    years after should see the later value, not one value broadcast over everything.
    """
    crosswalk_clean = pd.DataFrame(
        [
            _crosswalk_row_with_year(63628, "5A-1", "OLD", 2015),
            _crosswalk_row_with_year(63628, "5A-1", "NEW", 2016),
        ]
    )
    actual = glue_assets._backfill_and_forward_fill_report_years(crosswalk_clean)

    report_years = glue_assets._crosswalk_report_years()
    assert sorted(actual.report_year.unique()) == report_years

    before_and_including_change = actual[actual.report_year <= 2015]
    after_change = actual[actual.report_year >= 2016]
    assert (before_and_including_change.generator_id == "OLD").all()
    assert (after_change.generator_id == "NEW").all()


def test_backfill_and_forward_fill_report_years_extends_per_key():
    """Each key should backfill/forward-fill from its own native years, not a global one.

    Mirrors two real patterns this per-key design exists to fix:

    - plant_id_epa 60925's unit "CT1": EPA's crosswalk-matching code didn't
      successfully match this newly built unit until a year or two after it started
      reporting real CEMS data, so its own earliest native year is later than
      another unit's.
    - plant_id_epa 55248's units "CT4"-"CT7": EPA's crosswalk-matching code stopped
      matching these units years before their real CEMS data stopped, so their own
      latest native year is earlier than another unit's.

    A single global-anchor year (whether earliest or latest) would leave one of these
    two keys with a gap: backfilling only from the global earliest year would never
    reach CT1's true earliest year, and forward-filling only from the global latest
    year would never reach U1's true latest year (U1 has no row there at all). Each
    key should instead span the full report_years range, independently, using only
    its own value throughout -- including in years where the other key's different
    value already exists -- with no gap and no cross-key contamination.
    """
    crosswalk_clean = pd.DataFrame(
        [
            _crosswalk_row_with_year(100, "U1", "G1", 2015),
            _crosswalk_row_with_year(60925, "CT1", "1A", 2017),
        ]
    )
    actual = glue_assets._backfill_and_forward_fill_report_years(crosswalk_clean)

    report_years = glue_assets._crosswalk_report_years()
    u1 = actual[(actual.plant_id_epa == 100) & (actual.emissions_unit_id_epa == "U1")]
    ct1 = actual[
        (actual.plant_id_epa == 60925) & (actual.emissions_unit_id_epa == "CT1")
    ]

    assert sorted(u1.report_year.unique()) == report_years
    assert (u1.generator_id == "G1").all()

    assert sorted(ct1.report_year.unique()) == report_years
    assert (ct1.generator_id == "1A").all()


def test_core_epa__assn_eia_epacamd_unique_resolves_known_conflict_without_crashing():
    """A known, narrowly-scoped conflict should resolve to its most recent segment.

    Reproduces the real plant_id_epa 63628 case (EIA plant ID 2953 changed to 63628
    between the 2018 and 2019 runs of EPA's crosswalk-matching code) after
    backfill/forward-fill, alongside an unrelated, stable edge that should pass
    through untouched. Regression test for a bug where comparing the full set of
    conflicting plant_id_eia values to a single literal (rather than checking the
    surviving segment) raised a ValueError instead of resolving cleanly.
    """
    core_epa__assn_eia_epacamd = pd.DataFrame(
        [
            _crosswalk_row_with_year(100, "U1", "G1", 2018),
            _crosswalk_row_with_year(63628, "5A-1", "5A", 2001)
            | {"plant_id_eia": 2953},
            _crosswalk_row_with_year(63628, "5A-1", "5A", 2019)
            | {"plant_id_eia": 63628},
        ]
    )

    # dg.asset-decorated functions type-check as returning `object`, not their
    # declared return type, when called directly.
    actual: pd.DataFrame = glue_assets._core_epa__assn_eia_epacamd_unique(  # type: ignore[bad-return]
        core_epa__assn_eia_epacamd
    )

    assert "report_year" not in actual.columns
    assert len(actual) == 2
    stable_edge = actual[actual.plant_id_epa == 100].iloc[0]
    assert stable_edge.plant_id_eia == 100
    resolved_edge = actual[actual.plant_id_epa == 63628].iloc[0]
    assert resolved_edge.plant_id_eia == 63628


def test_subplant_ids_table_has_no_report_year_column():
    """core_epa__assn_eia_epacamd_subplant_ids should be a static, year-agnostic table.

    Unlike core_epa__assn_eia_epacamd, this table builds its subplant graph once from
    a single, already-collapsed crosswalk mapping and never varies by report_year --
    rebuilding it independently per year was tested against production data and found
    to renumber subplants unrelated to any real year-to-year change, since
    subplant_id numbering depends on the full set of subplants make_subplant_ids sees
    at a plant. This is a regression test for that design: no report_year column
    should ever reappear on this table.
    """
    actual: pd.DataFrame = glue_assets.core_epa__assn_eia_epacamd_subplant_ids(  # type: ignore[bad-return]
        _core_epa__assn_eia_epacamd_unique=pd.DataFrame(
            [_crosswalk_row(6500, "U1", "G1")]
        ),
        core_eia860__scd_generators=pd.DataFrame(
            [
                {
                    "plant_id_eia": 6500,
                    "generator_id": "G1",
                    "unit_id_pudl": 1,
                    "report_date": pd.NaT,
                    "generator_retirement_date": pd.NaT,
                }
            ]
        ),
        core_eia__entity_generators=pd.DataFrame(
            columns=[
                "plant_id_eia",
                "generator_id",
                "generator_operating_date",
                "original_planned_generator_operating_date",
            ]
        ),
        _core_epacems__emissions_unit_ids=pd.DataFrame(
            [{"plant_id_eia": 6500, "emissions_unit_id_epa": "U1"}]
        ),
    )

    assert "report_year" not in actual.columns


def _manual_override_row(
    plant_id_epa: int,
    emissions_unit_id_epa: str,
    plant_id_eia: int,
    generator_id: str,
    mapping_type: str,
    start_year: int | None = None,
    end_year: int | None = None,
) -> dict:
    """Build one epa_eia_crosswalk_manual.csv-style row."""
    return {
        "plant_id_epa": plant_id_epa,
        "emissions_unit_id_epa": emissions_unit_id_epa,
        "plant_id_eia": plant_id_eia,
        "generator_id": generator_id,
        "start_year": start_year,
        "end_year": end_year,
        "mapping_type": mapping_type,
    }


def _manual_overrides_df(rows: list[dict]) -> pd.DataFrame:
    """Build a manual-override DataFrame with real ``start_year``/``end_year`` dtypes.

    Casts to nullable ``Int64``, matching :func:`glue_assets._read_manual_epacamd_eia_crosswalk`'s
    output -- unlike a plain ``pd.DataFrame(rows)``, which would leave an unset bound
    as a ``float64`` ``NaN``. That distinction matters for any check that groups
    rows by their ``(start_year, end_year)`` bounds (see
    :func:`glue_assets._target_periods`): pandas' nullable ``pd.NA`` is a single
    object every unset value shares, so it groups correctly as a dict key, while
    plain ``NaN`` values are separate float objects that don't compare equal to
    each other and would wrongly appear to be distinct bounds.
    """
    df = pd.DataFrame(rows)
    df["start_year"] = df["start_year"].astype("Int64")
    df["end_year"] = df["end_year"].astype("Int64")
    return df


def test_validate_manual_overrides_schema_rejects_exact_duplicate_rows():
    """Two identical rows are a copy-paste error, not two independent corrections."""
    manual = _manual_overrides_df(
        [
            _manual_override_row(1, "A", 1, "G1", "addition"),
            _manual_override_row(1, "A", 1, "G1", "addition"),
        ]
    )
    with pytest.raises(AssertionError, match="exact duplicate row"):
        glue_assets._validate_manual_overrides_schema(manual)


def test_validate_manual_overrides_schema_rejects_reversed_bounds():
    """A start_year after end_year is a typo, not a valid (empty) range."""
    manual = _manual_overrides_df(
        [_manual_override_row(1, "A", 1, "G1", "addition", 2020, 2010)]
    )
    with pytest.raises(AssertionError, match="start_year after end_year"):
        glue_assets._validate_manual_overrides_schema(manual)


def test_validate_manual_overrides_schema_rejects_ambiguous_overlapping_addition_rows():
    """Two addition rows for the same edge over overlapping years are ambiguous.

    Even though both agree on the mapping, the duplication should be resolved into
    one row (or into non-overlapping bounds) rather than left as two declarations
    of the same thing.
    """
    manual = _manual_overrides_df(
        [
            _manual_override_row(1, "A", 1, "G1", "addition", 2010, 2015),
            _manual_override_row(1, "A", 1, "G1", "addition", 2012, 2020),
        ]
    )
    with pytest.raises(AssertionError, match="ambiguous duplicate row"):
        glue_assets._validate_manual_overrides_schema(manual)


def test_validate_manual_overrides_schema_rejects_contradictory_addition_and_deletion():
    """The same edge can't be both added and deleted in the same year."""
    manual = _manual_overrides_df(
        [
            _manual_override_row(1, "A", 1, "G1", "addition", 2010, 2015),
            _manual_override_row(1, "A", 1, "G1", "deletion", 2012, 2020),
        ]
    )
    with pytest.raises(AssertionError, match="self-contradictory row"):
        glue_assets._validate_manual_overrides_schema(manual)


def test_validate_manual_overrides_schema_allows_non_overlapping_same_edge_rows():
    """The same edge declared twice is fine when the two declarations never overlap.

    E.g. a unit's mapping was corrected once, then corrected again years later --
    two addition rows for the same edge, bounded to non-overlapping eras.
    """
    manual = _manual_overrides_df(
        [
            _manual_override_row(1, "A", 1, "G1", "addition", 2010, 2015),
            _manual_override_row(1, "A", 1, "G1", "addition", 2016, 2020),
        ]
    )
    glue_assets._validate_manual_overrides_schema(manual)  # does not raise


def test_validate_manual_overrides_schema_rejects_open_ended_overlapping_targets():
    """Two open-ended addition rows for different targets of the same unit overlap.

    Mirrors a real ambiguity risk: one row bounded ``(None, 2017)`` and another
    ``(2011, None)`` for the same EPA unit both read as reasonable one-sided
    corrections on their own, but together they'd map the unit to both targets for
    2011-2017 -- and since the targets differ, none of the overlap checks above
    (which only compare declarations of the *same* edge) would catch it.
    """
    manual = _manual_overrides_df(
        [
            _manual_override_row(1, "A", 1, "G1", "addition", None, 2017),
            _manual_override_row(1, "A", 2, "G2", "addition", 2011, None),
        ]
    )
    with pytest.raises(AssertionError, match="don't tile the timeline cleanly"):
        glue_assets._validate_manual_overrides_schema(manual)


def test_validate_manual_overrides_schema_rejects_gap_between_target_transitions():
    """A gap between two different-target addition periods is also ambiguous.

    If an EPA unit's target changes from G1 to G2 but the two addition rows'
    bounds leave a year in between covered by neither (e.g. G1 ends 2015 and G2
    starts 2017, skipping 2016), that gap year silently falls back to whatever the
    automated crosswalk produces -- which may well be the same wrong mapping the
    correction exists to fix. A clean handoff requires the new target's
    ``start_year`` to be exactly the old target's ``end_year`` plus one.
    """
    manual = _manual_overrides_df(
        [
            _manual_override_row(1, "A", 1, "G1", "addition", None, 2015),
            _manual_override_row(1, "A", 2, "G2", "addition", 2017, None),
        ]
    )
    with pytest.raises(AssertionError, match="don't tile the timeline cleanly"):
        glue_assets._validate_manual_overrides_schema(manual)


def test_validate_manual_overrides_schema_allows_contiguous_target_transition():
    """A clean handoff between two different targets, with no gap or overlap, passes.

    Mirrors the real plant_id_epa 1571 case: unit SGT1 maps to plant 1571 through
    2016, then to the renumbered plant 61890 from 2017 onward, with no year
    uncovered and no year double-covered.
    """
    manual = _manual_overrides_df(
        [
            _manual_override_row(1, "A", 1, "G1", "addition", None, 2016),
            _manual_override_row(1, "A", 2, "G2", "addition", 2017, None),
        ]
    )
    glue_assets._validate_manual_overrides_schema(manual)  # does not raise


def test_validate_manual_overrides_schema_allows_simultaneous_dual_targets_mid_transition():
    """A unit with two co-reported generators can still transition cleanly.

    Mirrors the real plant_id_epa 1010 case: unit "1" feeds both generator "1" and
    "1A" simultaneously (identical bounds -- a legitimate shared-equipment period,
    not a timeline transition) before 2011, and both again, at the renumbered
    plant, from 2011 onward -- two periods, each internally a sibling pair, with a
    clean handoff between them.
    """
    manual = _manual_overrides_df(
        [
            _manual_override_row(1, "A", 1, "G1", "addition", None, 2010),
            _manual_override_row(1, "A", 1, "G1A", "addition", None, 2010),
            _manual_override_row(1, "A", 2, "G1", "addition", 2011, None),
            _manual_override_row(1, "A", 2, "G1A", "addition", 2011, None),
        ]
    )
    glue_assets._validate_manual_overrides_schema(manual)  # does not raise


def test_validate_manual_overrides_against_crosswalk_rejects_fully_redundant_addition():
    """An addition the automated crosswalk already produces for every year is stale.

    It isn't correcting anything, so it should be removed rather than kept "just in
    case" -- mirrors the real cleanup this validation was written to automate.
    """
    crosswalk = pd.DataFrame(
        [_crosswalk_row_with_year(1, "A", "G1", y) for y in (2018, 2019, 2020)]
    )
    manual = _manual_overrides_df([_manual_override_row(1, "A", 1, "G1", "addition")])
    with pytest.raises(AssertionError, match="fully redundant"):
        glue_assets._validate_manual_overrides_against_crosswalk(crosswalk, manual)


def test_validate_manual_overrides_against_crosswalk_rejects_noop_deletion():
    """A deletion that never matches anything in the automated crosswalk is a no-op."""
    crosswalk = pd.DataFrame(
        [_crosswalk_row_with_year(1, "A", "G1", y) for y in (2018, 2019, 2020)]
    )
    manual = _manual_overrides_df([_manual_override_row(1, "A", 9, "G9", "deletion")])
    with pytest.raises(AssertionError, match="no-op"):
        glue_assets._validate_manual_overrides_against_crosswalk(crosswalk, manual)


def test_validate_manual_overrides_against_crosswalk_rejects_unresolved_conflict():
    """An addition that leaves another automated edge for the unit unaccounted for.

    The automated crosswalk maps unit A to G1 in 2018; an addition row redirecting
    it to G2, bounded to 2018 only (not extending to the crosswalk's latest year),
    doesn't delete, declare as a sibling, or otherwise account for the G1 edge it's
    implicitly contradicting -- so it should fail loudly rather than leave both
    mappings silently present in the crosswalk.
    """
    crosswalk = pd.DataFrame(
        [_crosswalk_row_with_year(1, "A", "G1", y) for y in (2018, 2019, 2020)]
    )
    manual = _manual_overrides_df(
        [_manual_override_row(1, "A", 2, "G2", "addition", 2018, 2018)]
    )
    with pytest.raises(AssertionError, match="unresolved conflict"):
        glue_assets._validate_manual_overrides_against_crosswalk(crosswalk, manual)


def test_validate_manual_overrides_against_crosswalk_allows_deletion_protected_conflict():
    """A conflicting edge covered by an explicit deletion row is not unresolved."""
    crosswalk = pd.DataFrame(
        [_crosswalk_row_with_year(1, "A", "G1", y) for y in (2018, 2019, 2020)]
    )
    manual = _manual_overrides_df(
        [
            _manual_override_row(1, "A", 2, "G2", "addition", 2018, 2018),
            _manual_override_row(1, "A", 1, "G1", "deletion", 2018, 2018),
        ]
    )
    glue_assets._validate_manual_overrides_against_crosswalk(
        crosswalk, manual
    )  # does not raise


def test_validate_manual_overrides_against_crosswalk_allows_sibling_protected_conflict():
    """A conflicting edge a sibling addition genuinely supplies is not unresolved.

    Unit A's automated mapping to G1 only exists in 2018 -- a real gap, e.g. EPA's
    crosswalk-matching code losing track of the unit afterward. A correction
    redirects the unit to G2 for 2018-2019, while a sibling addition separately
    re-declares G1 for 2019 (the year automated no longer provides it), so the unit
    legitimately maps to both G1 and G2 that year -- not an unreviewed leftover.
    """
    crosswalk = pd.DataFrame(
        [
            _crosswalk_row_with_year(1, "A", "G1", 2018),
            # An unrelated unit's row, purely to extend the crosswalk's global
            # report_year range to include 2019.
            _crosswalk_row_with_year(99, "Z", "ZZ", 2019),
        ]
    )
    manual = _manual_overrides_df(
        [
            _manual_override_row(1, "A", 2, "G2", "addition", 2018, 2019),
            _manual_override_row(1, "A", 1, "G1", "addition", 2019, 2019),
        ]
    )
    glue_assets._validate_manual_overrides_against_crosswalk(
        crosswalk, manual
    )  # does not raise


def test_validate_manual_overrides_against_crosswalk_allows_latest_year_protected_conflict():
    """A conflicting edge that persists into the crosswalk's latest year is not unresolved.

    Unit A's automated mapping to G1 holds in every year, including the crosswalk's
    latest. An addition redirecting it to G2, bounded to include that latest year,
    deliberately lets both mappings coexist going forward rather than needing an
    explicit sibling addition to repeat what the automated crosswalk already shows.
    """
    crosswalk = pd.DataFrame(
        [_crosswalk_row_with_year(1, "A", "G1", y) for y in (2018, 2019, 2020)]
    )
    manual = _manual_overrides_df(
        [_manual_override_row(1, "A", 2, "G2", "addition", 2019, 2020)]
    )
    glue_assets._validate_manual_overrides_against_crosswalk(
        crosswalk, manual
    )  # does not raise
