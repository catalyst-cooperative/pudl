"""Unit tests for the denormalized EIA output helpers."""

import pandas as pd
import pytest

from pudl.output.eia import merge_bga_source
from pudl.output.eia923 import denorm_by_gen

REPORT_DATE = pd.Timestamp("2020-01-01")


def _gens(unit_ids: dict[str, int | None]) -> pd.DataFrame:
    """Generator-year records for plant 1 with the given ``unit_id_pudl`` values."""
    return pd.DataFrame(
        {
            "report_date": REPORT_DATE,
            "plant_id_eia": 1,
            "generator_id": list(unit_ids),
            "unit_id_pudl": pd.array(list(unit_ids.values()), dtype="Int64"),
        }
    )


def _bga(unit_ids: dict[str, int]) -> pd.DataFrame:
    """BGA records for plant 1, one boiler per generator."""
    return pd.DataFrame(
        {
            "report_date": REPORT_DATE,
            "plant_id_eia": 1,
            "generator_id": list(unit_ids),
            "boiler_id": [f"B{gen}" for gen in unit_ids],
            "unit_id_pudl": pd.array(list(unit_ids.values()), dtype="Int64"),
            "bga_source": "eia860_org",
        }
    )


def test_merge_bga_source_keeps_unit_ids_for_boilerless_generators():
    """Generators missing from the BGA table keep their unit_id_pudl.

    "CT1" is a boilerless combustion turbine that shares a unit with steam
    generator "ST1". Only "ST1" appears in the BGA table, so "CT1" gets no
    bga_source, but its unit_id_pudl (from core_eia860__scd_generators) must survive
    the merge rather than being overwritten with a null.
    """
    out = merge_bga_source(_gens({"CT1": 1, "ST1": 1}), _bga({"ST1": 1}))
    out = out.set_index("generator_id")
    assert out["unit_id_pudl"].to_dict() == {"CT1": 1, "ST1": 1}
    assert pd.isna(out.loc["CT1", "bga_source"])
    assert out.loc["ST1", "bga_source"] == "eia860_org"
    assert "unit_id_pudl_bga" not in out.columns


@pytest.mark.parametrize(
    "gens_unit_id",
    [pytest.param(2, id="different_value"), pytest.param(None, id="missing_value")],
)
def test_merge_bga_source_raises_when_unit_ids_disagree(gens_unit_id):
    """A BGA unit_id_pudl that differs from, or is missing in, the generators raises.

    Both copies of unit_id_pudl come from the same graph computation, so any
    disagreement means the two tables have drifted apart and the output would
    silently pick one.
    """
    with pytest.raises(AssertionError, match="disagrees"):
        merge_bga_source(_gens({"ST1": gens_unit_id}), _bga({"ST1": 1}))


def test_denorm_by_gen_takes_unit_id_from_scd_generators():
    """denorm_by_gen should attach unit_id_pudl from core_eia860__scd_generators.

    The generators table is the only place a boilerless generator's unit_id_pudl is
    available, so the generation outputs (and gen-fuel allocation outputs, which use
    the same helper) must read it from there for "CT1" to show up in its unit.
    """
    generation = pd.DataFrame(
        {
            "report_date": REPORT_DATE,
            "plant_id_eia": 1,
            "generator_id": ["CT1", "ST1"],
            "net_generation_mwh": [10.0, 5.0],
        }
    )
    plants_utilities = pd.DataFrame(
        {
            "report_date": [REPORT_DATE],
            "plant_id_eia": [1],
            "plant_id_pudl": [10],
            "plant_name_eia": ["Plant"],
            "utility_id_eia": [5],
            "utility_id_pudl": [20],
            "utility_name_eia": ["Utility"],
            "data_maturity": ["final"],
        }
    )
    scd_gens = _gens({"CT1": 1, "ST1": 1}).assign(
        reporting_frequency_code_generator="A"
    )
    out = denorm_by_gen(generation, pu=plants_utilities, scd_gens=scd_gens)
    assert out.set_index("generator_id")["unit_id_pudl"].to_dict() == {
        "CT1": 1,
        "ST1": 1,
    }
