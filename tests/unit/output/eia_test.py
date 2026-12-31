"""Unit tests for the denormalized EIA output helpers."""

from typing import cast

import pandas as pd
import pytest

from pudl.output.eia import _out_eia__plants_utilities, merge_bga_source
from pudl.output.eia923 import denorm_by_boil, denorm_by_gen, denorm_by_plant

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


def _plants_utilities_missing_utility() -> pd.DataFrame:
    """Plant-years for plant 1 (with a utility) and plant 2 (with no utility).

    Plant 3 has no plant-year at all.
    """
    return pd.DataFrame(
        {
            "report_date": [REPORT_DATE, REPORT_DATE],
            "plant_id_eia": [1, 2],
            "plant_id_pudl": [10, 11],
            "plant_name_eia": ["Plant 1", "Plant 2"],
            "utility_id_eia": pd.array([5, pd.NA], dtype="Int64"),
            "utility_id_pudl": pd.array([20, pd.NA], dtype="Int64"),
            "utility_name_eia": ["Utility", pd.NA],
            "data_maturity": ["final", "final"],
        }
    )


def _assert_kept_with_plant_attrs(out: pd.DataFrame) -> None:
    """Every plant's records survive, and plant 2 still gets its plant attributes."""
    by_plant = out.groupby("plant_id_eia")
    assert by_plant.size().to_dict() == {1: 2, 2: 2, 3: 2}
    assert by_plant["utility_id_eia"].first().isna().to_dict() == {
        1: False,
        2: True,
        3: True,
    }
    assert by_plant["plant_id_pudl"].first().to_dict()[2] == 11


def _monthly(**extra) -> pd.DataFrame:
    """Two months of records for each of plants 1, 2 and 3."""
    return pd.DataFrame(
        {
            "report_date": pd.to_datetime(["2020-01-01", "2020-02-01"] * 3),
            "plant_id_eia": [1, 1, 2, 2, 3, 3],
            "net_generation_mwh": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            **extra,
        }
    )


def test_denorm_by_plant_keeps_records_without_a_utility():
    """Records whose plant-year has no utility are kept, not silently dropped.

    Utility is only descriptive in the EIA-923 outputs, so a plant whose utility is
    unknown (e.g. Elwood Energy in 2025, see #5878) must keep its generation and fuel.
    """
    out = denorm_by_plant(_monthly(), pu=_plants_utilities_missing_utility())
    _assert_kept_with_plant_attrs(out)


def test_denorm_by_gen_keeps_records_without_a_utility():
    """Generator-level records are kept when their plant-year has no utility."""
    generation = _monthly(generator_id="GEN1")
    scd_gens = pd.DataFrame(
        {
            "report_date": REPORT_DATE,
            "plant_id_eia": [1, 2, 3],
            "generator_id": "GEN1",
            "unit_id_pudl": pd.array([pd.NA] * 3, dtype="Int64"),
            "reporting_frequency_code_generator": "M",
        }
    )
    out = denorm_by_gen(
        generation, pu=_plants_utilities_missing_utility(), scd_gens=scd_gens
    )
    _assert_kept_with_plant_attrs(out)


def test_denorm_by_boil_keeps_records_without_a_utility():
    """Boiler-level records are kept when their plant-year has no utility."""
    boiler_fuel = _monthly(boiler_id="B1").drop(columns="net_generation_mwh")
    boiler_fuel["fuel_consumed_mmbtu"] = 1.0
    boilers = pd.DataFrame(
        {
            "report_date": REPORT_DATE,
            "plant_id_eia": [1, 2, 3],
            "boiler_id": "B1",
        }
    )
    out = denorm_by_boil(
        boiler_fuel,
        pu=_plants_utilities_missing_utility(),
        bga=boilers.assign(unit_id_pudl=pd.array([pd.NA] * 3, dtype="Int64")),
        scd_boil=boilers.assign(reporting_frequency_code_boiler="M"),
    )
    _assert_kept_with_plant_attrs(out)


def test_plants_utilities_keeps_plant_years_without_a_utility():
    """Plant-years with no utility_id_eia stay in _out_eia__plants_utilities."""
    plants = pd.DataFrame(
        {
            "report_date": [REPORT_DATE, REPORT_DATE],
            "plant_id_eia": [1, 2],
            "plant_name_eia": ["Plant 1", "Plant 2"],
            "plant_id_pudl": [10, 11],
            "utility_id_eia": pd.array([5, pd.NA], dtype="Int64"),
            "utility_id_pudl": pd.array([20, pd.NA], dtype="Int64"),
            "utility_name_eia": ["Utility", pd.NA],
            "city": pd.NA,
            "state": pd.NA,
            "zip_code": pd.NA,
            "street_address": pd.NA,
            "balancing_authority_code_eia": ["BA", "BA"],
            "balancing_authority_name_eia": ["Balancing Authority"] * 2,
            "data_maturity": ["final", "final"],
            "reporting_frequency_code_plant": ["M", "M"],
        }
    )
    utilities = pd.DataFrame(
        {
            "report_date": [REPORT_DATE],
            "utility_id_eia": pd.array([5], dtype="Int64"),
            "utility_name_eia": ["Utility"],
            "utility_id_pudl": [20],
            "data_maturity": ["final"],
        }
    )
    # Invoking the asset directly is typed as returning ``object``.
    out = cast(
        pd.DataFrame,
        _out_eia__plants_utilities(
            out_eia__yearly_plants=plants, out_eia__yearly_utilities=utilities
        ),
    ).set_index("plant_id_eia")
    assert sorted(out.index) == [1, 2]
    assert out.loc[1, "utility_name_eia"] == "Utility"
    assert pd.isna(out.loc[2, "utility_id_eia"])
    assert out.loc[2, "plant_id_pudl"] == 11
    assert out.loc[2, "balancing_authority_code_eia"] == "BA"
