"""Unit tests for pudl.validate.quantile_tests."""

import pytest

from pudl import PUDL_DBT_PATH
from pudl.validate import quantile_tests as qt

CONSTRAINT = {"quantile": 0.5, "min_value": 1}


@pytest.mark.parametrize(
    "constraint,match",
    [
        ({"quantile": 0.5}, "needs a min_value"),
        ({"quantile": 95, "max_value": 1}, "less than or equal to 1"),
        ({"quantile": 0.5, "min_value": 2, "max_value": 1}, "greater than"),
        ({"quantile": 0.5, "min": 2}, "Extra inputs"),
        ({"quantile": "0.5", "min_value": 2}, "valid number"),
        ({"quantile": 0.5, "min_value": "2"}, "valid number"),
        ({"quantile": 0.5, "max_value": "2"}, "valid number"),
    ],
)
def test_bad_quantile_constraints(constraint, match):
    with pytest.raises(ValueError, match=match):
        qt.QuantileConstraint(**constraint)


@pytest.mark.parametrize(
    "arguments,match",
    [
        ({"constraints": []}, "at least one constraint"),
        ({"group_by": "fuel", "constraints": {"BIT": []}}, "at least one constraint"),
        ({"constraints": {"BIT": [CONSTRAINT]}}, "no group_by"),
        ({"group_by": "fuel", "constraints": [CONSTRAINT]}, "needs a category"),
        ({"weight": "mmbtu", "constraints": [CONSTRAINT]}, "Extra inputs"),
        (
            {"group_by": "fuel", "constraints": {"BIT": {"description": "Coal"}}},
            "at least one constraint",
        ),
        (
            {
                "group_by": "fuel",
                "constraints": {"BIT": {"note": "Coal", "quantiles": [CONSTRAINT]}},
            },
            "Extra inputs",
        ),
    ],
)
def test_bad_quantile_tests(arguments, match):
    with pytest.raises(ValueError, match=match):
        qt.QuantileTest.from_dbt("table", "column", {"arguments": arguments})


def test_quantile_test_metadata():
    """Categories can have metadata, whether or not others do."""
    provenance = {"source": "llm", "model": "some-model", "edited": True}
    test = qt.QuantileTest.from_dbt(
        "table",
        "column",
        {
            "config": {"meta": {"provenance": {"source": "manual"}}},
            "arguments": {
                "group_by": "fuel",
                "constraints": {
                    "BIT": {
                        "description": "Bituminous\ncoal",
                        "provenance": provenance,
                        "quantiles": [CONSTRAINT],
                    },
                    "SUB": [CONSTRAINT],
                },
            },
        },
    )
    constraint = qt.QuantileConstraint(**CONSTRAINT)
    assert test.constraints == {"BIT": [constraint], "SUB": [constraint]}
    assert test.category_metadata == {
        "BIT": qt.CategoryMetadata.model_validate(
            {"description": "Bituminous coal", "provenance": provenance}
        )
    }


@pytest.mark.parametrize(
    "provenance,match",
    [
        ({"source": "guess"}, "Input should be"),
        ({"source": "llm"}, "need the ID"),
        ({"source": "programmatic", "model": "some-model"}, "Only an llm"),
        ({"source": "manual", "edited": True}, "Only generated"),
    ],
)
def test_bad_provenance(provenance, match):
    """Provenance is checked for categories, and for whole tests."""
    with pytest.raises(ValueError, match=match):
        qt.CategoryMetadata(provenance=provenance)
    definition = {
        "config": {"meta": {"provenance": provenance}},
        "arguments": {"constraints": [CONSTRAINT]},
    }
    with pytest.raises(ValueError, match=match):
        qt.QuantileTest.from_dbt("table", "column", definition)


def test_load_quantile_tests():
    """All of our real tests are valid, and can be written back without any changes."""
    tests = qt.load_quantile_tests(PUDL_DBT_PATH)
    assert tests
    for path_tests in tests.values():
        for test in path_tests:
            definition = test.to_dbt()
            assert qt.QuantileTest.from_dbt(test.table, test.column, definition) == test
