"""Unit tests for pudl.validate.quantile_tests."""

import pytest
import yaml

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


CONSTRAINT_ROWS = [
    {"category": "BIT", "quantile": 0.05, "min_value": 18.0},
    {"category": "BIT", "quantile": 0.95, "max_value": 29.0},
    {"category": "NG", "quantile": 0.5, "min_value": 1.0},
    {"category": "SUB", "quantile": 0.5, "min_value": 16.0},
]


@pytest.mark.parametrize(
    "edit,expected",
    [
        pytest.param(
            {"action": "add", "category": "BIT", "quantile": 0.5},
            [("BIT", 0.05), ("BIT", 0.5), ("BIT", 0.95), ("NG", 0.5), ("SUB", 0.5)],
            id="add_between",
        ),
        pytest.param(
            {"action": "add", "category": "NG", "quantile": 0.05},
            [("BIT", 0.05), ("BIT", 0.95), ("NG", 0.05), ("NG", 0.5), ("SUB", 0.5)],
            id="add_before",
        ),
        pytest.param(
            {"action": "add", "category": "DFO", "quantile": 0.5},
            [("BIT", 0.05), ("BIT", 0.95), ("NG", 0.5), ("SUB", 0.5), ("DFO", 0.5)],
            id="add_new_category",
        ),
        pytest.param(
            {"action": "remove", "category": "NG", "quantile": 0.5},
            [("BIT", 0.05), ("BIT", 0.95), ("SUB", 0.5)],
            id="remove",
        ),
        pytest.param(
            {
                "action": "change",
                "category": "BIT",
                "quantile": 0.05,
                "changes": {"quantile": 0.99},
            },
            [("BIT", 0.95), ("BIT", 0.99), ("NG", 0.5), ("SUB", 0.5)],
            id="change_order",
        ),
        pytest.param(
            {
                "action": "change",
                "category": "NG",
                "quantile": 0.5,
                "changes": {"quantile": 0.6},
            },
            [("BIT", 0.05), ("BIT", 0.95), ("NG", 0.6), ("SUB", 0.5)],
            id="change_only_row_in_category",
        ),
        pytest.param(
            {
                "action": "change",
                "category": "NG",
                "quantile": 0.1,
                "changes": {"quantile": 0.6},
            },
            [("BIT", 0.05), ("BIT", 0.95), ("NG", 0.5), ("SUB", 0.5)],
            id="change_missing_row",
        ),
    ],
)
def test_edit_constraint_rows_order(edit, expected):
    rows = qt.edit_constraint_rows(CONSTRAINT_ROWS, edit)
    assert [(row["category"], row["quantile"]) for row in rows] == expected
    assert len(CONSTRAINT_ROWS) == 4  # The original doesn't change.


def test_edit_constraint_rows_values():
    """Edits find the right row, even if its number is out of date."""
    rows = [
        {"quantile": 0.5, "min_value": 1.0, "max_value": 8.0},
        {"quantile": 0.5, "min_value": 2.0, "max_value": 9.0},
    ]
    edit = {"action": "change", "quantile": 0.5, "changes": {"min_value": 3.0}}
    assert qt.edit_constraint_rows(rows, edit | {"row": 1}) == [
        rows[0],
        {"quantile": 0.5, "min_value": 3.0, "max_value": 9.0},
    ]
    assert qt.edit_constraint_rows(rows, edit | {"row": 7})[0]["min_value"] == 3.0
    # Adding a row that already exists changes it instead.
    added = qt.edit_constraint_rows(rows[:1], edit | {"action": "add", "row": None})
    assert added == [{"quantile": 0.5, "min_value": 3.0, "max_value": 8.0}]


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


def test_read_human_schema(tmp_path):
    """Models are defined in the file of the table that they're based on."""
    table_dir = tmp_path / "models" / "pudl" / "eia" / "out_eia__fuel"
    table_dir.mkdir(parents=True)
    (table_dir / "validate_eia__fuel.sql").touch()
    path, text = qt.read_human_schema("out_eia__fuel", tmp_path)
    assert path == (
        tmp_path / "schema_inputs/pudl/eia/out_eia__fuel" / "schema.human.yml"
    )
    assert yaml.safe_load(text) == {
        "sources": [{"name": "pudl", "tables": [{"name": "out_eia__fuel"}]}]
    }
    path.parent.mkdir(parents=True)
    path.write_text("version: 2")
    assert qt.read_human_schema("validate_eia__fuel", tmp_path) == (path, "version: 2")
    with pytest.raises(FileNotFoundError, match="No dbt schema"):
        qt.read_human_schema("out_eia__missing", tmp_path)


def test_name_quantile_tests():
    """Tests without a name are numbered by their position in the file."""
    tests = [
        qt.QuantileTest(
            table="t",
            column="c",
            name=name,
            constraints={None: [{"quantile": 0.5, **limits}]},
        )
        for name, limits in (
            ("a", {"min_value": 1}),
            (None, {"min_value": 2}),
            (None, {"min_value": 3}),
        )
    ]
    named = qt.name_quantile_tests(tests)
    assert list(named) == ["a", "Unnamed test 2", "Unnamed test 3"]
    assert list(named.values()) == tests
