"""Unit tests for pudl.validate.quantile_tests."""

import os
import subprocess  # noqa: S404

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


SCHEMA_YAML = """\
sources:
  - name: pudl
    tables:
      - name: fuel
        data_tests:
          - expect_columns_not_all_null
        columns:
          - name: heat
            data_tests:
              - not_null
              # Comments should survive.
              - expect_quantile_constraints:
                  name: fuel__heat__fuel__quantiles
                  arguments:
                    weight_column: units
                    group_by: fuel
                    constraints:
                      BIT:
                        - quantile: 0.5
                          min_value: 20.0
                          max_value: 26.0

              # This comment is about the next test.
              - expect_quantile_constraints:
                  name: fuel__heat__quantiles
                  description: |-
                    A long description that takes up more than one line in the file, because it has
                    a lot to say.
                  arguments:
                    constraints:
                      - quantile: 0.95
                        max_value: 30.0 # Why 30?
          - name: units
            data_tests:
              - not_null
models:
  - name: validate_fuel
    columns:
      - name: double_heat
"""


@pytest.fixture
def heat_tests() -> list[qt.QuantileTest]:
    return qt._get_quantile_tests(yaml.safe_load(SCHEMA_YAML))


def test_replace_quantile_test(heat_tests):
    """Changing a bound changes only that line, and preserves comments elsewhere."""
    original, other = heat_tests
    changed = original.model_copy(deep=True)
    changed.constraints["BIT"][0].max_value = 27.5
    updated = qt.update_quantile_test_yaml(SCHEMA_YAML, changed, original)
    assert updated == SCHEMA_YAML.replace("max_value: 26.0", "max_value: 27.5")
    # Replace the second one too, now that the file has changed.
    changed = other.model_copy(update={"description": "Short."})
    updated = qt.update_quantile_test_yaml(updated, changed, other)
    assert qt._get_quantile_tests(yaml.safe_load(updated))[1] == changed
    assert "# This comment is about the next test." in updated
    # Nothing to do.
    assert qt.update_quantile_test_yaml(SCHEMA_YAML, original, original) == SCHEMA_YAML


@pytest.mark.parametrize(
    "description",
    [
        "Short.",
        'Punctuation: it\'s "quoted" # and not a comment',
        "Long enough that it has to be wrapped when it is saved. " * 5,
        "Two lines.\nThis is the second one.\n",
        "Two paragraphs.\n\n" + "The second one is longer than the first. " * 5,
    ],
)
def test_save_descriptions(heat_tests, description):
    """Descriptions may be wrapped when they're saved, but their text is unchanged."""
    original = heat_tests[0]
    metadata = qt.CategoryMetadata.model_validate(
        {
            "description": description,
            "provenance": {"source": "programmatic", "edited": True},
        }
    )
    changed = original.model_copy(
        update={"description": description, "category_metadata": {"BIT": metadata}}
    )
    updated = qt.update_quantile_test_yaml(SCHEMA_YAML, changed, original)
    saved = qt._get_quantile_tests(yaml.safe_load(updated))[0]
    # Each paragraph is a single line when we read it.
    paragraphs = [" ".join(p.split()) for p in description.split("\n\n")]
    assert saved.description == "\n\n".join(paragraphs)
    assert saved.category_metadata["BIT"].description == saved.description
    assert saved.category_metadata["BIT"].provenance == metadata.provenance
    assert saved.constraints == original.constraints


@pytest.mark.parametrize(
    "table,column",
    [
        ("fuel", "heat"),  # Already has quantile tests
        ("fuel", "units"),  # Has other tests
        ("fuel", "year"),  # Not in the file yet
        ("validate_fuel", "double_heat"),  # Has no tests
    ],
)
def test_add_quantile_test(heat_tests, table, column):
    new = qt.QuantileTest(
        table=table,
        column=column,
        name="new_quantiles",
        constraints={None: [qt.QuantileConstraint(quantile=0.5, min_value=1.0)]},
    )
    updated = qt.update_quantile_test_yaml(SCHEMA_YAML, new)
    tests = qt._get_quantile_tests(yaml.safe_load(updated))
    assert len(tests) == 3
    assert new in tests
    # All of the original lines are still there, in the same order.
    remaining = iter(updated.splitlines())
    assert all(line in remaining for line in SCHEMA_YAML.splitlines())


def test_add_quantile_test_without_columns():
    schema_yaml = "sources:\n  - name: pudl\n    tables:\n      - name: fuel\n"
    new = qt.QuantileTest(
        table="fuel",
        column="heat",
        constraints={None: [qt.QuantileConstraint(quantile=0.5, min_value=1.0)]},
    )
    updated = qt.update_quantile_test_yaml(schema_yaml, new)
    assert qt._get_quantile_tests(yaml.safe_load(updated)) == [new]


def test_update_quantile_test_errors(heat_tests):
    original, other = heat_tests
    with pytest.raises(ValueError, match="already a quantile test named"):
        qt.update_quantile_test_yaml(
            SCHEMA_YAML, original.model_copy(update={"name": other.name}), original
        )
    stale = original.model_copy(update={"weight_column": "something_else"})
    with pytest.raises(KeyError, match="changed since it was read"):
        qt.update_quantile_test_yaml(SCHEMA_YAML, original, stale)
    with pytest.raises(KeyError, match="not in this schema file"):
        qt.update_quantile_test_yaml(
            SCHEMA_YAML, original.model_copy(update={"table": "gas", "name": "new"})
        )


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
    for path, path_tests in tests.items():
        schema = yaml.safe_load(path.read_text())
        assert qt._drop_quantile_tests(schema) != schema
        for test in path_tests:
            definition = test.to_dbt()
            assert qt.QuantileTest.from_dbt(test.table, test.column, definition) == test


def test_find_uncommitted_quantile_tests(tmp_path, mocker):
    """Find new and changed tests, whether or not they're staged."""
    # When git runs our tests in a hook, it sets variables that point to this repository.
    # They have to be removed, or else this would make commits here.
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env["GIT_CONFIG_GLOBAL"] = os.devnull
    mocker.patch.dict(os.environ, env, clear=True)

    def git(*args):
        identity = ["-c", "user.name=test", "-c", "user.email=test@example.com"]
        command = ["git", *identity, *args]
        subprocess.run(command, cwd=tmp_path, check=True)  # noqa: S603

    def uncommitted():
        return [t.name for t in qt.find_uncommitted_quantile_tests(tmp_path / "dbt")]

    old = tmp_path / "dbt/schema_inputs/pudl/eia/fuel/schema.human.yml"
    new = tmp_path / "dbt/schema_inputs/pudl/eia/new/schema.human.yml"
    other = tmp_path / "dbt/schema_inputs/pudl/eia/other/schema.human.yml"
    for path in (old, new, other):
        path.parent.mkdir(parents=True)
    old.write_text(SCHEMA_YAML)
    other.write_text(SCHEMA_YAML)
    git("init", "--quiet")
    git("add", ".")
    git("commit", "--quiet", "--no-verify", "--message", "Add tests")
    assert uncommitted() == []

    old.write_text(SCHEMA_YAML.replace("max_value: 26.0", "max_value: 27.0"))
    other.unlink()
    assert uncommitted() == ["fuel__heat__fuel__quantiles"]
    new.write_text(SCHEMA_YAML)
    both = ["fuel__heat__fuel__quantiles", "fuel__heat__quantiles"]
    assert uncommitted() == [both[0], *both]
    git("add", ".")
    assert uncommitted() == [both[0], *both]
    git("commit", "--quiet", "--no-verify", "--message", "Change tests")
    assert uncommitted() == []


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
