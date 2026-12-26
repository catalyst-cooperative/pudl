"""Check that the custom names we give to dbt data tests are unique."""

from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml

from pudl.validate.dbt import PUDL_DBT_PATH


def _custom_test_names(schema: Any) -> Iterator[str]:
    """Find the ``name`` of every data test that has one, anywhere in a dbt schema."""
    if isinstance(schema, dict):
        for data_test in schema.get("data_tests") or []:
            if isinstance(data_test, dict):
                for config in data_test.values():
                    if isinstance(config, dict) and "name" in config:
                        yield config["name"]
        for value in schema.values():
            yield from _custom_test_names(value)
    elif isinstance(schema, list):
        for item in schema:
            yield from _custom_test_names(item)


def _duplicate_test_names(schema_paths: list[Path]) -> list[str]:
    """Find custom data test names that are used more than once across all schemas."""
    counts = Counter(
        name
        for path in schema_paths
        for name in _custom_test_names(yaml.safe_load(path.read_text()))
    )
    return sorted(name for name, count in counts.items() if count > 1)


def test_dbt_test_names_are_unique():
    """Custom data test names must be unique, since dbt doesn't check this itself.

    When two tests have the same name, dbt runs both of them, but there's no way to
    tell which one failed, or to select only one of them.
    """
    schema_paths = sorted((PUDL_DBT_PATH / "models").glob("**/*.yml"))
    assert schema_paths
    duplicates = _duplicate_test_names(schema_paths)
    assert not duplicates, (
        "These dbt test names are used more than once. Rename them in "
        f"schema.human.yml and regenerate schema.yml: {duplicates}"
    )


SOURCE_SCHEMA = """
sources:
  - name: pudl
    tables:
      - name: table_a
        data_tests:
          - expect_columns_not_all_null
          - check_row_counts_per_partition:
              name: {table_test}
        columns:
          - name: col
            data_tests:
              - not_null
              - expect_quantile_constraints:
                  name: {column_test}
              - expect_quantile_constraints:
                  arguments: {{}}
"""

MODEL_SCHEMA = """
models:
  - name: table_b
    columns:
      - name: col
        data_tests:
          - expect_quantile_constraints:
              name: {column_test}
"""


@pytest.mark.parametrize(
    ["table_test", "source_column_test", "model_column_test", "expected"],
    [
        pytest.param("a", "b", "c", [], id="unique"),
        pytest.param("a", "a", "c", ["a"], id="same_table"),
        pytest.param("a", "b", "b", ["b"], id="different_files"),
    ],
)
def test_duplicate_test_names(
    tmp_path, table_test, source_column_test, model_column_test, expected
):
    """Duplicates should be found within a file and between files."""
    source_path = tmp_path / "source.yml"
    source_path.write_text(
        SOURCE_SCHEMA.format(table_test=table_test, column_test=source_column_test)
    )
    model_path = tmp_path / "model.yml"
    model_path.write_text(MODEL_SCHEMA.format(column_test=model_column_test))
    assert _duplicate_test_names([source_path, model_path]) == expected
