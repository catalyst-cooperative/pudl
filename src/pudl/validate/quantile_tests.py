"""How our ``expect_quantile_constraints`` dbt tests are written.

The models define what a valid test looks like. None of this looks at the data that gets
tested.
"""

import copy
import re
import subprocess  # noqa: S404
from collections.abc import Iterable
from pathlib import Path
from typing import Annotated, Any, Literal

import yaml
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from pudl.dbt_schema import _prettier_yaml_dumps

QUANTILE_TEST = "expect_quantile_constraints"
"""The name of the generic dbt test that checks weighted quantiles."""


def _unwrap_description(description: str | None) -> str | None:
    """Undo the line wrapping that's added when a description is saved.

    Blank lines still separate paragraphs.
    """
    paragraphs = re.split(r"\n\s*\n", (description or "").strip())
    return "\n\n".join(" ".join(p.split()) for p in paragraphs) or None


Description = Annotated[str | None, AfterValidator(_unwrap_description)]


class QuantileConstraint(BaseModel):
    """The range of values that we expect one quantile of a distribution to have."""

    model_config = ConfigDict(extra="forbid")

    # These are strict because the SQL ignores limits that are quoted in the YAML.
    quantile: float = Field(ge=0, le=1, strict=True)
    min_value: float | None = Field(default=None, strict=True)
    max_value: float | None = Field(default=None, strict=True)

    @model_validator(mode="after")
    def check_bounds(self):
        """There has to be something to check, and it has to be possible to pass."""
        if self.min_value is None and self.max_value is None:
            raise ValueError(
                f"Quantile {self.quantile} needs a min_value, a max_value, or both."
            )
        if (
            self.min_value is not None
            and self.max_value is not None
            and self.min_value > self.max_value
        ):
            raise ValueError(
                f"Quantile {self.quantile} has a min_value ({self.min_value}) that's "
                f"greater than its max_value ({self.max_value})."
            )
        return self


class Provenance(BaseModel):
    """Where some quantile constraints came from, if we know."""

    model_config = ConfigDict(extra="forbid")

    source: Literal["manual", "programmatic", "llm"]
    model: str | None = None
    """ID of the LLM that wrote the constraints."""
    skill_version: str | None = None
    """When the skill that the LLM used was last committed. None if it didn't use it."""
    edited: bool = False
    """Whether someone has changed the constraints since they were generated."""

    @model_validator(mode="after")
    def check_source(self):
        """Only an LLM has a model and a skill, and we always want to know the model."""
        if self.source == "llm" and not self.model:
            raise ValueError("Constraints from an llm need the ID of the model.")
        if self.source != "llm" and (self.model or self.skill_version):
            raise ValueError("Only an llm can have a model or skill_version.")
        if self.source == "manual" and self.edited:
            raise ValueError("Only generated constraints can be marked as edited.")
        return self


class CategoryMetadata(BaseModel):
    """Information about the constraints on one category, for people to read."""

    model_config = ConfigDict(extra="forbid")

    description: Description = None
    provenance: Provenance | None = None


def split_metadata(contents: list | dict) -> tuple[dict, dict]:
    """Separate the constraints in a dbt schema file from each category's metadata.

    Returns:
        The list of constraints on each category, and the metadata of the ones that have
        any. If there aren't any categories, the only key is None.
    """
    if not isinstance(contents, dict):
        return {None: contents}, {}
    constraints, category_metadata = {}, {}
    for category, value in contents.items():
        if isinstance(value, dict):
            metadata = dict(value)
            constraints[category] = metadata.pop("quantiles", [])
            category_metadata[category] = metadata
        else:
            constraints[category] = value
    return constraints, category_metadata


class QuantileTest(BaseModel):
    """One ``expect_quantile_constraints`` test, as defined in ``schema.human.yml``.

    ``constraints`` maps each category to its list of constraints. If there's no
    ``group_by``, the only key is ``None``. In the file, a category can also have
    metadata, which we keep separately in ``category_metadata``.
    """

    model_config = ConfigDict(extra="forbid")

    table: str
    """The table or dbt model whose column is being tested."""
    column: str
    name: str | None = None
    description: Description = None
    config: dict[str, Any] | None = None
    weight_column: str | None = None
    row_condition: str | None = None
    group_by: str | None = None
    constraints: dict[str | None, list[QuantileConstraint]]
    category_metadata: dict[str, CategoryMetadata] = Field(default_factory=dict)

    @model_validator(mode="after")
    def check_categories(self):
        """Categories only make sense if we know which column they're in."""
        if not self.constraints or not all(self.constraints.values()):
            raise ValueError("A quantile test needs at least one constraint.")
        if self.group_by is None and set(self.constraints) != {None}:
            raise ValueError("Constraints have categories but no group_by.")
        if self.group_by is not None and None in self.constraints:
            raise ValueError(f"Every constraint needs a category from {self.group_by}.")
        if unknown := set(self.category_metadata) - set(self.constraints):
            raise ValueError(f"Categories have metadata but no constraints: {unknown}")
        return self

    @model_validator(mode="after")
    def check_provenance(self):
        """The provenance of a whole test is in its dbt config."""
        if provenance := ((self.config or {}).get("meta") or {}).get("provenance"):
            Provenance.model_validate(provenance)
        return self

    @classmethod
    def from_dbt(cls, table: str, column: str, definition: dict) -> QuantileTest:
        """Interpret the contents of a test in a dbt schema file."""
        arguments = dict(definition["arguments"])
        constraints, category_metadata = split_metadata(arguments.pop("constraints"))
        other = {k: v for k, v in definition.items() if k != "arguments"}
        return cls.model_validate(
            {
                "table": table,
                "column": column,
                "constraints": constraints,
                "category_metadata": category_metadata,
                **other,
                **arguments,
            }
        )

    def to_dbt(self) -> dict[str, Any]:
        """Convert to the contents of a test in a dbt schema file."""
        constraints = {}
        for category, category_constraints in self.constraints.items():
            contents = [c.model_dump(exclude_none=True) for c in category_constraints]
            if category in self.category_metadata:
                metadata = self.category_metadata[category]
                if metadata := metadata.model_dump(exclude_defaults=True):
                    contents = {**metadata, "quantiles": contents}
            constraints[category] = contents
        arguments = {
            "weight_column": self.weight_column,
            "row_condition": self.row_condition,
            "group_by": self.group_by,
            "constraints": constraints if self.group_by else constraints[None],
        }
        definition = {
            "name": self.name,
            "description": self.description,
            "config": self.config,
            "arguments": {k: v for k, v in arguments.items() if v is not None},
        }
        return {k: v for k, v in definition.items() if v is not None}


def _iter_dbt_tables(schema: dict | None):
    """Iterate over all the source tables and models in a dbt schema."""
    for source in (schema or {}).get("sources") or []:
        yield from source.get("tables") or []
    yield from (schema or {}).get("models") or []


def _get_quantile_tests(schema: dict | None) -> list[QuantileTest]:
    return [
        QuantileTest.from_dbt(table["name"], column["name"], data_test[QUANTILE_TEST])
        for table in _iter_dbt_tables(schema)
        for column in table.get("columns") or []
        for data_test in column.get("data_tests") or []
        if isinstance(data_test, dict) and QUANTILE_TEST in data_test
    ]


def load_quantile_tests(dbt_root: Path) -> dict[Path, list[QuantileTest]]:
    """Read all of our quantile tests, organized by the file that defines them."""
    tests = {}
    for path in sorted((dbt_root / "schema_inputs").glob("**/schema.human.yml")):
        text = path.read_text()
        # Parsing YAML is slow, and most tables don't have any quantile tests.
        if QUANTILE_TEST in text:
            tests[path] = _get_quantile_tests(yaml.safe_load(text))
    return tests


def name_quantile_tests(tests: Iterable[QuantileTest]) -> dict[str, QuantileTest]:
    """Get the name of each test, or make one up if it doesn't have one.

    Args:
        tests: All of the tests from one file, in order.
    """
    return {
        test.name or f"Unnamed test {i}": test for i, test in enumerate(tests, start=1)
    }


def find_uncommitted_quantile_tests(dbt_root: Path) -> list[QuantileTest]:
    """Find the saved quantile tests that differ from the last git commit.

    This includes new tests, and tests that have been staged. It doesn't include tests
    that have been deleted.
    """

    def git(*args: str, check: bool = True) -> str:
        return subprocess.run(  # noqa: S603
            ["git", *args],  # noqa: S607
            cwd=dbt_root,
            check=check,
            capture_output=True,
            text=True,
        ).stdout

    # All paths are relative to dbt_root.
    files = git("diff", "HEAD", "--relative", "--name-only", "--diff-filter=d", "-z")
    files += git("ls-files", "--others", "--exclude-standard", "-z")
    uncommitted = []
    for file in sorted(set(files.split("\0"))):
        if not re.fullmatch(r"schema_inputs/(.+/)?schema\.human\.yml", file):
            continue
        # A new file has no committed version, which is an error that means it's empty.
        old = _get_quantile_tests(
            yaml.safe_load(git("show", f"HEAD:./{file}", check=False))
        )
        new = _get_quantile_tests(yaml.safe_load((dbt_root / file).read_text()))
        uncommitted += [test for test in new if test not in old]
    return uncommitted


def edit_constraint_rows(rows: list[dict], edit: dict) -> list[dict]:
    """Add, change, or remove one row in a table of quantile constraints.

    Args:
        rows: The table, with one dictionary for each constraint. They have the same keys
            as :class:`QuantileConstraint`, and a ``category`` if there are categories.
        edit: What to do, with these keys:

            - ``action``: "add", "change" or "remove".
            - ``category`` and ``quantile``: Which constraint to edit. If the quantile is
              being changed, this is the old one.
            - ``row``: The constraint's position in the table when the user edited it, or
              None if it wasn't known. This is only necessary to tell apart constraints that
              have the same category and quantile, because it may be out of date.
            - ``changes``: The new values, if there are any.

    Returns:
        A new table. Each category's rows stay together, and new rows and rows that have a
        new quantile are placed so that quantiles go from low to high. If the constraint
        doesn't exist anymore, nothing changes.
    """
    rows = [dict(row) for row in rows]
    category = edit.get("category")
    matches = [
        i
        for i, row in enumerate(rows)
        if row.get("category") == category and row["quantile"] == edit["quantile"]
    ]
    changes = edit.get("changes", {})
    position = len(rows)
    if matches:
        position = edit["row"] if edit.get("row") in matches else matches[0]
        if edit["action"] == "remove":
            del rows[position]
            return rows
        rows[position].update(changes)
        if changes.get("quantile", edit["quantile"]) == edit["quantile"]:
            return rows
        new_row = rows.pop(position)
    elif edit["action"] == "add":
        new_row = {"quantile": edit["quantile"], **changes}
        if category is not None:
            new_row["category"] = category
    else:
        return rows

    same_category = [i for i, row in enumerate(rows) if row.get("category") == category]
    lower = [
        i for i in same_category if (rows[i]["quantile"] or 0) <= new_row["quantile"]
    ]
    if lower:
        position = lower[-1] + 1
    elif same_category:
        position = same_category[0]
    # Otherwise, it's the category's only row, so it stays put or goes at the end.
    rows.insert(position, new_row)
    return rows


def _node_lines(node: yaml.Node) -> tuple[int, int]:
    """Find the first line of a YAML node, and the line after its last line.

    PyYAML says that a block collection ends where the next token starts, which may be
    after some blank lines or comments, so look at the last scalar inside of it.
    """
    last = node
    while isinstance(last, yaml.CollectionNode) and last.value and not last.flow_style:
        last = last.value[-1]
        if isinstance(last, tuple):  # The key and value of a mapping
            last = last[1]
    end = last.end_mark
    return node.start_mark.line, end.line + (1 if end.column > 0 else 0)


def _get_yaml_value(node: yaml.Node, key: str) -> yaml.Node | None:
    """Get the node for the value of one key in a YAML mapping."""
    return next((value for name, value in node.value if name.value == key), None)


def _get_yaml_named_item(node: yaml.Node | None, name: str) -> yaml.Node | None:
    """Get the node for the item in a YAML list which has a given ``name``."""
    for item in node.value if node is not None else []:
        if (value := _get_yaml_value(item, "name")) is not None and value.value == name:
            return item
    return None


def _find_yaml_table(root: yaml.Node, table: str) -> yaml.Node:
    """Get the node for a source table or model in a dbt schema file."""
    sources = _get_yaml_value(root, "sources")
    table_lists = [
        _get_yaml_value(source, "tables")
        for source in (sources.value if sources else [])
    ]
    for tables in [*table_lists, _get_yaml_value(root, "models")]:
        if (node := _get_yaml_named_item(tables, table)) is not None:
            return node
    raise KeyError(f"{table} is not in this schema file.")


def _locate_quantile_test(
    schema_yaml: str, test: QuantileTest, position: int | None
) -> tuple[int, int, int, Any]:
    """Figure out where in a schema file to write a quantile test.

    Args:
        schema_yaml: The current contents of the file.
        test: The test to be written.
        position: Which of the column's existing quantile tests to replace. If None, add
            a new test.

    Returns:
        The range of lines to replace, how far to indent the new lines, and a function
        that wraps the test in whichever of its parents don't exist yet.
    """
    root = yaml.compose(schema_yaml, yaml.SafeLoader)
    if root is None:
        raise KeyError(f"{test.table} is not in this schema file, which is empty.")
    table = _find_yaml_table(root, test.table)
    columns = _get_yaml_value(table, "columns")
    column = _get_yaml_named_item(columns, test.column)
    data_tests = _get_yaml_value(column, "data_tests") if column else None

    if position is not None and data_tests is not None:
        quantile_nodes = [
            node
            for node in data_tests.value
            if isinstance(node, yaml.MappingNode)
            and _get_yaml_value(node, QUANTILE_TEST) is not None
        ]
        start, end = _node_lines(quantile_nodes[position])
        return start, end, data_tests.start_mark.column, lambda x: x

    # Append to the innermost element that already exists.
    if data_tests is not None:
        parent, wrap = data_tests, lambda x: x
    elif column is not None:
        parent, wrap = column, lambda x: {"data_tests": x}
    elif columns is not None:
        parent, wrap = columns, lambda x: [{"name": test.column, "data_tests": x}]
    else:
        parent = table
        wrap = lambda x: {"columns": [{"name": test.column, "data_tests": x}]}  # noqa: E731
    end = _node_lines(parent)[1]
    return end, end, parent.start_mark.column, wrap


def update_quantile_test_yaml(
    schema_yaml: str, test: QuantileTest, original: QuantileTest | None = None
) -> str:
    """Add or replace one quantile test in the text of a ``schema.human.yml`` file.

    These files are edited by people and contain comments, so change only the lines that
    define the test, rather than parsing and then rewriting the whole file.

    Args:
        schema_yaml: The current contents of the file.
        test: The new definition of the test.
        original: The existing test to replace. If None, add a new test.

    Returns:
        The new contents of the file.

    Raises:
        KeyError: If the table, or the original test, is not in the file.
        ValueError: If another test in the file already has the same name.
    """
    if test == original:
        return schema_yaml
    old_schema = yaml.safe_load(schema_yaml)
    expected = _get_quantile_tests(old_schema)
    if original is not None and original not in expected:
        raise KeyError(
            f"{original.name} isn't in the file, or was changed since it was read."
        )
    others = [t for t in expected if t != original]
    if test.name is not None and test.name in {t.name for t in others}:
        raise ValueError(f"There's already a quantile test named {test.name}.")

    position = None
    if original is None:
        expected.append(test)
    else:
        if (original.table, original.column) != (test.table, test.column):
            raise ValueError("Can't move a test to a different table or column.")
        position = [
            t for t in expected if (t.table, t.column) == (test.table, test.column)
        ].index(original)
        expected[expected.index(original)] = test

    start, end, indent, wrap = _locate_quantile_test(schema_yaml, test, position)
    new_lines = [
        " " * indent + line if line.strip() else line
        for line in _prettier_yaml_dumps(
            wrap([{QUANTILE_TEST: test.to_dbt()}])
        ).splitlines(keepends=True)
    ]
    lines = schema_yaml.splitlines(keepends=True)
    if not lines[-1].endswith("\n"):
        lines[-1] += "\n"
    new_yaml = "".join([*lines[:start], *new_lines, *lines[end:]])

    # Make sure that we changed this test and nothing else.
    new_schema = yaml.safe_load(new_yaml)
    actual = _get_quantile_tests(new_schema)
    if sorted(map(_describe_test, actual)) != sorted(
        map(_describe_test, expected)
    ) or _drop_quantile_tests(old_schema) != _drop_quantile_tests(new_schema):
        raise AssertionError(f"Failed to update {test.name} without other changes.")
    return new_yaml


def _describe_test(test: QuantileTest) -> str:
    """Get a string for comparing tests, which ignores how descriptions are wrapped."""
    data = test.model_dump()
    data["category_metadata"] = {
        category: metadata.model_dump()
        for category, metadata in sorted(test.category_metadata.items())
        if metadata != CategoryMetadata()
    }
    for item in [data, *data["category_metadata"].values()]:
        item["description"] = " ".join((item["description"] or "").split())
    return repr(data)


def _drop_quantile_tests(schema: dict) -> dict:
    """Remove quantile tests from a schema, and columns that have no other content."""
    schema = copy.deepcopy(schema)
    for table in _iter_dbt_tables(schema):
        columns = table.pop("columns", None) or []
        for column in columns:
            column["data_tests"] = [
                t
                for t in column.get("data_tests") or []
                if not (isinstance(t, dict) and QUANTILE_TEST in t)
            ]
        table["columns"] = [
            c for c in columns if set(c) != {"name", "data_tests"} or c["data_tests"]
        ]
    return schema


def read_human_schema(table: str, dbt_root: Path) -> tuple[Path, str]:
    """Find and read the ``schema.human.yml`` file for a PUDL table or dbt model.

    Returns:
        The path to the file, and its contents. If it doesn't exist yet, the contents
        are a minimal schema that a test can be added to.
    """
    models = dbt_root / "models"
    if not (matches := [*models.glob(f"*/*/{table}"), *models.glob(f"**/{table}.sql")]):
        raise FileNotFoundError(f"No dbt schema found for {table}.")
    table_dir = matches[0] if matches[0].is_dir() else matches[0].parent
    relative_dir = table_dir.relative_to(models)
    path = dbt_root / "schema_inputs" / relative_dir / "schema.human.yml"
    if path.exists() and (text := path.read_text()).strip():
        return path, text
    source = {"name": relative_dir.parts[0], "tables": [{"name": table_dir.name}]}
    return path, _prettier_yaml_dumps({"sources": [source]})
