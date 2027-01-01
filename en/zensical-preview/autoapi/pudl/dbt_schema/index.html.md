# `pudl.dbt_schema`

Define dbt schema types and merging logic.

We generate dbt schema.yml files by translating our metadata into schema.yml format, then applying human-sourced patches to the auto-generated schemas.

## `_DESCRIPTION_WRAP_WIDTH = 88`

## `_NormalizedDataTests = Annotated[list | None, BeforeValidator(_normalize_data_tests_field)]`

## `_NormalizedDescription = Annotated[str | None, BeforeValidator(_normalize_description_field)]`

## `DbtColumn`

Bases: `BaseModel`

Define yaml structure of a dbt column.

### `data_tests = None`

### `description = None`

### `meta = None`

### `model_config = ConfigDict(extra='forbid')`

### `name`

### `tags = None`

## `DbtSchema`

Bases: `BaseModel`

Define basic structure of a dbt models yaml file.

### `model_config = ConfigDict(extra='forbid')`

### `models = None`

### `sources = None`

### `version = 2`

### `from_table_name(table_name)`

Construct configuration defining table from PUDL metadata.

### `from_yaml(schema_path)`

Load a DbtSchema object from a YAML file.

### `to_yaml(schema_path)`

Write DbtSchema object to YAML file.

### `validate_humanity()`

Make sure the human schema matches expectations.

We expect that all human overrides on source tables are data tests or column-level data tests. We allow the 'name' field so we can match human tables/columns with machine ones.

We do not have any expectations about model definitions since those are human-only.

## `DbtSource`

Bases: `BaseModel`

Define basic dbt yml structure to add a pudl table as a dbt source.

### `description = None`

### `meta = None`

### `model_config = ConfigDict(extra='forbid')`

### `name = 'pudl'`

### `tables = None`

## `DbtTable`

Bases: `BaseModel`

Define yaml structure of a dbt table.

### `columns = None`

### `config = None`

### `data_tests = None`

### `description = None`

### `meta = None`

### `model_config = ConfigDict(extra='forbid')`

### `name`

### `tags = None`

### `from_table_name(table_name)`

Construct configuration defining table from PUDL metadata.

## `_LiteralStr`

Bases: `str`

Marker subclass telling the dumper to use YAML literal block style (`|`).

Only used for `description` fields that we've re-wrapped ourselves, so they read as human-friendly paragraphs on disk instead of one giant line. Everything else (regexes, SQL snippets, argument lists) is left completely alone, since forcing a global line width in the dumper risks reflowing content where whitespace is significant.

## `_foreign_key_data_tests(resource)`

Build `foreign_key` data test entries for a resource's outgoing FKs.

One entry per foreign key relationship declared on the resource, in declaration order, so regenerating a table's schema.yml produces a stable diff.

## `_normalize_data_tests_field(value)`

## `_normalize_description_field(value)`

## `_normalize_descriptions(obj)`

Recursively collapse whitespace in every `description` field.

Normalizing whitespace at parse time reduces spurious diffs and round trip errors, treating all whitespace as semantically identical.

The `description` fields show up in two places: the typed `description` field on `DbtColumn`/`DbtTable`/`DbtSource`, and nested inside arbitrary `data_tests` entries which are untyped `list` content that pydantic doesn't otherwise inspect. This function is used as a validator for both.

## `_normalize_whitespace(text)`

Collapse all whitespace (including blank lines) to single spaces.

## `_prettier_yaml_dumps(yaml_contents)`

Dump YAML to string that Prettier likes.

## `_wrap_description(text)`

Re-wrap a description string to short lines, for readability on disk.

A description may already contain embedded newlines (e.g. from a blank line in a folded YAML block scalar, or from a previous pass of this same function). We preserve that line structure and only wrap the text *within* each line, so we don't invent new paragraph breaks the human didn't write. We use block style whenever the result spans multiple lines -- including when wrapping made no change to an already-wrapped multi-line value -- since a bare multi-line `str` would otherwise fall back to an ugly quoted flow scalar. Single-line results are left as a plain string so short descriptions keep their current compact `description: ...` formatting.

## `_wrap_descriptions(obj)`

Recursively re-wrap every `description` field in a dumped schema dict.

## `merge_by_name(machine_elements, human_elements, merger, element_factory)`

Perform a generic merge of two lists of dbt elements, matching by name.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `machine_elements` | `list` | can be empty list. | *required* |
| `human_elements` | `list` | can be empty list. | *required* |
| `merger` | `Callable` | callable that takes two elements of the same dbt type (source, table, column) and returns a new element that is the merged version. | *required* |
| `element_factory` | `Callable` | callable that takes the element name and returns an empty instance - used if e.g. the human element doesn't exist. | *required* |

## `merge_column(machine_column, human_column)`

Merge two DbtColumns by applying human-column as a patch on top of machine-column.

Returns a deep copy of the machine column to avoid aliasing, updating with data tests as the merge of the data tests of the machine and human columns.

Does **not** update any other attributes (descriptions, etc.).

## `merge_columns_by_name(machine_columns, human_columns)`

Match machine/human columns by name, then merge them.

## `merge_schema(machine_schema, human_schema)`

Merge two DbtSchemas by applying human-schema as a patch on top of machine-schema.

Empty merged sources will be stored in the DbtSchema model as None to avoid serializing them.

## `merge_source(machine_source, human_source)`

Merge two DbtSources by applying human-source as a patch on top of machine-source.

Returns a deep copy of the machine source to avoid aliasing, updating with tables as the merge of the tables of the machine and human sources.

## `merge_sources_by_name(machine_sources, human_sources)`

Match machine/human sources by name, then merge them.

## `merge_table(machine_table, human_table)`

Merge two DbtTables by applying human-table as a patch on top of machine-table.

Returns a deep copy of the machine table to avoid aliasing, updating with columns and table-level data tests as the merge of the respective machine and human data.

## `merge_tables_by_name(machine_tables, human_tables)`

Match machine/human tables by name, then merge them.
