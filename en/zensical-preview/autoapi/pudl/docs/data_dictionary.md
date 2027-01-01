# `pudl.docs.data_dictionary`

Generate the PUDL data dictionary pages.

## `CODES_PAGE = 'data_dictionaries/codes_and_labels.md'`

## `USAGE_WARNINGS_PAGE = 'data_dictionaries/usage_warnings.md'`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_code_table(encoder)`

Collect what the code tables page says about one table.

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If the encoder isn't named for one of the PUDL tables. |

## `codes_to_md(docs_dir=PUDL_DOCS_PATH)`

Write a page listing the codes and labels in every code table.

A table with non-standard codes that PUDL replaces also lists the replacements.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_dir` | `Path` | The documentation source directory. | `PUDL_DOCS_PATH` |

## `data_dictionary_to_md(docs_dir=PUDL_DOCS_PATH)`

Write the data dictionary, covering every table we publish.

The columns of each table are sorted by name.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_dir` | `Path` | The documentation source directory. | `PUDL_DOCS_PATH` |

## `package_to_md(package, docs_dir, path)`

Write a page documenting every table in a data package.

The caller controls which tables are included and how their columns are ordered by what it puts in `package`. Tables appear in the order given by [`Package.get_sorted_resources`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.Package.get_sorted_resources>).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `package` | `Package` | The data package to document. | *required* |
| `docs_dir` | `Path` | The documentation source directory. | *required* |
| `path` | `Path` | File to write the page to. | *required* |

## `usage_warnings_to_md(docs_dir=PUDL_DOCS_PATH)`

Write a page explaining the usage warnings that apply to our tables.

Lists every warning in [`USAGE_WARNINGS`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/warnings.html#pudl.metadata.warnings.USAGE_WARNINGS>) that has a title, sorted alphabetically. Each section's anchor is the warning's key, so that table descriptions can link to `usage_warnings.html#harvested` and so on.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_dir` | `Path` | The documentation source directory. | `PUDL_DOCS_PATH` |
