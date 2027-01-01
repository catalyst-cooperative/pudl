# `pudl.docs.markdown`

Helpers for writing Markdown pages from PUDL's metadata.

Table and column descriptions are plain Markdown that makes sense anywhere, so they name other tables like this: `core_eia860__scd_ownership`. In the docs those names should be links, which [`link_names`](<#pudl.docs.markdown.link_names>) takes care of when a page is written. That way nobody has to know the address of a table's documentation to write a description.

## `DATA_DICTIONARY_PAGE = 'data_dictionaries/pudl_db.md'`

Page documenting every PUDL table, relative to the docs directory.

## `anchor(label)`

Convert a label to the ID used in links, e.g. `ferc1-account-101-1`.

These are the IDs that Sphinx derived from the same labels when it built our docs, so existing links to a specific table, account or schedule keep working.

## `escape(text)`

Escape characters that Markdown would treat as markup and collapse whitespace.

Only an underscore at the start of a word can begin emphasis, so names like `plant_id_eia` are left as they are.

## `link_names(text, tables, page)`

Turn table names and Python objects in backticks into links to their docs.

Anything in backticks that is exactly the name of a table links to the data dictionary, and any dotted path like `pudl.output.ferc1.Exploder` links to the API reference. Names that are already the text of a link are left alone.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `text` | `str` | The Markdown to add links to. | *required* |
| `tables` | `Collection[str]` | Names of all the PUDL tables. | *required* |
| `page` | `str` | Page the text will appear on, relative to the docs directory. | *required* |

## `table_anchor(name)`

Return the ID of a table's section in the data dictionary.

An `_core` table can't share an ID with the `core` table of the same name, so names that start with an underscore get a prefix.

## `table_cell(text)`

Fit Markdown text into one cell of a table.

A cell is a single line, and any pipe outside of a code span would start a new cell.

## `table_link(name, page)`

Link to a table's section in the data dictionary.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `name` | `str` | Name of the PUDL table. | *required* |
| `page` | `str` | Page the link will appear on, relative to the docs directory. | *required* |
