# `pudl.docs.templates`

Render the documentation's Jinja templates to Markdown pages.

## `_table_names()`

Return the names of all the PUDL tables, which are slow to collect.

## `get_environment(templates_dir)`

Return a Jinja environment for the Markdown templates in `templates_dir`.

The helpers in [`pudl.docs.markdown`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/docs/markdown.html#pudl.docs.markdown>) are available as filters. Values aren't HTML-escaped, because the templates produce Markdown and the text they render is our own hand-written Markdown. Tags on their own lines leave no blank lines behind.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `templates_dir` | `Path` | Directory containing the Jinja templates. | *required* |

## `write_page(path, template_name, docs_dir, **context)`

Render a template to a Markdown page, linking the tables that it mentions.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `path` | `Path` | File to write. An existing file is overwritten, and its parent directory must already exist. | *required* |
| `template_name` | `str` | Name of a template in the `templates` directory of `docs_dir`. | *required* |
| `docs_dir` | `Path` | The documentation source directory. | *required* |
| `context` |  | Values to render the template with. | `{}` |

Raises:

| Type | Description |
| --- | --- |
| `FileNotFoundError` | If the parent directory of `path` doesn't exist. |
| `TemplateNotFound` | If the template doesn't exist. |
| `UndefinedError` | If the template uses a value that isn't in `context`. |
