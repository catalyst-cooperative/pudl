# `pudl.docs.build`

Generate and clean up all dynamically generated documentation files.

The `docs-*` pixi tasks call [`generate_all`](<#pudl.docs.build.generate_all>) before building the documentation, and [`remove_generated_files`](<#pudl.docs.build.remove_generated_files>) to clean up.

## `generate_all(docs_dir=PUDL_DOCS_PATH)`

Generate all dynamic documentation content under `docs_dir`.

Everything written here is listed by [`generated_files`](<#pudl.docs.build.generated_files>), so a new generator must be added to both functions. Existing generated files are overwritten.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_dir` | `Path` | The documentation source directory. | `PUDL_DOCS_PATH` |

Raises:

| Type | Description |
| --- | --- |
| `FileNotFoundError` | If an output directory (`data_dictionaries/`, `data_sources/` or `citations_media/`) or an input .bib file is missing. |
| `TemplateNotFound` | If a required template is missing. |

## `generated_files(docs_dir=PUDL_DOCS_PATH)`

List every page that [`generate_all`](<#pudl.docs.build.generate_all>) writes under `docs_dir`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_dir` | `Path` | The documentation source directory. | `PUDL_DOCS_PATH` |

Returns:

| Type | Description |
| --- | --- |
| `list[Path]` | Paths of the generated pages. The files need not exist. |

## `remove_generated_files(docs_dir=PUDL_DOCS_PATH)`

Remove everything [`generate_all`](<#pudl.docs.build.generate_all>) creates under `docs_dir`.

Hand-written files are left alone. Anything already absent is skipped, so this is safe to call on a clean tree and more than once.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_dir` | `Path` | The documentation source directory. | `PUDL_DOCS_PATH` |
