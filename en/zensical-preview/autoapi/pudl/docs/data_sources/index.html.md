# `pudl.docs.data_sources`

Generate the data source pages.

## `INCLUDED_SOURCES = ['pudl', 'censusdp1tract', 'censuspep', 'eiaapi', 'eia176', 'eia191', 'eia860', 'eia861', 'eia923', 'eia930', 'eiaaeo', 'ferc1', 'ferc2', 'ferc6', 'ferc60', 'ferc714', 'ferceqr', 'ferccid', 'epacems', 'epamats', 'epacamd_eia', 'phmsagas', 'rus12', 'rus7', 'sec10k', 'gridpathratoolkit', 'nrelatb', 'vcerare']`

## `SOURCE_PAGES = {'eia860m': 'eia860'}`

## `TABLE_STAGES = {'core_': 'Core tables', 'out_': 'Output tables', '_core_': 'Pre-core tables'}`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_source_resource_groups(name, resources)`

Group the tables derived from a data source by processing stage.

## `data_source_page_paths(docs_dir=PUDL_DOCS_PATH)`

Return the paths of all generated data source pages.

There is one page per name in [`INCLUDED_SOURCES`](<#pudl.docs.data_sources.INCLUDED_SOURCES>), in the same order. This is the single source of truth for where those pages are written and removed.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_dir` | `Path` | The documentation source directory. | `PUDL_DOCS_PATH` |

Returns:

| Type | Description |
| --- | --- |
| `list[Path]` | Paths of the form `<docs_dir>/data_sources/<source name>.md`. The files need not exist yet. |

## `data_source_to_md(source, docs_dir, resource_groups, output_path, datastore=None)`

Render one data source's documentation page.

Fetches the source's file metadata from the datastore (which mutates `source`) and renders `<source.name>_child.md.jinja` from `docs_dir/templates`. Raw documentation files found under `docs_dir/data_sources/<source.name>/` (PDFs and HTML, plus `.txt` files for PHMSA gas) are passed to the template as links, sorted by path.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `source` | `DataSource` | The data source to document. | *required* |
| `docs_dir` | `Path` | The documentation source directory. | *required* |
| `resource_groups` | `dict[str, list[Resource]]` | Tables derived from this data source, keyed by processing stage heading (e.g. core, output), in the order they should appear. Empty groups are omitted from the page. | *required* |
| `output_path` | `Path` | File to write the page to, overwriting any existing file. | *required* |
| `datastore` | `Datastore \| None` | Datastore to read source file metadata from. If None, one is created using the local PUDL input directory. | `None` |

Raises:

| Type | Description |
| --- | --- |
| `TemplateNotFound` | If there is no child template for the source in `docs_dir/templates`. |
| `OSError` | If `output_path` can't be written. |

Any error raised by the datastore while fetching metadata propagates unchanged.

## `data_sources_to_md(docs_dir=PUDL_DOCS_PATH, datastore=None)`

Write a documentation page for every source in [`INCLUDED_SOURCES`](<#pudl.docs.data_sources.INCLUDED_SOURCES>).

Each page lists the tables from [`all_resources`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.all_resources>) that cite the source, and is written to its path from [`data_source_page_paths`](<#pudl.docs.data_sources.data_source_page_paths>). Existing pages are overwritten. A single datastore is shared across all sources.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_dir` | `Path` | The documentation source directory. It must contain a child template for every included source and an existing `data_sources/` output directory. | `PUDL_DOCS_PATH` |
| `datastore` | `Datastore \| None` | Datastore to read source file metadata from. If None, one is created using the local PUDL input directory. | `None` |

Raises:

| Type | Description |
| --- | --- |
| `FileNotFoundError` | If the `data_sources/` output directory is missing. |
| `TemplateNotFound` | If a source has no child template. |
| `ValueError` | If a table isn't listed on any data source page. |
