# `pudl.docs.citations`

Generate the Citations & Media pages from the project's BibTeX files.

## `BIBTEX_FILES = [page['bibfile'] for page in CITATIONS_MEDIA_PAGES]`

## `CITATIONS_MEDIA_PAGES = [{'name': 'pudl_citations', 'title': 'Work Citing PUDL and other Catalyst Analyses', 'bibfile': 'pudl_citations.bib', 'description': 'Academic, policy, and industry publications that cite PUDL and/or analyses done by Catalyst Cooperative.'}, {'name': 'pudl_mentions', 'title': 'Media Mentions of PUDL or Catalyst', 'bibfile': 'pudl_mentions.bib', 'description': 'Media such as news or magazine articles, blogs, interviews, podcasts, or videos that mention PUDL or Catalyst.'}, {'name': 'catalyst_publications', 'title': 'Catalyst Publications', 'bibfile': 'catalyst_publications.bib', 'description': 'Data, software, and analyses that we have published for public use. We self-archive all of our publications and the input data for PUDL in the [Catalyst Cooperative Zenodo Community](https://zenodo.org/communities/catalyst-cooperative/).'}, {'name': 'cooperative_mentions', 'title': 'Media Mentions of Catalyst as a Worker Cooperative', 'bibfile': 'cooperative_mentions.bib', 'description': "Academic, policy, and industry publications referencing Catalyst's role as a worker-owned software cooperative."}, {'name': 'further_reading', 'title': 'Further Reading', 'bibfile': 'further_reading.bib', 'description': 'Other research and publications relevant to the work we do.'}]`

## `CITATION_TYPE_LABELS = {'phdthesis': 'PhD Thesis', 'mastersthesis': "Master's Thesis", 'book': 'Book', 'article': 'Journal Article', 'inproceedings': 'Conference Paper', 'techreport': 'Report', 'misc': 'Other'}`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `YearDescendingSortingStyle`

Bases: `BaseSortingStyle`

Sort bibliography entries by descending year.

See [`sorting_key`](<#pudl.docs.citations.YearDescendingSortingStyle.sorting_key>) for how ties and undated entries are handled.

### `sorting_key(entry)`

Return a sorting key that orders entries by descending year.

Entries are ordered newest first. Ties on year are broken by the first author's name and then by title, both ascending. An entry whose `year` field is missing or isn't an integer (e.g. `"in press"`) is treated as year 0, so it sorts after every dated entry.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `entry` |  | The pybtex entry to compute a key for. | *required* |

Returns:

| Type | Description |
| --- | --- |
|  | A `(-year, first_author, title)` tuple. Comparing these tuples yields the descending-year order. |

## `_bibtex_entry_heading(entry)`

Pick a section heading for a pybtex entry.

BibTeX exports (e.g. from Zotero) often carry a free-text `type` field that elaborates on the entry's kind -- e.g. an `@techreport` with `type = {Working Paper}`, or an `@misc` with `type = {{SSRN} {Scholarly} {Paper}}` (braces protect capitalization). When that field is present, it makes a more specific and useful heading than the entry's bare BibTeX kind (`@techreport`, `@misc`, ...), so prefer it, stripped of the protective braces. Entries without a `type` field fall back to a label for their BibTeX kind.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `entry` |  | A pybtex `Entry`. Only its `type` attribute (the BibTeX kind) and `type` field are used. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `str` | The section heading for the entry. This is the cleaned `type` field if present, else the label in [`CITATION_TYPE_LABELS`](<#pudl.docs.citations.CITATION_TYPE_LABELS>) for the entry's kind, else the kind itself with underscores replaced by spaces and title-cased. |

## `citations_media_page_paths(docs_dir=PUDL_DOCS_PATH)`

Return the paths of all generated Citations & Media pages.

There is one page per entry in [`CITATIONS_MEDIA_PAGES`](<#pudl.docs.citations.CITATIONS_MEDIA_PAGES>), in the same order. This is the single source of truth for where those pages are written and removed, so `citations_media_to_md` and the cleanup in [`pudl.docs.build`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/docs/build.html#pudl.docs.build>) can't disagree about it.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_dir` | `Path` | The documentation source directory. | `PUDL_DOCS_PATH` |

Returns:

| Type | Description |
| --- | --- |
| `list[Path]` | Paths of the form `<docs_dir>/citations_media/<page name>.md`. The files need not exist yet. |

## `citations_media_to_md(docs_dir=PUDL_DOCS_PATH)`

Generate the Citations & Media pages, grouped by citation heading.

Each page gets one section per heading (see `_bibtex_entry_heading`) that is actually in use by its .bib file -- never an empty section for a heading with no (or no longer any) entries, and never an entry silently dropped for having a kind or `type` field we hadn't seen before. Entries that land on the same heading -- whether because they share a BibTeX kind or happen to share an explicit `type` field -- are grouped into a single section rather than repeating the heading.

Sections are sorted alphabetically by heading, except that the "Other" section for `@misc` entries always comes last. Existing pages are overwritten.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_dir` | `Path` | The documentation source directory. It must contain every .bib file named in [`CITATIONS_MEDIA_PAGES`](<#pudl.docs.citations.CITATIONS_MEDIA_PAGES>). | `PUDL_DOCS_PATH` |

Raises:

| Type | Description |
| --- | --- |
| `FileNotFoundError` | If a .bib file or the `citations_media` output directory is missing. |
| `PybtexError` | If a .bib file can't be parsed. |

## `format_citations(bibdata, keys)`

Format BibTeX entries as Markdown citations, newest first.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `bibdata` | `BibliographyData` | The bibliography that contains the entries. | *required* |
| `keys` | `list[str]` | Citation keys of the entries to format. | *required* |
