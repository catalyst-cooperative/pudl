"""Configuration file for the Sphinx documentation builder."""
#
# This file only contains a selection of the most common options. For a full
# list see the documentation:
# http://www.sphinx-doc.org/en/master/config

# If extensions (or modules to document with autodoc) are in another directory,
# add these directories to sys.path here. If the directory is relative to the
# documentation root, use os.path.abspath to make it absolute, like shown here.

import datetime as dt
import html
import importlib.metadata
import os
import pathlib
import shutil

import jinja2
from pybtex.database import parse_file as parse_bibtex_file
from pybtex.plugin import register_plugin
from pybtex.style.formatting.plain import Style as PlainStyle
from pybtex.style.sorting import BaseSortingStyle

from pudl import PUDL_DOCS_PATH
from pudl.metadata.classes import (
    CodeMetadata,
    DataSource,
    Package,
    Resource,
    all_resources,
)
from pudl.metadata.codes import CODE_METADATA
from pudl.metadata.ferc import FERC_FORMS
from pudl.metadata.ferc.docs import form_page_context
from pudl.workspace.datastore import Datastore
from pudl.workspace.setup import PudlPaths

# -- Path setup --------------------------------------------------------------
# We are building and installing the pudl package in order to get access to
# the distribution metadata, including an automatically generated version
# number via importlib.metadata.version() so we need more than just an
# importable path.

# The full version, including alpha/beta/rc tags
release = importlib.metadata.version("catalystcoop.pudl")
version_match = os.environ.get("PUDL_VERSION_MATCH", release)

# -- Project information -----------------------------------------------------

project = "PUDL"
copyright = (  # noqa: A001
    f"2016-{dt.date.today().year}, Catalyst Cooperative, CC-BY-4.0"
)
author = "Catalyst Cooperative"

# -- General configuration ---------------------------------------------------

# Add any Sphinx extension module names here, as strings. They can be
# extensions coming with Sphinx (named 'sphinx.ext.*') or your custom
# ones.
extensions = [
    "sphinx.ext.doctest",
    "sphinx.ext.intersphinx",
    "sphinx.ext.napoleon",
    "sphinx.ext.todo",
    "sphinx.ext.viewcode",
    "autoapi.extension",
    "sphinx_issues",
    "sphinx_reredirects",
    "sphinx_design",
    "sphinx_llm.txt",
    "sphinxcontrib.bibtex",
    "sphinxcontrib.googleanalytics",
    "sphinxcontrib.mermaid",
]

googleanalytics_id = "G-EXWBBTVMWK"
googleanalytics_enabled = True

todo_include_todos = True
bibtex_bibfiles = [
    "pudl_citations.bib",
    "pudl_mentions.bib",
    "catalyst_publications.bib",
    "cooperative_mentions.bib",
    "further_reading.bib",
]

# Handle bibtex formatting to produce a numbered list
# without labels and sorted by descending date in document
# we can't use any default style because there are multiple bibs on one page


class YearDescendingSortingStyle(BaseSortingStyle):
    """Create style that sorts by descending year."""

    def sorting_key(self, entry):
        """Return sorting key that descends by year."""
        year_str = entry.fields.get("year", "0")
        try:
            year = int(year_str)
        except ValueError:
            year = 0

        author = entry.persons.get("author", [])
        author_key = str(author[0]) if author else ""
        title = entry.fields.get("title", "")

        return (-year, author_key, title)


class NoLabelStyle(PlainStyle):
    """Create citation style without label and sorting on descending year."""

    default_sorting_style = "year_desc"

    def format_label(self, entry):
        """Override default label."""
        return ""


register_plugin(
    "pybtex.style.sorting",
    "year_desc",
    YearDescendingSortingStyle,
)

register_plugin(
    "pybtex.style.formatting",
    "nolabel",
    NoLabelStyle,
)

bibtex_default_style = "nolabel"

# If PUDL_DOCS_KEEP_GENERATED_FILES is defined, don't clean up generated files after the
# docs build. Useful for debugging formatting of generated RST files, but be sure to
# clean them up when you're done!
keep_generated_files = "PUDL_DOCS_KEEP_GENERATED_FILES" in os.environ

# Redirects to keep folks from hitting 404 errors:
redirects = {
    "data_dictionary": "data_dictionaries/pudl_db.html",
    "data_sources/wip_future": "future_data.html",
    "data_sources/other_data": "raw_ferc_data.html",
    "bibliography": "citations_media/index.html",
    "cite": "citations_media/how_to_cite_pudl.html",
}

# Automatically generate API documentation during the doc build:
autoapi_type = "python"
autoapi_keep_files = keep_generated_files
autoapi_dirs = [
    "../src/pudl",
]
autoapi_ignore = [
    "*_test.py",
]
autoapi_add_toctree_entry = False

# sphinx_llm.txt normally builds its markdown twin of the docs in a background
# subprocess that overlaps with the main HTML build. However, because of our
# dynamic file generation and cleanup, this results in a race condition and
# conflicts between the two builds, so we disable the parallel build.
llms_txt_build_parallel = False
llms_txt_suffix_mode = "append"
# Not every Sphinx node type (especially those added via extensions) can be rendered by
# the markdown builder. This is expected. Suppress warnings about those nodes.
llms_txt_suppress_unknown_node_warnings = True

# GitHub repo
issues_github_path = "catalyst-cooperative/pudl"

# In order to be able to link directly to documentation for other projects,
# we need to define these package to URL mappings:
intersphinx_mapping = {
    "arrow": ("https://arrow.apache.org/docs/", None),
    "dagster": ("https://docs.dagster.io/", None),
    "duckdb": ("https://duckdb.org/docs/lts/clients/python/reference/", None),
    "geopandas": ("https://geopandas.org/en/stable/", None),
    "hypothesis": ("https://hypothesis.readthedocs.io/en/latest/", None),
    "networkx": ("https://networkx.org/documentation/stable/", None),
    "numpy": ("https://numpy.org/doc/stable/", None),
    "pandas": ("https://pandas.pydata.org/pandas-docs/stable", None),
    "pandera": ("https://pandera.readthedocs.io/en/stable/", None),
    "polars": ("https://docs.pola.rs/api/python/stable", None),
    "pydantic": ("https://pydantic.dev/docs/validation/latest/", None),
    "pytest": ("https://docs.pytest.org/en/latest/", None),
    "python": ("https://docs.python.org/3", None),
    "scipy": ("https://docs.scipy.org/doc/scipy/", None),
    "sklearn": ("https://scikit-learn.org/stable", None),
    "sqlalchemy": ("https://docs.sqlalchemy.org/en/latest/", None),
}

# If PUDL_DOCS_DISABLE_INTERSPHINX is set, disable intersphinx lookups. This can speed
# up the build and avoids issues with external sites being down.
if "PUDL_DOCS_DISABLE_INTERSPHINX" in os.environ:
    print("Disabling intersphinx lookups (PUDL_DOCS_DISABLE_INTERSPHINX is set).")
    intersphinx_mapping = {}

# Add any paths that contain templates here, relative to this directory.
templates_path = ["_templates"]

# List of patterns, relative to source directory, that match files and
# directories to ignore when looking for source files.
# This pattern also affects html_static_path and html_extra_path.
exclude_patterns = ["_build", "docs"]

# This is necessary because Sphinx 9.0+ is getting confused about class
# attributes named type, and type[SomeClass] annotations in factory functions
# See this issue: https://github.com/sphinx-doc/sphinx/issues/14223
suppress_warnings = [
    "ref.python",  # Suppress ambiguous Python reference warnings
    "autoapi.python_import_resolution",  # defs is a lazily-resolved attribute, not a submodule
]

if "PUDL_DOCS_DISABLE_INTERSPHINX" in os.environ:
    suppress_warnings.append("intersphinx.external")

# -- Options for HTML output -------------------------------------------------

# The theme to use for HTML and HTML Help pages.
master_doc = "index"
html_theme = "pydata_sphinx_theme"
html_logo = "_static/catalyst_logo-200x200.png"
html_icon = "_static/favicon.ico"

# Theme options are theme-specific and customize the look and feel of a theme
# further.  For a list of options available for each theme, see the
# documentation.
html_theme_options = {
    "navigation_with_keys": True,
    "header_links_before_dropdown": 5,
    "icon_links": [
        {
            "name": "GitHub",
            "url": "https://github.com/catalyst-cooperative/pudl",
            "icon": "fa-brands fa-github",
            "type": "fontawesome",
        },
        {
            "name": "Mastodon",
            "url": "https://mastodon.energy/@catalystcoop",
            "icon": "fa-brands fa-mastodon",
            "type": "fontawesome",
        },
        {
            "name": "Bluesky",
            "url": "https://bsky.app/profile/catalyst.coop",
            "icon": "fa-brands fa-bluesky",
            "type": "fontawesome",
        },
        {
            "name": "LinkedIn",
            "url": "https://www.linkedin.com/company/catalyst-cooperative/",
            "icon": "fa-brands fa-linkedin",
            "type": "fontawesome",
        },
        {
            "name": "Support PUDL",
            "url": "https://opencollective.com/pudl",
            "icon": "fa-solid fa-donate",
            "type": "fontawesome",
        },
    ],
    "switcher": {
        "json_url": "https://docs.catalyst.coop/pudl/available_versions.json",
        "version_match": version_match,
    },
    "navbar_start": ["navbar-logo", "version-switcher"],
    "sidebar_includehidden": False,  # If something is hidden in the TOC, also hide it in the sidebar
    "secondary_sidebar_items": {
        "**": ["page-toc", "sourcelink"],
    },
    "show_nav_level": {
        "**": 2,
    },
    # Preserve pydata-sphinx-theme's default footer_end ("theme-version") and
    # add a link to the sphinx_llm.txt generated llms.txt index, so agents
    # exploring the rendered site (rather than landing on a specific page)
    # can discover the markdown-friendly docs.
    "footer_end": [
        "theme-version",
        *(["llms-txt-link"] if "sphinx_llm.txt" in extensions else []),
    ],
}
html_sidebars = {
    "release_notes": [],
}

# Add any paths that contain custom static files (such as style sheets) here,
# relative to this directory. They are copied after the builtin static files,
# so a file named "default.css" will overwrite the builtin "default.css".
html_static_path = ["_static"]
html_js_files = ["open-details-on-anchor.js"]


# -- Custom build operations -------------------------------------------------
def data_dictionary_metadata_to_rst(app):
    """Export data dictionary metadata to RST for inclusion in the documentation."""
    # Create an RST Data Dictionary for the PUDL DB:
    print("Exporting PUDL DB data dictionary metadata to RST.")
    names = tuple(sorted(resource.name for resource in all_resources()))
    package = Package.from_resource_ids(resource_ids=names)
    # Sort fields within each resource by name:
    for resource in package.resources:
        resource.schema.fields = sorted(resource.schema.fields, key=lambda x: x.name)
    package.to_rst(
        docs_dir=PUDL_DOCS_PATH,
        path=PUDL_DOCS_PATH / "data_dictionaries/pudl_db.rst",
    )


def ferc_metadata_to_rst(app):
    """Render each FERC form's compiled schedules and accounts as a data dictionary."""
    print("Exporting FERC schedule and account metadata to RST.")
    # autoescape=False: the template produces RST, not HTML. See citations_media_to_rst.
    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(PUDL_DOCS_PATH / "templates"),
        autoescape=False,  # noqa: S701
        trim_blocks=True,
        lstrip_blocks=True,
    )
    template = env.get_template("ferc_schedules_accounts.rst.jinja")
    pudl_ref_names = {res.name: res.sphinx_ref_name for res in all_resources()}
    for form in FERC_FORMS:
        context = form_page_context(form, pudl_ref_names)
        (
            PUDL_DOCS_PATH / f"data_dictionaries/ferc{form}_schedules_accounts.rst"
        ).write_text(template.render(**context), encoding="utf-8")


# When adding a new data source add it here and ALSO in pyproject.toml in the
# docs-clean pixi task so generated files are removed.
INCLUDED_SOURCES = [
    "pudl",
    "censusdp1tract",
    "censuspep",
    "eiaapi",
    "eia176",
    "eia191",
    "eia860",
    "eia861",
    "eia923",
    "eia930",
    "eiaaeo",
    "ferc1",
    "ferc2",
    "ferc6",
    "ferc60",
    "ferc714",
    "ferceqr",
    "ferccid",
    "epacems",
    "epamats",
    "epacamd_eia",
    "phmsagas",
    "rus12",
    "rus7",
    "sec10k",
    "gridpathratoolkit",
    "nrelatb",
    "vcerare",
]


# Data sources that don't get their own page, mapped to the page they appear on.
# EIA-860M is archived separately because it's updated monthly, but it's the same form.
SOURCE_PAGES = {"eia860m": "eia860"}

# Table name prefix -> heading for that processing stage, in display order.
TABLE_STAGES = {
    "core_": "Core tables",
    "out_": "Output tables",
    "_core_": "Pre-core tables",
}


def _source_resource_groups(
    name: str, resources: list[Resource]
) -> dict[str, list[Resource]]:
    """Group the tables derived from a data source by processing stage."""
    groups: dict[str, list[Resource]] = {stage: [] for stage in TABLE_STAGES.values()}
    for res in sorted(resources, key=lambda r: r.name):
        if name not in {SOURCE_PAGES.get(src.name, src.name) for src in res.sources}:
            continue
        for prefix, stage in TABLE_STAGES.items():
            if res.name.startswith(prefix):
                groups[stage].append(res)
                break
        else:
            raise ValueError(f"Table {res.name} is not core_, out_ or _core_.")
    return groups


def data_sources_metadata_to_rst(app):
    """Export data source metadata to RST for inclusion in the documentation."""
    print("Exporting data source metadata to RST.")
    resources = all_resources()
    datastore = Datastore(local_cache_path=PudlPaths().pudl_input)
    documented: set[str] = set()
    for name in INCLUDED_SOURCES:
        source = DataSource.from_id(name)
        groups = _source_resource_groups(name, resources)
        documented |= {res.name for group in groups.values() for res in group}
        source.to_rst(
            docs_dir=PUDL_DOCS_PATH,
            output_path=str(PUDL_DOCS_PATH / f"data_sources/{name}.rst"),
            resource_groups=groups,
            datastore=datastore,
        )
    if undocumented := sorted({res.name for res in resources} - documented):
        raise ValueError(
            f"Tables not listed on any data source page: {undocumented}. Check their "
            "`sources` and the data sources in INCLUDED_SOURCES."
        )


# One generated page per .bib file. `description` is plain RST and may contain
# markup (e.g. hyperlinks); it's inserted into the page without escaping (see
# autoescape=False below), so keep it trusted, hand-written text, never user-
# or data-derived content.
# When adding a new page here, ALSO add its output path to the docs-clean pixi
# task in pyproject.toml so the generated file gets removed.
CITATIONS_MEDIA_PAGES = [
    {
        "name": "pudl_citations",
        "title": "Work Citing PUDL and other Catalyst Analyses",
        "bibfile": "pudl_citations.bib",
        "description": (
            "Academic, policy, and industry publications that cite PUDL and/or "
            "analyses done by Catalyst Cooperative."
        ),
    },
    {
        "name": "pudl_mentions",
        "title": "Media Mentions of PUDL or Catalyst",
        "bibfile": "pudl_mentions.bib",
        "description": (
            "Media such as news or magazine articles, blogs, interviews, podcasts,"
            " or videos that mention PUDL or Catalyst."
        ),
    },
    {
        "name": "catalyst_publications",
        "title": "Catalyst Publications",
        "bibfile": "catalyst_publications.bib",
        "description": (
            "Data, software, and analyses that we have published for public use. "
            "We self-archive all of our publications and the input data for PUDL "
            "in the `Catalyst Cooperative Zenodo Community "
            "<https://zenodo.org/communities/catalyst-cooperative/>`__."
        ),
    },
    {
        "name": "cooperative_mentions",
        "title": "Media Mentions of Catalyst as a Worker Cooperative",
        "bibfile": "cooperative_mentions.bib",
        "description": (
            "Academic, policy, and industry publications referencing Catalyst's "
            "role as a worker-owned software cooperative."
        ),
    },
    {
        "name": "further_reading",
        "title": "Further Reading",
        "bibfile": "further_reading.bib",
        "description": "Other research and publications relevant to the work we do.",
    },
]

# Human-readable labels for known BibTeX entry kinds, used as a section
# heading when an entry has no explicit `type` field. Any entry kind found in
# a .bib file that isn't listed here still gets its own section (titlecased
# from the raw name) -- so a newly introduced reference kind is still
# rendered somewhere instead of silently vanishing because it didn't match a
# hardcoded filter. Sections are displayed alphabetically by heading (see
# citations_media_to_rst), with "misc" always sorted last, so this dict's
# order doesn't otherwise matter.
CITATION_TYPE_LABELS = {
    "phdthesis": "PhD Thesis",
    "mastersthesis": "Master's Thesis",
    "book": "Book",
    "article": "Journal Article",
    "inproceedings": "Conference Paper",
    "techreport": "Report",
    "misc": "Other",
}


def _bibtex_entry_heading(entry) -> str:
    """Pick a section heading for a pybtex entry.

    BibTeX exports (e.g. from Zotero) often carry a free-text ``type`` field
    that elaborates on the entry's kind -- e.g. an ``@techreport`` with
    ``type = {Working Paper}``, or an ``@misc`` with
    ``type = {{SSRN} {Scholarly} {Paper}}`` (braces protect capitalization).
    When that field is present, it makes a more specific and useful heading
    than the entry's bare BibTeX kind (``@techreport``, ``@misc``, ...), so
    prefer it, stripped of the protective braces. Entries without a ``type``
    field fall back to a label for their BibTeX kind.
    """
    type_field = entry.fields.get("type", "").replace("{", "").replace("}", "").strip()
    if type_field:
        return type_field
    kind = entry.type.lower()
    return CITATION_TYPE_LABELS.get(kind, kind.replace("_", " ").title())


def citations_media_to_rst(app):
    """Generate the Citations & Media pages, grouped by citation heading.

    Each page gets one section per heading (see `_bibtex_entry_heading`) that
    is actually in use by its .bib file -- never an empty section for a
    heading with no (or no longer any) entries, and never an entry silently
    dropped for having a kind or ``type`` field we hadn't seen before. Entries
    that land on the same heading -- whether because they share a BibTeX kind
    or happen to share an explicit ``type`` field -- are grouped into a single
    section rather than repeating the heading.
    """
    print("Generating Citations & Media pages from bibliography files.")
    # autoescape=False: this template produces RST, not HTML, so escaping
    # would corrupt both the hand-written hyperlink markup in `description`
    # and any heading containing an apostrophe (e.g. "Master's Theses").
    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(PUDL_DOCS_PATH / "templates"),
        autoescape=False,  # noqa: S701
    )
    template = env.get_template("citations_media_page.rst.jinja")
    for page in CITATIONS_MEDIA_PAGES:
        bibdata = parse_bibtex_file(str(PUDL_DOCS_PATH / page["bibfile"]))
        groups: dict[str, list[str]] = {}
        for key, entry in bibdata.entries.items():
            heading = _bibtex_entry_heading(entry)
            groups.setdefault(heading, []).append(key)

        misc_label = CITATION_TYPE_LABELS["misc"]
        ordered_headings = sorted(h for h in groups if h != misc_label)
        if misc_label in groups:
            ordered_headings.append(misc_label)

        sections = [
            {
                "heading": heading,
                # Underline must be computed per-heading (rather than a
                # fixed-width constant) since headings can be derived from
                # arbitrary, unbounded ``type`` field text.
                "heading_underline": "-" * len(heading),
                # Named `citation_keys`, not `keys`: a plain dict's built-in
                # `.keys` method would otherwise shadow this entry when Jinja
                # resolves `section.keys` via attribute access.
                "citation_keys": sorted(groups[heading]),
            }
            for heading in ordered_headings
        ]
        rendered = template.render(
            title=page["title"],
            description=page["description"],
            bibfile=page["bibfile"],
            sections=sections,
        )
        out_path = PUDL_DOCS_PATH / f"citations_media/{page['name']}.rst"
        out_path.write_text(rendered)


def static_dfs_to_rst(app):
    """Export static code labeling dataframes to RST for inclusion in documentation."""
    # Sphinx csv-table directive wants an absolute path relative to source directory,
    # but pandas to_csv wants a true absolute path
    csv_subdir = pathlib.Path("data_dictionaries/code_csvs")
    abs_csv_dir_path = PUDL_DOCS_PATH / csv_subdir
    abs_csv_dir_path.mkdir(parents=True, exist_ok=True)
    codemetadata = CodeMetadata.from_code_ids(sorted(CODE_METADATA.keys()))
    codemetadata.to_rst(
        top_dir=PUDL_DOCS_PATH,
        csv_subdir=csv_subdir,
        rst_path=str(PUDL_DOCS_PATH / "data_dictionaries/codes_and_labels.rst"),
    )


def cleanup_rsts(app, exception):
    """Remove generated RST files when the build is finished."""
    (PUDL_DOCS_PATH / "data_dictionaries/pudl_db.rst").unlink(missing_ok=True)
    (PUDL_DOCS_PATH / "data_dictionaries/codes_and_labels.rst").unlink(missing_ok=True)
    for name in INCLUDED_SOURCES:
        (PUDL_DOCS_PATH / f"data_sources/{name}.rst").unlink(missing_ok=True)
    for form in FERC_FORMS:
        (
            PUDL_DOCS_PATH / f"data_dictionaries/ferc{form}_schedules_accounts.rst"
        ).unlink(missing_ok=True)
    for page in CITATIONS_MEDIA_PAGES:
        (PUDL_DOCS_PATH / f"citations_media/{page['name']}.rst").unlink(missing_ok=True)


def cleanup_csv_dir(app, exception):
    """Remove generated CSV files when the build is finished."""
    csv_dir = PUDL_DOCS_PATH / "data_dictionaries/code_csvs"
    if csv_dir.exists() and csv_dir.is_dir():
        shutil.rmtree(csv_dir)


def cleanup_docs_img_hack_dir(app, exception):
    """Remove symlink to images dir when the build is finished."""
    docs_img_hack_dir = PUDL_DOCS_PATH / "docs"
    if docs_img_hack_dir.exists() and docs_img_hack_dir.is_dir():
        shutil.rmtree(docs_img_hack_dir)


def add_markdown_alternate_link(app, pagename, templatename, context, doctree):
    """Advertise the sphinx_llm.txt markdown twin of each page via <link rel="alternate">.

    sphinx_llm.txt generates a ``<page>.html.md`` file alongside every HTML
    page (see ``llms_txt_suffix_mode`` above), but doesn't add any
    in-page signal pointing to it. This makes that markdown version
    discoverable to crawlers/agents that check for standard alternate-format
    links, without requiring them to already know the llms.txt convention.
    """
    if pagename not in app.env.found_docs:
        # Skip generated non-document pages (search, genindex, 404, etc.)
        # that don't have a markdown counterpart.
        return
    # sphinx_llm.txt writes the markdown twin next to its HTML page (e.g.
    # dev/pudl_id_mapping.html -> dev/pudl_id_mapping.html.md), so a
    # same-directory-relative filename is all that's needed. We avoid
    # context["pathto"](pagename) here because it collapses same-page
    # self-references down to a bare "#", which would produce a broken
    # "#.md" href.
    markdown_filename = f"{pagename.rsplit('/', 1)[-1]}.html.md"
    link_tag = (
        '\n<link rel="alternate" type="text/markdown" '
        'title="Markdown version of this page" '
        f'href="{markdown_filename}" />'
    )
    context["metatags"] = context.get("metatags", "") + link_tag


def use_page_relative_download_links(app):
    """Make ``:download:`` links in the markdown mirror relative to their own page.

    sphinx_llm.txt builds the markdown mirror in a sub-build (``sphinx -b
    llms-markdown -t sphinx_llm_markdown``) whose builder returns opaque link tokens
    from ``get_target_uri()``, which are resolved to real paths after the fact. The
    parent markdown translator computes a download link as
    ``relative_uri(get_target_uri(current_doc), "_downloads/<hash>/<file>")``. With a
    token in place of the page's URI there is no directory to be relative to, so every
    link comes out as ``_downloads/...`` regardless of how deeply the page is nested.
    That is only correct for pages at the top level: from ``data_sources/ferc1.html.md``
    it resolves to ``data_sources/_downloads/...``, which 404s. The HTML builder
    correctly emits ``../_downloads/...`` for the same link.

    The mirror file is published next to its HTML page, so the right target is the
    download path relative to the directory containing the document. Setting
    ``refuri`` makes the parent translator emit it verbatim.
    """
    # The markdown translator is only used by the markdown sub-build, which sphinx_llm
    # distinguishes from the primary build with this tag. sphinx_markdown_builder is a
    # hard dependency of sphinx_llm, so it is importable whenever sphinx_llm is.
    if not app.tags.has("sphinx_llm_markdown"):
        return

    import posixpath

    from sphinx_llm.markdown_builder import (
        SphinxLlmMarkdownBuilder,
        SphinxLlmMarkdownTranslator,
    )
    from sphinx_markdown_builder.translator import pushing_context

    class PageRelativeDownloadTranslator(SphinxLlmMarkdownTranslator):
        # The decorator marks the method so that the matching depart_download_reference
        # pops the context the parent pushes. Without it the link text is never closed.
        @pushing_context
        def visit_download_reference(self, node):
            if "refuri" not in node and "filename" in node:
                # current_doc_name is typed Optional, but is always set while a
                # document is being written, which is the only time this runs.
                doc_dir = posixpath.dirname(self.builder.current_doc_name or "")
                node["refuri"] = posixpath.relpath(
                    posixpath.join(self.builder.download_dir, node["filename"]),
                    start=doc_dir or ".",
                )
            super().visit_download_reference(node)

    app.set_translator(
        SphinxLlmMarkdownBuilder.name, PageRelativeDownloadTranslator, override=True
    )


def _create_readme_image_symlink(app):
    """Create docs/docs/images symlink so README.rst image paths resolve.

    README.rst uses 'docs/images/logos/...' paths (relative to repo root). When
    included in docs/index.rst, Sphinx resolves those paths relative to docs/,
    looking for docs/docs/images/logos/... — this symlink satisfies that lookup.
    """
    inner = pathlib.Path(app.srcdir) / "docs"
    inner.mkdir(exist_ok=True)
    images = inner / "images"
    if not images.exists():
        images.symlink_to("../images")


def unescape_llms_txt(app, exception):
    """Decode the HTML entities that sphinx_llm leaves in ``llms.txt`` descriptions.

    sphinx_llm builds each page description from the Markdown builder's output, which
    escapes characters such as ``*`` and ``&``, so descriptions in ``llms.txt`` appear
    as e.g. ``&#42; PUDL Data Viewer`` or ``Citations &amp; Media``. The index is plain
    text, not HTML, so decode them.
    """
    if exception:
        return
    for path in pathlib.Path(app.outdir).rglob("llms.txt"):
        path.write_text(
            html.unescape(path.read_text(encoding="utf-8")), encoding="utf-8"
        )


def setup(app):
    """Add custom CSS defined in _static/custom.css."""
    app.add_css_file("custom.css")
    app.connect("builder-inited", _create_readme_image_symlink)
    app.connect("builder-inited", data_dictionary_metadata_to_rst)
    app.connect("builder-inited", data_sources_metadata_to_rst)
    app.connect("builder-inited", ferc_metadata_to_rst)
    app.connect("builder-inited", citations_media_to_rst)
    app.connect("builder-inited", static_dfs_to_rst)
    if "sphinx_llm.txt" in app.extensions:
        use_page_relative_download_links(app)
    # Only advertise markdown alternates if sphinx_llm.txt is actually
    # installed, loaded, and not explicitly disabled via llms_txt_enabled.
    if "sphinx_llm.txt" in app.extensions and getattr(
        app.config, "llms_txt_enabled", True
    ):
        app.connect("html-page-context", add_markdown_alternate_link)
        # sphinx_llm writes llms.txt in its own build-finished handler (default
        # priority 500), so run after it.
        app.connect("build-finished", unescape_llms_txt, priority=900)
    if not keep_generated_files:
        app.connect("build-finished", cleanup_rsts)
        app.connect("build-finished", cleanup_csv_dir)
        app.connect("build-finished", cleanup_docs_img_hack_dir)
