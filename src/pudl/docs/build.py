"""Generate and clean up all dynamically generated documentation files.

The `docs-*` pixi tasks call [`generate_all`][pudl.docs.build.generate_all] before
building the documentation, and
[`remove_generated_files`][pudl.docs.build.remove_generated_files] to clean up.
"""

from pathlib import Path

from pudl import PUDL_DOCS_PATH
from pudl.docs.citations import citations_media_page_paths, citations_media_to_md
from pudl.docs.data_dictionary import (
    CODES_PAGE,
    USAGE_WARNINGS_PAGE,
    codes_to_md,
    data_dictionary_to_md,
    usage_warnings_to_md,
)
from pudl.docs.data_sources import data_source_page_paths, data_sources_to_md
from pudl.docs.ferc import ferc_page_paths, ferc_schedules_accounts_to_md
from pudl.docs.markdown import DATA_DICTIONARY_PAGE


def generate_all(docs_dir: Path = PUDL_DOCS_PATH) -> None:
    """Generate all dynamic documentation content under `docs_dir`.

    Everything written here is listed by
    [`generated_files`][pudl.docs.build.generated_files], so a new generator must be
    added to both functions. Existing generated files are overwritten.

    Args:
        docs_dir: The documentation source directory.

    Raises:
        FileNotFoundError: If an output directory (`data_dictionaries/`, `data_sources/`
            or `citations_media/`) or an input .bib file is missing.
        jinja2.TemplateNotFound: If a required template is missing.
    """
    data_dictionary_to_md(docs_dir)
    data_sources_to_md(docs_dir)
    ferc_schedules_accounts_to_md(docs_dir)
    citations_media_to_md(docs_dir)
    codes_to_md(docs_dir)
    usage_warnings_to_md(docs_dir)


def generated_files(docs_dir: Path = PUDL_DOCS_PATH) -> list[Path]:
    """List every page that [`generate_all`][pudl.docs.build.generate_all] writes under `docs_dir`.

    Args:
        docs_dir: The documentation source directory.

    Returns:
        Paths of the generated pages. The files need not exist.
    """
    return [
        docs_dir / DATA_DICTIONARY_PAGE,
        docs_dir / CODES_PAGE,
        docs_dir / USAGE_WARNINGS_PAGE,
        *data_source_page_paths(docs_dir),
        *ferc_page_paths(docs_dir),
        *citations_media_page_paths(docs_dir),
    ]


def remove_generated_files(docs_dir: Path = PUDL_DOCS_PATH) -> None:
    """Remove everything [`generate_all`][pudl.docs.build.generate_all] creates under `docs_dir`.

    Hand-written files are left alone. Anything already absent is skipped, so this is
    safe to call on a clean tree and more than once.

    Args:
        docs_dir: The documentation source directory.
    """
    for path in generated_files(docs_dir):
        path.unlink(missing_ok=True)


if __name__ == "__main__":
    generate_all()
