"""Generate the PUDL data dictionary pages."""

from pathlib import Path
from typing import Any

import pudl.logging_helpers
from pudl import PUDL_DOCS_PATH
from pudl.docs.markdown import DATA_DICTIONARY_PAGE
from pudl.docs.templates import write_page
from pudl.metadata.classes import Encoder, Package, all_resources, find_resource
from pudl.metadata.codes import CODE_METADATA
from pudl.metadata.warnings import USAGE_WARNINGS

logger = pudl.logging_helpers.get_logger(__name__)

# Paths relative to the docs directory.
CODES_PAGE = "data_dictionaries/codes_and_labels.md"
USAGE_WARNINGS_PAGE = "data_dictionaries/usage_warnings.md"


def package_to_md(package: Package, docs_dir: Path, path: Path) -> None:
    """Write a page documenting every table in a data package.

    The caller controls which tables are included and how their columns are ordered by
    what it puts in `package`. Tables appear in the order given by
    [`Package.get_sorted_resources`][pudl.metadata.classes.Package.get_sorted_resources].

    Args:
        package: The data package to document.
        docs_dir: The documentation source directory.
        path: File to write the page to.
    """
    write_page(path, "package.md.jinja", docs_dir=docs_dir, package=package)


def data_dictionary_to_md(docs_dir: Path = PUDL_DOCS_PATH) -> None:
    """Write the data dictionary, covering every table we publish.

    The columns of each table are sorted by name.

    Args:
        docs_dir: The documentation source directory.
    """
    logger.info("Exporting PUDL DB data dictionary metadata to Markdown.")
    names = tuple(sorted(resource.name for resource in all_resources()))
    package = Package.from_resource_ids(resource_ids=names)
    for resource in package.resources:
        resource.schema.fields = sorted(resource.schema.fields, key=lambda x: x.name)
    package_to_md(package, docs_dir=docs_dir, path=docs_dir / DATA_DICTIONARY_PAGE)


def _code_table(encoder: Encoder) -> dict[str, Any]:
    """Collect what the code tables page says about one table.

    Raises:
        ValueError: If the encoder isn't named for one of the PUDL tables.
    """
    assert encoder.name is not None, "Cannot document an Encoder without a name."
    return {
        "name": encoder.name,
        # The summary is the first paragraph of the table's full description.
        "description": find_resource(encoder.name).description.partition("\n\n")[0],
        "columns": list(encoder.df.columns),
        "rows": encoder.df.astype("string").fillna("").to_numpy().tolist(),
        "code_fixes": encoder.code_fixes,
    }


def codes_to_md(docs_dir: Path = PUDL_DOCS_PATH) -> None:
    """Write a page listing the codes and labels in every code table.

    A table with non-standard codes that PUDL replaces also lists the replacements.

    Args:
        docs_dir: The documentation source directory.
    """
    logger.info("Exporting code and label tables to Markdown.")
    encoders = [Encoder.from_code_id(name) for name in sorted(CODE_METADATA)]
    write_page(
        docs_dir / CODES_PAGE,
        "codemetadata.md.jinja",
        docs_dir=docs_dir,
        tables=[_code_table(encoder) for encoder in encoders],
    )


def usage_warnings_to_md(docs_dir: Path = PUDL_DOCS_PATH) -> None:
    """Write a page explaining the usage warnings that apply to our tables.

    Lists every warning in [`USAGE_WARNINGS`][pudl.metadata.warnings.USAGE_WARNINGS] that
    has a title, sorted alphabetically. Each section's anchor is the warning's key, so
    that table descriptions can link to `usage_warnings.html#harvested` and so on.

    Args:
        docs_dir: The documentation source directory.
    """
    logger.info("Exporting usage warnings to Markdown.")
    warnings = sorted(
        (
            {
                "key": key,
                "title": w.title,
                "description": w.description,
                "details": w.details,
            }
            for key, w in USAGE_WARNINGS.items()
            if w.title is not None
        ),
        key=lambda w: w["title"].lower(),
    )
    write_page(
        docs_dir / USAGE_WARNINGS_PAGE,
        "usage_warnings.md.jinja",
        docs_dir=docs_dir,
        warnings=warnings,
    )
