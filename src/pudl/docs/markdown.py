"""Helpers for writing Markdown pages from PUDL's metadata.

Table and column descriptions are plain Markdown that makes sense anywhere, so they name
other tables like this: `core_eia860__scd_ownership`. In the docs those names should
be links, which [`link_names`][pudl.docs.markdown.link_names] takes care of when a page
is written. That way nobody has to know the address of a table's documentation to write
a description.
"""

import os.path
import re
from collections.abc import Collection
from pathlib import PurePosixPath

DATA_DICTIONARY_PAGE = "data_dictionaries/pudl_db.md"
"""Page documenting every PUDL table, relative to the docs directory."""


def anchor(label: str) -> str:
    """Convert a label to the ID used in links, e.g. `ferc1-account-101-1`.

    These are the IDs that Sphinx derived from the same labels when it built our docs,
    so existing links to a specific table, account or schedule keep working.
    """
    return re.sub(r"[^a-z0-9]+", "-", label.lower()).strip("-")


def table_anchor(name: str) -> str:
    """Return the ID of a table's section in the data dictionary.

    An `_core` table can't share an ID with the `core` table of the same name, so
    names that start with an underscore get a prefix.
    """
    return f"i-{anchor(name)}" if name.startswith("_") else anchor(name)


def table_link(name: str, page: str) -> str:
    """Link to a table's section in the data dictionary.

    Args:
        name: Name of the PUDL table.
        page: Page the link will appear on, relative to the docs directory.
    """
    target = os.path.relpath(DATA_DICTIONARY_PAGE, PurePosixPath(page).parent)
    if page == DATA_DICTIONARY_PAGE:
        target = ""
    return f"[`{name}`]({target}#{table_anchor(name)})"


def link_names(text: str, tables: Collection[str], page: str) -> str:
    """Turn table names and Python objects in backticks into links to their docs.

    Anything in backticks that is exactly the name of a table links to the data
    dictionary, and any dotted path like `pudl.output.ferc1.Exploder` links to the API
    reference. Names that are already the text of a link are left alone.

    Args:
        text: The Markdown to add links to.
        tables: Names of all the PUDL tables.
        page: Page the text will appear on, relative to the docs directory.
    """

    def link(match: re.Match) -> str:
        name = match[1]
        if name in tables:
            return table_link(name, page)
        # Zensical looks up the object, and a strict build fails if there isn't one.
        return f"[`{name}`][]" if name.startswith("pudl.") else match[0]

    return re.sub(r"(?<![\[`])`(\w+(?:\.\w+)*)`(?!`)", link, text)


def escape(text: str | None) -> str:
    """Escape characters that Markdown would treat as markup and collapse whitespace.

    Only an underscore at the start of a word can begin emphasis, so names like
    `plant_id_eia` are left as they are.
    """
    if not text:
        return ""
    text = re.sub(r"([\\*`|\[\]]|(?<!\w)_)", r"\\\1", " ".join(text.split()))
    # Python-Markdown doesn't recognize a backslash before an angle bracket.
    return text.replace("<", "&lt;")


def table_cell(text: str | None) -> str:
    """Fit Markdown text into one cell of a table.

    A cell is a single line, and any pipe outside of a code span would start a new cell.
    """
    parts = re.split(r"(`[^`]*`)", " ".join((text or "").split()))
    return "".join(
        part if part.startswith("`") else re.sub(r"(?<!\\)\|", r"\\|", part)
        for part in parts
    )
