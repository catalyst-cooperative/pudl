"""Render the documentation's Jinja templates to Markdown pages."""

from functools import cache, partial
from pathlib import Path

import jinja2

from pudl.docs.markdown import (
    anchor,
    escape,
    link_names,
    table_anchor,
    table_cell,
)
from pudl.metadata.classes import all_resources


def get_environment(templates_dir: Path) -> jinja2.Environment:
    """Return a Jinja environment for the Markdown templates in `templates_dir`.

    The helpers in [`pudl.docs.markdown`][] are available as filters. Values aren't
    HTML-escaped, because the templates produce Markdown and the text they render is
    our own hand-written Markdown. Tags on their own lines leave no blank lines behind.

    Args:
        templates_dir: Directory containing the Jinja templates.
    """
    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(templates_dir),
        autoescape=False,  # noqa: S701
        trim_blocks=True,
        lstrip_blocks=True,
        undefined=jinja2.StrictUndefined,
        keep_trailing_newline=True,
    )
    env.filters |= {
        "anchor": anchor,
        "escape_markdown": escape,
        "table_anchor": table_anchor,
        "table_cell": table_cell,
    }
    return env


@cache
def _table_names() -> frozenset[str]:
    """Return the names of all the PUDL tables, which are slow to collect."""
    return frozenset(res.name for res in all_resources())


def write_page(path: Path, template_name: str, docs_dir: Path, **context) -> None:
    """Render a template to a Markdown page, linking the tables that it mentions.

    Args:
        path: File to write. An existing file is overwritten, and its parent directory
            must already exist.
        template_name: Name of a template in the `templates` directory of `docs_dir`.
        docs_dir: The documentation source directory.
        context: Values to render the template with.

    Raises:
        FileNotFoundError: If the parent directory of `path` doesn't exist.
        jinja2.TemplateNotFound: If the template doesn't exist.
        jinja2.UndefinedError: If the template uses a value that isn't in `context`.
    """
    env = get_environment(docs_dir / "templates")
    link = partial(
        link_names, tables=_table_names(), page=path.relative_to(docs_dir).as_posix()
    )
    rendered = env.get_template(template_name).render(**context)
    path.write_text(link(rendered), encoding="utf-8")
