"""Keep addresses from the time when our docs were built with Sphinx working.

Most pages have the same address as before, and the few that moved are listed under
`redirects` in `zensical.toml`. Two kinds of address changed for every page, which is too
many to list there:

- The API reference for a module was at `autoapi/pudl/helpers/index.html`, and is now at
  `autoapi/pudl/helpers.html`. The address of a package hasn't changed.
- The Markdown copy of `page.html` was at `page.html.md`, and is now at `page.md`.

The `docs-build` and `docs-check` pixi tasks run this after Zensical has built the site.
Remove it once we no longer care about links to the old addresses.
"""

import shutil
from pathlib import Path

from pudl import PUDL_DOCS_PATH

SITE_PATH = PUDL_DOCS_PATH.parent / "site"
"""Where Zensical writes the site. Must match `site_dir` in `zensical.toml`."""

REDIRECT = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Redirecting...</title>
  <link rel="canonical" href="{url}">
  <script>location.replace("{url}" + location.hash)</script>
  <meta http-equiv="refresh" content="0; url={url}">
</head>
<body>This page has moved to <a href="{url}">{url}</a>.</body>
</html>
"""


def write_legacy_urls(site_dir: Path = SITE_PATH) -> None:
    """Add redirects and copies to a built site at the addresses that Sphinx used.

    Args:
        site_dir: The directory containing the site that Zensical built.

    Raises:
        FileNotFoundError: If the site has no API reference, which means that it hasn't
            been built, or that its layout has changed.
    """
    api_dir = site_dir / "autoapi"
    if not api_dir.is_dir():
        raise FileNotFoundError(f"No API reference found in {site_dir}.")

    # List the pages first, since we're about to add more of them.
    for page in list(site_dir.rglob("*.md")):
        old_page = page.with_suffix(".html")
        if page.is_relative_to(api_dir) and page.stem != "index":
            old_page = page.with_suffix("") / "index.html"
            old_page.parent.mkdir(exist_ok=True)
            old_page.write_text(REDIRECT.format(url=f"../{page.stem}.html"))
        shutil.copyfile(page, old_page.with_name(f"{old_page.name}.md"))


if __name__ == "__main__":
    write_legacy_urls()
