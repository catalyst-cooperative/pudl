# `pudl.docs.legacy_urls`

Keep addresses from the time when our docs were built with Sphinx working.

Most pages have the same address as before, and the few that moved are listed under `redirects` in `zensical.toml`. Two kinds of address changed for every page, which is too many to list there:

- The API reference for a module was at `autoapi/pudl/helpers/index.html`, and is now at `autoapi/pudl/helpers.html`. The address of a package hasn't changed.
- The Markdown copy of `page.html` was at `page.html.md`, and is now at `page.md`.

The `docs-build` and `docs-check` pixi tasks run this after Zensical has built the site. Remove it once we no longer care about links to the old addresses.

## `REDIRECT = '<!doctype html>\n<html lang="en">\n<head>\n  <meta charset="utf-8">\n  <title>Redirecting...</title>\n  <link rel="canonical" href="{url}">\n  <script>location.replace("{url}" + location.hash)</script>\n  <meta http-equiv="refresh" content="0; url={url}">\n</head>\n<body>This page has moved to <a href="{url}">{url}</a>.</body>\n</html>\n'`

## `SITE_PATH = PUDL_DOCS_PATH.parent / 'site'`

Where Zensical writes the site. Must match `site_dir` in `zensical.toml`.

## `write_legacy_urls(site_dir=SITE_PATH)`

Add redirects and copies to a built site at the addresses that Sphinx used.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `site_dir` | `Path` | The directory containing the site that Zensical built. | `SITE_PATH` |

Raises:

| Type | Description |
| --- | --- |
| `FileNotFoundError` | If the site has no API reference, which means that it hasn't been built, or that its layout has changed. |
