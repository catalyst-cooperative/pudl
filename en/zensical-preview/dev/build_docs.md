# Building the Documentation

Our documentation is written in Markdown. We use [Zensical](<https://zensical.org>) to build it, and publish it to [GitHub Pages](<https://docs.catalyst.coop/pudl>) via the `build-deploy-docs` GitHub Action. The site is configured in `zensical.toml`.

To see your changes as you edit the documentation, start a local server that rebuilds the site and reloads the page whenever you save a file:

```console
$ pixi run docs-serve
```

To build the whole site from scratch, exactly as it will be published, use `docs-build`. It takes less than a minute, and writes the site to the `site` directory in the root of the repository. It fails if there are any broken links between our own pages, or to a Python object that doesn't exist:

```console
$ pixi run docs-build
```

The `docs-check` task does the same thing for our CI, and also measures the test coverage of the code that generates pages.

To check the links to other websites, use `docs-linkcheck`:

```console
$ pixi run docs-linkcheck
```

It takes several minutes, because some sites limit how quickly we can check them. Links that it should skip are listed under `[tool.lychee]` in `pyproject.toml`.

## Pages that are generated

Some of the pages don't exist in the repository, because they're generated from other sources before the site is built:

- The [PUDL Data Dictionary](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html>), the pages about each of our data sources, the FERC schedules and accounts, the code tables, the usage warnings, and the lists of citations are written by [`pudl.docs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/docs/index.html#pudl.docs>) using the templates in `docs/templates` and the metadata in [`pudl.metadata`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/index.html#pudl.metadata>). To change one of these pages, edit its template or the metadata.
- The API reference is written by Zensical, using the docstrings in our source code. New modules are included automatically.

All of the `docs` tasks generate the pages first. They stay in `docs` after the build so that you can inspect them, but Git ignores them. While `docs-serve` is running, you can update them by running this command in another terminal:

```console
$ pixi run docs-generate
```

Remove the site and all of the generated pages with `docs-clean`:

```console
$ pixi run docs-clean
```

## Writing documentation

We use [the Markdown that Zensical supports](<https://zensical.org/docs/authoring/markdown/>), which includes [admonitions](<https://zensical.org/docs/authoring/admonitions/>), [content tabs](<https://zensical.org/docs/authoring/content-tabs/>) and [Mermaid diagrams](<https://zensical.org/docs/authoring/diagrams/>). Our pre-commit hooks format the pages, and check them for common mistakes. A few things are specific to PUDL:

- Link to another page using the relative path to its Markdown file, such as `[Testing PUDL](testing.md#running-the-tests)`.
- Link to a Python object with its full import path: ``[`pudl.helpers`][]`` or ``[`Resource`][pudl.metadata.classes.Resource]``. This also works for the other projects listed under `inventories` in `zensical.toml`. Docstrings need the full path too, even for objects in the same module.
- Link to a table by its name: ``[`core_eia860__scd_ownership`][]``. In our metadata and templates, put the name in backticks and it will become a link.
- Refer to issues as `#1234`, to pull requests as `!1234`, and to GitHub users as `@username`.
- Descriptions of tables and columns are also Markdown, but they're read in many places other than our documentation. Use complete URLs for any links that they contain.
- If you move or rename a page, add its old address to `redirects` in `zensical.toml`. Addresses that changed when we stopped using Sphinx are handled separately, by `pudl.docs.legacy_urls`.

## Documentation for AI agents

The site includes a Markdown copy of every page, at the same address with `.md` instead of `.html`. They're listed in [llms.txt](<https://docs.catalyst.coop/pudl/en/latest/llms.txt>).
