# `pudl.deploy.zenodo_metadata`

Gather Zenodo deposition metadata for a PUDL data release from repo sources.

Every monthly PUDL data release requires updating the Zenodo deposition's creators, keywords, version, and description. This module assembles that metadata programmatically from files already checked into the repo, instead of hand-editing it in the Zenodo web UI:

- Creators and keywords come from `.zenodo.json` (the same file GitHub's own Zenodo integration uses to archive the repository itself), so there's a single canonical place to update either list.
- The description body is extracted from the built documentation (`site/release_notes.html`) rather than by converting the Markdown again, since the release notes contain links to issues, users, other pages and Python objects that are only resolved when the documentation is built.

## `AWS_OPEN_DATA_REGISTRY_URL = 'https://registry.opendata.aws/catalyst-cooperative-pudl/'`

## `CONTACT_US_HTML = '<h1><strong>Contact Us</strong></h1>\n<p><strong>If you\'re using PUDL, we would love to hear from you!</strong> Even if it\'s just a note to let us know that you exist, and how you\'re using the software or data. Here\'s a bunch of different ways to get in touch:</p>\n<ul>\n<li><a href="https://github.com/catalyst-cooperative">Follow us on GitHub</a></li>\n<li>Use the <a href="https://github.com/catalyst-cooperative/pudl/issues">PUDL Github issue tracker</a> to let us know about any bugs or data issues you encounter</li>\n<li><a href="https://github.com/orgs/catalyst-cooperative/discussions">GitHub Discussions</a> is where we provide user support.</li>\n<li>Watch our <a href="https://github.com/orgs/catalyst-cooperative/projects/9">GitHub Project</a> to see what we\'re working on.</li>\n<li>Email us at <a href="mailto:hello@catalyst.coop">hello@catalyst.coop</a> for private communications.</li>\n<li>On Mastodon: <a href="https://mastodon.energy/@catalystcoop">@CatalystCoop@mastodon.energy</a></li>\n<li>On BlueSky: <a href="https://bsky.app/profile/catalyst.coop">@catalyst.coop</a></li>\n<li>Connect with us <a href="https://www.linkedin.com/company/catalyst-cooperative/">on LinkedIn</a></li>\n<li>Play with our data and notebooks <a href="https://www.kaggle.com/catalystcooperative">on Kaggle</a></li>\n<li>Combine our data with ML models <a href="https://huggingface.co/catalyst-cooperative">on HuggingFace</a></li>\n<li>Learn more about us on our website: <a href="https://catalyst.coop">https://catalyst.coop</a></li>\n<li>Subscribe to our announcements list for <a href="https://catalyst.coop/updates">email updates</a>.</li>\n</ul>'`

## `DOCS_BASE_URL = 'https://docs.catalyst.coop/pudl/en'`

## `GCS_BUCKET_URL = 'gs://pudl.catalyst.coop'`

## `GITHUB_REPO_URL = 'https://github.com/catalyst-cooperative/pudl'`

## `S3_BUCKET_URL = 's3://pudl.catalyst.coop'`

## `logger = get_logger(__name__)`

## `build_related_resources(version_tag, github_archive_doi_url)`

Build the "Other Resources" description footer and matching related\_identifiers.

The same three release-specific URLs (versioned docs, GitHub release tag, and the GitHub-repo Zenodo software archive) are surfaced twice: once as human-readable links in the description footer, and once as structured Zenodo `related_identifiers` entries so DataCite/OpenAIRE can index the relationships.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `version_tag` | `str` | The release version tag, e.g. `"v2026.8.0"`. | *required* |
| `github_archive_doi_url` | `str \| None` | Resolvable DOI URL of the GitHub-repo Zenodo software archive for this release (e.g. `https://doi.org/10.5281/zenodo.XXXXX`), or `None` on the sandbox server, where GitHub's Zenodo integration never publishes. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `tuple[str, list[dict]]` | A `(footer_html, related_identifiers)` tuple. |

## `get_data_license_id()`

Get the Zenodo license ID for the PUDL data release.

`pudl.metadata.sources.SOURCES["pudl"]["license_pudl"]` is the authoritative record of what license PUDL's own outputs (as opposed to the raw inputs we archive, which can carry their own separate licenses) are released under. This looks up which `pudl.metadata.constants.LICENSES` key that entry corresponds to, since that key (e.g. `"cc-by-4.0"`) is the ID Zenodo's API expects.

Returns:

| Type | Description |
| --- | --- |
| `str` | The Zenodo license ID, e.g. `"cc-by-4.0"`. |

## `get_latest_release_tag(repo_root)`

Get the most recently released PUDL version tag reachable from `HEAD`.

Used as a stand-in release tag for sandbox test runs, which aren't publishing a real new version and so have no real release tag of their own to look up release notes for.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `repo_root` | `Path` | Path to the repo's working tree. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `str` | The most recent reachable release tag, e.g. `"v2026.8.0"`. |

## `load_zenodo_json(path)`

Read creators and keywords out of `.zenodo.json`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `path` | `Path` | Path to the repo's `.zenodo.json` file. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `tuple[list[dict], list[str]]` | A `(creators, keywords)` tuple. `creators` entries are already in the shape the Zenodo deposit API expects (`name`, `affiliation`, `orcid`). |

## `render_release_notes_html(docs_html_dir, version_tag)`

Extract one version's section out of the built release notes HTML.

The section starts at the version's `<h2>` heading, and ends before the next one. The permalink on each heading is removed. The `<h1>` of the page is its "PUDL Release Notes" title, but the description is a standalone document rather than a part of that page, so every heading is bumped up one level and the version heading becomes the top-level `<h1>`. Relative links (to other docs pages, or same-page anchors) are rewritten to absolute URLs under the versioned docs site, since the description lives outside the docs site.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_html_dir` | `Path` | Path to the built documentation, produced by `pixi run docs-build`. | *required* |
| `version_tag` | `str` | The release version tag, e.g. `"v2026.8.0"`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `str` | An HTML fragment containing just that version's release notes. |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If the given version's section can't be found. |

## `verify_git_tag_checked_out(tag, repo_root)`

Raise if the working tree at `repo_root` isn't exactly the given git tag.

Release notes, creators, and keywords are all read live from the working tree rather than from Zenodo or any other tag-pinned source, so producing metadata for a specific release requires actually having that release's tag checked out -- running from a later (or earlier) commit can silently pick up different release notes text, a different author/keyword list, etc.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `tag` | `str` | The expected git tag, e.g. `"v2026.8.0"`. | *required* |
| `repo_root` | `Path` | Path to the repo's working tree to check. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If `tag` can't be resolved, or doesn't point at the working tree's current `HEAD`. |
