# `pudl.docs.ferc`

Prepare the compiled FERC metadata for rendering in the documentation.

The data dictionary pages for each FERC form are generated from the compiled `schedules.json` and `accounts.json` files at docs build time, so the JSON files remain the only copy of the metadata. This module turns the records into the Markdown fragments and anchors the page template needs. Every schedule and account gets its own anchor, e.g. `ferc1-schedule-204` and `ferc1-account-101-1`, so it can be linked individually.

## `CHART_TITLES = {'balance_sheet': 'Balance sheet', 'carrier_property': 'Carrier property', 'electric_plant': 'Electric plant', 'gas_plant': 'Gas plant', 'income': 'Income', 'om_expenses': 'Operation and maintenance expenses', 'operating_expenses': 'Operating expenses', 'operating_revenue': 'Operating revenue', 'retained_earnings': 'Retained earnings', 'retained_income': 'Retained income', 'service_company_property': 'Service company property'}`

Display titles for the charts of accounts, which are keyed by snake case names.

## `ECFR_URL = 'https://www.ecfr.gov/current/title-18'`

Base URL of Title 18 of the eCFR.

## `PREVIEW_URL = 'https://data.catalyst.coop/preview'`

Base URL of the PUDL Data Viewer table previews.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_account_details(form, rec, show_cite)`

Summarize the flags of an account record as one line of Markdown.

## `_account_refs(form, accounts, known)`

## `_charts(form, accounts)`

Group the accounts by chart, in order of appearance.

## `_cite_link(cite)`

## `_form_link(text, form, form_anchor)`

## `_link(text, url)`

## `_schedules(form, schedules, accounts, known_tables)`

## `account_anchor(form, account)`

Return the ID of an account's row in its form's chart of accounts.

## `cfr_url(cite)`

Return the eCFR URL for a citation like `18 CFR Part 101` or `18 CFR 367.1010`.

## `ferc_page_paths(docs_dir=PUDL_DOCS_PATH)`

Return the paths of the generated schedule and account pages.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_dir` | `Path` | The documentation source directory. | `PUDL_DOCS_PATH` |

Returns:

| Type | Description |
| --- | --- |
| `list[Path]` | One path per form in [`pudl.metadata.ferc.FERC_FORMS`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/ferc/index.html#pudl.metadata.ferc.FERC_FORMS>), in the same order. The files need not exist yet. |

## `ferc_schedules_accounts_to_md(docs_dir=PUDL_DOCS_PATH)`

Write a page of schedules and accounts for every FERC form.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `docs_dir` | `Path` | The documentation source directory. It must contain the `ferc_schedules_accounts.md.jinja` template and an existing `data_dictionaries/` output directory. | `PUDL_DOCS_PATH` |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If a schedule refers to a table or account that doesn't exist. |

## `form_page_context(form, pudl_tables)`

Build the template context for one FERC form's schedules and accounts page.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `form` | `str` | The form number, e.g. `"1"` or `"714"`. | *required* |
| `pudl_tables` | `Collection[str]` | Names of all the PUDL tables. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If a schedule refers to a PUDL table or account that doesn't exist, so that a stale reference fails the docs build instead of rendering a dead link. |

## `schedule_anchor(form, rec)`

Return the ID of a schedule's section.

The ID uses the page the schedule starts on. FERC reuses the pages of schedules it drops, so a dropped schedule's ID also has its final report year. Form 714's list of schedules is the only schedule with no page.

## `schedule_title(rec)`

Return a schedule's title, with the name or page number the form gives it.
