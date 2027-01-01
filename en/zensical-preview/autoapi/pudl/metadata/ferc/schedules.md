# `pudl.metadata.ferc.schedules`

Compile `schedules.json` for FERC Forms 1, 2, 6, 60, and 714.

For each schedule of a FERC form, relate the schedule to the XBRL-derived tables, DBF-derived tables, PUDL tables, and FERC accounts that can be traced to a source (the blank form, the datapackage descriptors, or a table name). Tables and accounts that cannot be traced to a source are omitted.

FERC's regulations prescribe the forms but don't define their schedules, so the blank forms are the authority on what each one is called. `schedule` is the form's own name for it and `page` is the page it starts on. Forms 1, 2 and 6 have no names other than page numbers, so there the two are the same. A schedule FERC has dropped has a `final_report_year`; its page number may since have been reused.

Inputs:

- Blank form HTML: `docs/data_sources/fercN/fercN_blank_<date>.html`, and the quarterly forms: 3-Q for Forms 1 and 2, and 6-Q for Form 6. The latest edition of each says what schedules there are. Older editions only add the accounts they cite, so that a schedule's list covers every year of data and not just the current form.
- Descriptors of the raw Parquet tables, for their names: `$PUDL_OUTPUT/fercN_{xbrl,dbf}/datapackage.json`.
- `$PUDL_OUTPUT/fercN_{xbrl,dbf}_datapackage.json`, for the DOI of the raw data, which PUDL records nowhere else.
- PUDL's own table metadata, for the names of the PUDL tables.
- Hand-written titles and descriptions: `package_data/fercN/schedule_text.json`.
- `package_data/fercN/accounts.json` for Forms 1, 2, 6, and 60, the charts of accounts (compile them first with `compile_ferc_accounts`). Every account reference found in a schedule is classified against them: it goes in `ferc_accounts` if it is in the form's own chart and in `other_form_accounts` (keyed by form) if it is in another form's chart. Ranges are resolved to the chart accounts they contain, and a sub-account (117.1) belongs to its parent (117). References no chart confirms are left out and listed in `package_data/fercN/unconfirmed_accounts.json`.

The previously compiled files are never an input: the output depends only on the sources above, so stale content cannot survive a recompile. In `schedule_text.json`, `extra_dbf_tables` and `extra_xbrl_tables` place tables whose names do not say which schedule they belong to, `extra_accounts` adds references the form text does not cite, `extra_pudl_tables` adds PUDL tables whose names have no schedule number, `derived_pudl_tables` lists PUDL tables that combine the schedule with others, `exclude_accounts` (account -\> reason) removes one, and `other_form_accounts` (form -\> accounts) assigns references to another form's chart.

## `CELL_RE = re.compile('^\\(?(\\d{3}(?:\\.\\d+)?)(?:\\s*-\\s*(\\d{3}(?:\\.\\d+)?))?\\)?$')`

## `CITES = {'1': ['2'], '2': ['1'], '6': [], '60': ['1', '2']}`

## `FERC60_CELL_EXCLUDE = {'105': {'105'}}`

## `FERC60_CELL_MIN = {'303': 400}`

## `FERC60_FRONT = {'1': 'Identification and Corporate Officer Certification', '2': 'List of Schedules and Accounts'}`

## `FOLDED_PAGES = {'6': {'600a': '600'}}`

## `FORM_ORDER = ['1', '2', '6', '60']`

## `FRONT_PAGES = {'1', '2'}`

## `PAGES_WITHOUT_TEXT = {'1': {'450'}}`

## `QUARTERLY_FORMS = {'1': 'ferc3q_electric_blank', '2': 'ferc3q_gas_blank', '6': 'ferc6q_blank'}`

## `RANGE_RE = re.compile('\\d+(?:\\.\\d+)?-\\d+(?:\\.\\d+)?')`

## `ROMAN = {'i': 1, 'v': 5, 'x': 10, 'l': 50, 'c': 100}`

## `UNSCHEDULED_DBF_TABLES = {'ferc1': {'f1_audit_log', 'f1_codes_val', 'f1_col_lit_tbl', 'f1_email', 'f1_footnote_tbl', 'f1_load_file_names', 'f1_privilege', 'f1_respondent_id', 'f1_row_lit_tbl', 'f1_sched_lit_tbl', 'f1_security', 'f1_sys_error_log', 'f1_unique_num_val'}, 'ferc2': {'f2_admin', 'f2_email', 'f2_footnote_xref', 'f2_footnotes'}, 'ferc6': {'f6_email', 'f6_footnote_xref', 'f6_footnotes'}, 'ferc60': {'f60_admin', 'f60_footnotes'}}`

## `Unconfirmed = dict[str, list[str]]`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `Chart`

One form's chart of accounts, read from `fercN/accounts.json`.

### `accounts = {r['account'] for r in records}`

### `concrete = [r['account'] for r in records if not r['implied'] and not r.get('uses_form')]`

### `uses = {r['account']: r['uses_form'] for r in records if r.get('uses_form')}`

### `members(token)`

Return the chart's accounts inside range `token` (sub-accounts included).

## `blank_form_editions(pudl_repo, form, stem=None)`

Return every HTML edition of a blank form, latest first.

Takes the same arguments as [`latest_blank_form`](<#pudl.metadata.ferc.schedules.latest_blank_form>).

## `blank_forms(pudl_repo, form_num)`

Return the current annual blank form and, if there is one, the quarterly form.

## `build_ferc1_2_6(form_num, pudl_repo, output, charts)`

Build Form 1, 2, or 6, whose raw table names mostly carry the schedule number.

## `build_ferc60(pudl_repo, output, charts)`

Build Form 60, whose schedules have roman numerals as well as page numbers.

## `build_ferc714(pudl_repo, output)`

Build Form 714 (XBRL only), keyed by `<part>_<schedule>` like its tables.

## `clean(s)`

Collapse whitespace.

## `compile_schedules(forms, out_dir=None, accounts_dir=None)`

Compile `schedules.json` and `unconfirmed_accounts.json` for each form.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `forms` | `list[str]` | FERC form numbers to compile (`"1"`, `"2"`, `"6"`, `"60"`, `"714"`). | *required* |
| `out_dir` | `Path \| None` | Directory containing the `fercN` subdirectories to write. Defaults to `package_data`. | `None` |
| `accounts_dir` | `Path \| None` | Directory containing the compiled `fercN/accounts.json` files. Defaults to `package_data`. | `None` |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | if a raw table is on no schedule, so that a new or renamed table cannot be missed. |

## `dbf_schedule_key(table, known)`

Return the page a Form 1 or 2 DBF table name embeds, if it is a known schedule.

`f2_204_gas_plant` belongs to page 204. Most DBF names carry no page number, so those tables are placed by `extra_dbf_tables` in the text file.

## `dbf_tables_by_schedule(dbf, text, known)`

Map schedule -\> DBF tables, by the page in their names or by hand.

## `extract_accounts(text, min_digits=3)`

Extract FERC account references from schedule text.

Ranges (`Accounts 101-106`) come back as `"101-106"` tokens, not as every number in between.

Handles "Account 182.3", "Accounts 101-106", "Account Nos. 540 and 541", "accounts 500, 510, and 520", and parenthetical line labels such as "(801.5)" and "(120.1 thru 120.4, and 120.6)".

## `extract_cell_accounts(text, page)`

Return accounts that appear as standalone cells (e.g. `403-403.1`).

## `hand_placed(text, field, available)`

Return schedule -\> tables placed by hand in `field` of the text file.

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | if a placed table is not in the raw database, so a misspelled or renamed table cannot be published. |

## `latest_blank_form(pudl_repo, form, stem=None)`

Return the most recent HTML blank form for `form` (e.g. "ferc1").

`stem` is the start of the file name, if it is not `<form>_blank`.

## `load_charts(accounts_dir)`

Load the four account files; they must be compiled before the schedules.

## `load_text(form_num)`

Load hand-written titles/descriptions, keyed by schedule.

## `normalize_page(page)`

Strip leading zeros from a page reference: `001` -\> `1`, `230a` unchanged.

## `older_blank_forms(pudl_repo, form_num)`

Return the HTML editions that the ones in [`blank_forms`](<#pudl.metadata.ferc.schedules.blank_forms>) replaced.

## `older_texts(older, page, current)`

Return a schedule's text in each older edition, if it is still on the form.

## `parse_ferc714_form(path)`

Slice the Form 714 blank form by its "Part N - Schedule M." headings.

Returns {"02\_1": {"schedule": "Part II - Schedule 1", "page": "2", "title": ..., "text": ...}, ...} keyed like the XBRL table suffix.

## `parse_toc_form(path)`

Slice a blank form into per-schedule text using its List of Schedules links.

Returns a list of dicts with keys line, page, title, anchor, text.

## `pudl_tables_by_schedule(form, text, known)`

Map schedule -\> PUDL tables that hold its data, by `_schedNNN` name or by hand.

## `range_token(lo, hi)`

Return `"lo-hi"` for an ascending range, else the two endpoints' `lo`.

Ranges are kept as written; `resolve_refs` expands them against a chart so that numbers the chart does not have (a gap in 480-495) are never invented.

## `raw_data_dois(output, form)`

Return the Zenodo DOI each raw database in `output` was extracted from.

## `raw_tables(output, form, data_format)`

Return the names of a form's raw tables from their Parquet datapackage.

The descriptor also lists tables that are empty, which have no Parquet file.

## `read_account_list(text, number)`

Read the accounts and ranges in a list such as `"101 thru 106, and 114"`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `text` | `str` | A list of account numbers. | *required* |
| `number` | `str` | Regular expression for one account number. | *required* |

## `read_ferc60_pages(path)`

Return a Form 60 edition's schedules by page, and its pages by number (II = 2).

## `read_pages(forms)`

Return page -\> title and text from the annual form, then the quarterly one.

Pages can repeat within a form (e.g. two schedules on page 254), and the one with text is kept. A page in both forms keeps the annual title and has the text of both if they differ, so that accounts only the quarterly form cites are found.

## `resolve_refs(tokens, form, charts)`

Classify account references as this form's, another form's, or unconfirmed.

A single account resolves in the form's own chart first, otherwise in every chart the form can cite (`CITES`) that has it. A range resolves to the chart accounts inside it (`489` covers `489.1`-`489.4`; numbers the chart lacks are not invented), in the form's own chart or, if that has none, in the first other chart that does. A Form 60 range record (`500-598`) is kept as written and its members in the form it points to are added to that form's list. Returns `(own, other_form, unconfirmed)`.

## `roman_to_int(s)`

Convert a roman numeral (I..XXXIX) to an int.

## `schedule_accounts(form, schedule, tokens, new_text, charts)`

Combine the references found in a schedule with its hand-written overrides.

`extra_accounts` adds references the form text does not cite, `exclude_accounts` (account -\> reason) removes them, and `other_form_accounts` (form -\> accounts) assigns references to another form's chart when the text alone cannot tell. Returns `(own, other_form, unconfirmed)`, where `unconfirmed` holds the references that resolve in no chart.

## `schedule_record(entry, schedule, page, title, tables, accounts=([], {}))`

Assemble one output record. `entry` is the schedule's hand-written text.

## `sort_schedules(keys)`

Sort schedule keys numerically then alphabetically (`122` \< `122a`).

## `unplaced_tables(names, schedules)`

Return the raw tables in `names` that are on none of `schedules`.

DBF tables that are known to hold no schedule's data are left out.

## `warn_missing_text(form_num, pages)`

Warn of each page in the List of Schedules that has no text in the blank form.

FERC sometimes lists a schedule and leaves out its page. Then nothing in the form says what the schedule collects, or which accounts it uses.

## `write_json(path, data)`

Write JSON with `indent=2` and ASCII escapes.

## `xbrl_schedule_key(name, known)`

Return the schedule key for an XBRL table name (Forms 1, 2, 6).

The schedule number is the trailing number before `_duration`/`_instant` (ignoring Form 2's monthly `_m1`..`_m3` suffixes), optionally followed by a letter (`401a`, `600a`, `230b`). Keys with a letter suffix are used only if the schedule already exists as such, or no plain-number schedule exists. Tables whose names mislead are placed by `extra_xbrl_tables` in the text file.
