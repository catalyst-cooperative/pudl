# `pudl.metadata.ferc.accounts`

Compile each form's chart of accounts from 18 C.F.R. on eCFR.

Each form has its own chart of accounts:

- Form 1 (electric): 18 CFR Part 101
- Form 2 (natural gas): 18 CFR Part 201
- Form 6 (oil pipelines): 18 CFR Part 352
- Form 60 (service companies): 18 CFR Part 367

Form 714 has no chart of accounts.

The eCFR versioner API serves each part as XML. Parts 101 and 201 hold their charts in `<EXTRACT>` blocks of `<FP-n>` lines under `<HD1>`/`<HD2>` headings. Part 352 lists accounts as `<HD5>` headings plus one property table. Part 367 has one `<DIV8 TYPE="SECTION">` per account. The compact records are written to `package_data/fercN/accounts.json`, with the eCFR date they come from.

## `ACCOUNT_RE = re.compile('^(\\d{1,3}(?:[.-]\\d+)?)\\s+(.+?)\\s*$')`

## `ACCOUNT_REF_RE = re.compile('(\\d+)(?:[.-](\\d+))?(?:-(\\d+)(?:\\.(\\d+))?)?')`

## `CHART_TAGS = ('HD1', 'HD2', 'HD3', 'HD5', 'HED1')`

## `CHART_TITLES = {'balance sheet chart of accounts': 'balance_sheet', 'electric plant chart of accounts': 'electric_plant', 'gas plant accounts': 'gas_plant', 'income chart of accounts': 'income', 'retained earnings chart of accounts': 'retained_earnings', 'operating revenue chart of accounts': 'operating_revenue', 'operation and maintenance expense chart of accounts': 'om_expenses'}`

## `FORM60_CHARTS = {'balance_sheet': 'balance_sheet', 'service_company_property': 'service_company_property', 'income_statement': 'income', 'retained_earnings': 'retained_earnings', 'operating_revenue': 'operating_revenue', 'operation_and_maintenance_expense': 'om_expenses'}`

## `FORM6_RANGES = [(10, 19, 'balance_sheet', 'Assets'), (20, 49, 'balance_sheet', 'Assets'), (50, 77, 'balance_sheet', "Liabilities and Stockholders' Equity"), (100, 199, 'carrier_property', 'Carrier Property Accounts'), (200, 299, 'operating_revenue', 'Operating Revenues'), (300, 399, 'operating_expenses', 'Operations and Maintenance'), (500, 599, 'operating_expenses', 'General'), (600, 699, 'income', 'Income Accounts'), (700, 799, 'retained_income', 'Retained Income Accounts')]`

## `HYPHEN_SUB_ACCOUNT_RE = re.compile('^(\\d+)-\\d+$')`

## `MAJOR_RE = re.compile('\\s*\\(Major only\\)\\.?', re.IGNORECASE)`

## `NONMAJOR_RE = re.compile('\\s*\\(Nonmajor only\\)\\.?', re.IGNORECASE)`

## `RESERVED_RANGE_RE = re.compile('^(\\d{1,3}(?:\\.\\d+)?)-(\\d{1,3}(?:\\.\\d+)?)\\s+\\[Reserved\\]', re.IGNORECASE)`

## `SMALL_WORDS = {'and', 'or', 'of', 'the', 'for', 'to', 'in', 'on', 'a'}`

## `SUB_ACCOUNT_RE = re.compile('^(\\d+)\\.\\d+$')`

## `TOP_LEVEL_SECTIONS = {'assets and other debits': 'Assets and Other Debits', 'liabilities and other credits': 'Liabilities and Other Credits', 'liabilities and other credit': 'Liabilities and Other Credits'}`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `Trail`

Heading context while walking a chart: section, group levels, and O&M type.

### `chart = None`

### `group`

Join the group levels, skipping repeats.

### `heading(text)`

Update the trail from one `HD1`/`HD2` heading inside a chart.

### `reset()`

Clear all heading state (new chart or new numbered section).

## `account_sort_key(ref)`

Parse an account reference into a key that orders and compares accounts.

This is the only parser of account numbers. The key is `(account, sub-account, range end, range end's sub-account)`, with -1 for the parts a reference lacks.

The suffix is a sub-account number, not a decimal: `338.27` follows `338.6`. Form 6 writes sub-accounts with a dot or a hyphen, so `19-5` equals `19.5`.

## `add_hierarchy(records, form)`

Add `parent`, `implied` and (Form 60) `uses_form` to every record.

A sub-account with a dotted suffix (`117.1`) belongs to its parent (`117`). Form 6 also writes sub-accounts with a hyphen (`19-5`). When the CFR lists sub-accounts but never lists the parent, an `implied` parent record (no description) is added just before its first sub-account, whose placement it takes, so that a reference to the parent resolves.

## `compile_accounts(forms, date=None, out_dir=None, cache_dir=None)`

Compile `accounts.json` for each form from the eCFR text of its chart.

A file is only rewritten if its accounts have changed, so `ecfr_date` is the date of the text they were first compiled from and not of the latest check.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `forms` | `list[str]` | FERC form numbers to compile (`"1"`, `"2"`, `"6"`, `"60"`). | *required* |
| `date` | `str \| None` | eCFR date (`YYYY-MM-DD`) to compile. Defaults to the latest. | `None` |
| `out_dir` | `Path \| None` | Directory containing the `fercN` subdirectories to write. Defaults to `package_data`. | `None` |
| `cache_dir` | `Path \| None` | Where to cache downloaded XML. Defaults to a temporary directory. | `None` |

## `definition_only_accounts(root, listed, cite, with_major)`

Find accounts defined by an `<HD5>` heading but absent from the chart lists.

Each is placed beside the highest-numbered listed account with the same integer part (`403.1` beside `403`). Accounts with no such neighbour are reported and omitted.

## `expand_reserved_range(text)`

Expand `"112-113 [Reserved]"` or `"111.1-111.2 [Reserved]"` to accounts.

## `finish(rec, form, parent, implied)`

Return `rec` with the hierarchy fields in the documented key order.

## `form6_chart(account)`

Return (chart, section) for a Part 352 account number.

## `form6_groups(root)`

Map account -\> (section, group) from the captions in Part 352's `<EXTRACT>` blocks.

The balance sheet and income statement lists have no chart-title headings, so the captions (`Investments and Special Funds`, `current liabilities`...) are the only source for groups.

## `head_text(el)`

Return the text of an element's `<HEAD>` child.

## `parse_account_line(text, allow_flags)`

Split `"101 Electric plant (Major only)."` into its parts, or None.

## `parse_extract_form(xml, part, with_major)`

Parse the chart-of-accounts `<EXTRACT>` blocks of Part 101 or Part 201.

## `parse_form6(xml)`

Parse Part 352: `<HD5>` account headings, balance-sheet lines, property table.

## `parse_form60(xml)`

Parse Part 367: one record per `Account N, Title` section.

Sections that cover a range of accounts (`Accounts 500-598, ...`) become a single range record only if no individual section exists for any account in the range.

## `record(account, description, chart, section, group, operation_type, cite, flags, with_major, placement_inferred=False)`

Assemble one output record with a stable key order.

`placement_inferred` means the CFR does not list the account in a chart, so its chart, section, group and operation type are copied from a related account.

## `same_accounts(old, new)`

Whether two compiled files differ in nothing but the eCFR date they came from.

## `smart_title(text)`

Title-case text that is all lower or all upper case; leave mixed case alone.

## `text_of(el)`

Return whitespace-normalised text of an element and its descendants.
