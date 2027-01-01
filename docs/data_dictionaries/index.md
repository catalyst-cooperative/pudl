<a id="data-dictionaries"></a>

# Other Data Dictionaries

## Raw, Unprocessed Data

Certain raw datasets (e.g. FERC Form 1) require additional effort to process. We load
these raw sources into SQLite databases before feeding them into the PUDL data pipeline.
The dictionaries below provide key metadata on these raw sources including table name,
table description, links to corresponding database tables, raw file names, page numbers,
and data reporting frequency.

- [Raw FERC Form 1 Data Dictionary](ferc1_db.md)

## FERC Schedules and Accounts

Each FERC form is organized into schedules, and Forms 1, 2, 6 and 60 report against a
chart of accounts defined in 18 C.F.R. The pages below list every schedule and account
of each form, and the raw XBRL, DBF and PUDL tables that hold the data for each
schedule. They are generated from the compiled metadata described in
[FERC charts of accounts and schedule indexes](../data_access.md#access-ferc-metadata).

- [FERC Form 1 Schedules and Accounts](ferc1_schedules_accounts.md)
- [FERC Form 2 Schedules and Accounts](ferc2_schedules_accounts.md)
- [FERC Form 6 Schedules and Accounts](ferc6_schedules_accounts.md)
- [FERC Form 60 Schedules and Accounts](ferc60_schedules_accounts.md)
- [FERC Form 714 Schedules and Accounts](ferc714_schedules_accounts.md)

## Code Descriptions

This section contains mappings of codes in the raw tables to their corresponding labels
and descriptions in the processed PUDL database tables. For example, the code, NV,
represents the full description "Never to exceed" in the
core_eia_codes_averaging_periods table.

- [PUDL Code Metadata](codes_and_labels.md)

## Usage Warnings

- [PUDL Usage Warnings](usage_warnings.md)
