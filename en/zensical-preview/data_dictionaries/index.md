# Other Data Dictionaries

## Raw, Unprocessed Data

Certain raw datasets (e.g. FERC Form 1) require additional effort to process. We load these raw sources into SQLite databases before feeding them into the PUDL data pipeline. The dictionaries below provide key metadata on these raw sources including table name, table description, links to corresponding database tables, raw file names, page numbers, and data reporting frequency.

- [Raw FERC Form 1 Data Dictionary](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_db.html>)

## FERC Schedules and Accounts

Each FERC form is organized into schedules, and Forms 1, 2, 6 and 60 report against a chart of accounts defined in 18 C.F.R. The pages below list every schedule and account of each form, and the raw XBRL, DBF and PUDL tables that hold the data for each schedule. They are generated from the compiled metadata described in [FERC charts of accounts and schedule indexes](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html#access-ferc-metadata>).

- [FERC Form 1 Schedules and Accounts](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html>)
- [FERC Form 2 Schedules and Accounts](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html>)
- [FERC Form 6 Schedules and Accounts](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html>)
- [FERC Form 60 Schedules and Accounts](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc60_schedules_accounts.html>)
- [FERC Form 714 Schedules and Accounts](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc714_schedules_accounts.html>)

## Code Descriptions

This section contains mappings of codes in the raw tables to their corresponding labels and descriptions in the processed PUDL database tables. For example, the code, NV, represents the full description "Never to exceed" in the core\_eia\_codes\_averaging\_periods table.

- [PUDL Code Metadata](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/codes_and_labels.html>)

## Usage Warnings

- [PUDL Usage Warnings](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/usage_warnings.html>)
