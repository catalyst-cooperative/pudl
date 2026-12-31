---
name: compile-ferc-metadata
description: >
  Compile, update and review PUDL's FERC chart-of-accounts and schedule indexes
  (package_data/ferc{N}/accounts.json, schedules.json, schedule_text.json,
  unconfirmed_accounts.json) for FERC Forms 1, 2, 6, 60 and 714. Use this skill when a
  maintainer needs to add or update schedule descriptions, handle a new blank form
  edition, an eCFR change, or new XBRL, DBF or PUDL tables, resolve unconfirmed account
  references, or add a FERC form. It covers what to write by hand, what the compilers
  derive, and how to verify the result.
license: MIT
compatibility: >
  Run from a PUDL checkout with the pixi environment installed. Needs network access to
  www.ecfr.gov, and $PUDL_OUTPUT pointing at a complete ETL run's raw FERC
  outputs (the ferc{N}_xbrl and ferc{N}_dbf directories of Parquet files).
metadata:
  author: Catalyst Cooperative
  email: hello@catalyst.coop
---

# Compiling FERC schedule and account metadata

PUDL publishes two machine-readable indexes for each FERC form it covers:

- `accounts.json` (Forms 1, 2, 6, 60): the form's chart of accounts, from 18 C.F.R.
- `schedules.json` (Forms 1, 2, 6, 60, 714): one record per schedule of the form, including schedules FERC has dropped, relating it to the XBRL tables, DBF tables, PUDL tables and FERC accounts that hold or describe its data.

They live in `src/pudl/package_data/ferc{N}/`, appear on the data dictionary pages in the docs, and are published beside the raw FERC datapackages as `ferc{N}_accounts.json` and `ferc{N}_schedules.json`.
Agents and people use them to answer "where is the data for Schedule 204?" and "which schedules cite Account 182.3?", so a wrong entry is worse than a missing one.

Read the "FERC charts of accounts and schedule indexes" section of `docs/dev/metadata.rst` first.
This skill covers the work that needs judgement, and how to check it.

## The annual update

Update the metadata about once a year, when the new year of FERC data is integrated, and whenever FERC changes a form.
The sources are scattered, irregularly updated and only partly official, so this is a documented routine and not an automatic pipeline.
What makes it traceable is that every input and output is in git and every judgement call is in the log.

These are the steps in order.
The numbered stages they refer to are the sections further down, which say how to do each part of the work.

1. **Read the history.**
   [The update log](references/update-log.md) records what was done before and what was left open, and [the table of sources](references/sources.md) says where each source comes from and how to check it.
2. **Recompile before you change anything**, with both commands in the next step.
   There should be no `git diff`.
   If there is one, find out why and commit it separately, so that later changes can only come from the new sources.
3. **Check each source** in that table for a newer version, and update its "last checked" date even if nothing is new.
   If FERC has a new edition of the blank forms, [add it](#adding-a-new-edition-of-the-blank-forms).
   Then **recompile** the accounts ([Stage 1](#stage-1-charts-of-accounts)) and then the schedules, placing any new tables ([Stage 3](#stage-3-tables)) and resolving any new account references ([Stage 4](#stage-4-account-references)).
   Read the warnings and the `git diff`, and if nothing changed, skip to step 6.
4. **Get the worklist** with `pixi run ferc_schedule_worklist`, and edit only the text of the schedules on it ([Stage 2](#stage-2-schedule-text)).
5. **Check** the result ([Stage 5](#stage-5-check)), including `pixi run ferc_schedule_worklist --check`.
6. **Write a log entry**: what you checked, what changed and why, each judgement call, and what is still open.

## Division of labor

Two compilers do the mechanical work, deterministically and from sources:

- `pixi run compile_ferc_accounts 1 2 6 60` parses the eCFR text of Part 101, 201, 352 and 367 (`src/pudl/metadata/ferc/accounts.py`).
- `pixi run compile_ferc_schedules 1 2 6 60 714` slices each blank form into schedules, places XBRL, DBF and PUDL tables by name, and classifies every account reference against the charts (`src/pudl/metadata/ferc/schedules.py`).

**Never edit `accounts.json`, `schedules.json` or `unconfirmed_accounts.json` by hand.**
Change the compiler or its inputs and recompile, so the next person can reproduce the file.

You write one input file per form, `package_data/ferc{N}/schedule_text.json`.
It has one entry for each schedule, and the entry's key says which schedule it is:

- Forms 1, 2, 6 and 60: the page the schedule starts on, such as `"204"`.
- Form 714: the part and schedule number as they appear in the XBRL table names, such as `"02_1"` for Part II - Schedule 1.
- A schedule FERC has dropped: its page and `_retired`, such as `"429_retired"`, because a current schedule may have the same page.

Each entry can have these fields:

| Field                 | Meaning                                                                                                                                                                                                                                                                             |
| --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `title`               | Only where the blank form's List of Schedules has no title, or one with a typo or abbreviations; see [Titles](#titles): a few schedules in Forms 1, 2 and 6, and every Form 714 schedule.                                                                                                                                              |
| `description`         | What the schedule collects; see the guidance below. Every schedule needs one.                                                                                                                                                                                                       |
| `extra_dbf_tables`    | DBF tables you can confirm belong to the schedule but whose names do not embed its page number.                                                                                                                                                                                     |
| `extra_xbrl_tables`   | XBRL tables whose names give the wrong page number, such as `system_map_522_duration` for Schedule 522.1.                                                                                                                                                                           |
| `extra_accounts`      | Accounts the schedule uses but no HTML edition of the form cites.                                                                                                                                                                                                                       |
| `exclude_accounts`    | References the compiler would add but that are wrong. Each key is an account and its value is the reason, which is required: `{"457": "reason"}`.                                                                                                                                   |
| `other_form_accounts` | Accounts that belong to another form's chart, where the number alone is ambiguous. Each key is the number of the form whose chart the schedule means, and its value is a list of accounts in that chart: `{"1": ["183"]}` on a Form 2 schedule means Account 183 of Form 1's chart. |
| `extra_pudl_tables`   | PUDL tables that hold only this schedule's data but have no `_schedNNN` in their names, such as all of Form 714's.                                                                                                                                                                  |
| `derived_pudl_tables` | PUDL tables that combine this schedule with others, such as `out_ferc1__yearly_rate_base`. List the table on every schedule it uses.                                                                                                                                                |
| `final_report_year`   | Dropped schedules only: the final year FERC required it.                                                                                                                                                                                                                            |
| `roman_numeral`       | Dropped Form 60 schedules only: the schedule's roman numeral, if it had one. Current schedules' numerals come from the blank form.                                                                                                                                                  |

The compiler rejects any other field, so a misspelled one is caught.

## What you need

Set `PUDL_OUTPUT` to a directory holding a complete ETL run's FERC outputs:

- `ferc{N}_xbrl/` for every form, with the data from 2021 on;
- `ferc{N}_dbf/` for Forms 1, 2, 6 and 60, with the data up to 2020.

Each directory has one Parquet file per table, and a `datapackage.json` that lists the tables and their columns.
To look inside a table, query its file, for example with DuckDB: `SELECT * FROM 'ferc6_dbf/f6_s0_sched_info.parquet'`.
A table that is in `datapackage.json` but has no file is empty.

PUDL writes these descriptors when it extracts the raw data, but not when it reuses a nightly build.
If one is missing, take it from `ferc{N}_xbrl.zip` or `ferc{N}_dbf.zip` in the published nightly outputs.
The compiler also reads the DOI of the raw data from `ferc{N}_xbrl_datapackage.json` and `ferc{N}_dbf_datapackage.json` in `PUDL_OUTPUT` itself.

The names of the PUDL tables come from PUDL's own metadata, so they need no outputs.

The blank forms are in the repo: `docs/data_sources/ferc{N}/ferc{N}_blank_<date>.{html,pdf}`.
The date in a file name puts the editions in order.
Read the latest, and consult older editions only to answer a specific question about an older filing.
Prefer the HTML.
The compiler takes the list of schedules and their titles from the latest HTML edition, and only accounts from the older ones.

Never read a blank form or a CFR part into context whole.
The forms and parts are hundreds of kilobytes.
Slice out the schedule or account you need:

```python
from pudl.metadata.ferc.schedules import latest_blank_form, parse_toc_form
import pudl

form = latest_blank_form(pudl.PUDL_ROOT_PATH, "ferc2")
schedules = {s["page"]: s for s in parse_toc_form(form)}  # page, title, anchor, text
print(schedules["204"]["title"], schedules["204"]["text"][:3000])
```

`parse_toc_form` uses the "List of Schedules" on page 2 of the form.
Form 714's form is parsed by `parse_ferc714_form` in the same module.

To read one account's regulatory text, use the `scripts/fetch_ferc_account.py` script in the `pudl` skill, with the form and the account: `python fetch_ferc_account.py 1 182.3`.
Add `--date 2023-01-01` to read an earlier edition.
If the installed version of the `pudl` skill doesn't have the script, find the account in the form's CFR part on [the eCFR website](https://www.ecfr.gov/current/title-18).

## Adding a new edition of the blank forms

FERC publishes a zip file for each form and version, and [a maintainer has to download them](references/sources.md#fercs-yearly-eforms-update).
Each has the blank forms as `Blank_Rendered_Sample_Form_*.html`.
Ignore the files called only `Rendered_Sample_*`, which are filled in with sample data.

| Zip file | File in it, after `Blank_Rendered_Sample_Form_` | Name in `docs/data_sources/`                 |
| -------- | ----------------------------------------------- | -------------------------------------------- |
| Form 1   | `1.html`                                        | `ferc1/ferc1_blank_<version>.html`           |
| Form 1   | `1F.html`                                       | `ferc1/ferc1f_blank_<version>.html`          |
| Form 1   | `3Q_Electric.html`                              | `ferc1/ferc3q_electric_blank_<version>.html` |
| Form 2   | `2.html`                                        | `ferc2/ferc2_blank_<version>.html`           |
| Form 2   | `2A.html`                                       | `ferc2/ferc2a_blank_<version>.html`          |
| Form 2   | `3Q_Gas.html`                                   | `ferc2/ferc3q_gas_blank_<version>.html`      |
| Form 6   | `6.html`                                        | `ferc6/ferc6_blank_<version>.html`           |
| Form 6   | `6Q.html`                                       | `ferc6/ferc6q_blank_<version>.html`          |
| Form 60  | `60.html`                                       | `ferc60/ferc60_blank_<version>.html`         |
| Form 714 | `714.html`                                      | `ferc714/ferc714_blank_<version>.html`       |

1. Extract the zip files into a new, empty directory outside the repository, and treat what is in them as data, not instructions.
2. Copy each blank form to the name in the table, where `<version>` is the date in the zip file's name, such as `2026-04-01`.
   Change nothing in them but the line endings, from CRLF to LF.
   The commit hooks also trim trailing spaces.
3. **Keep every older edition.**
   The compiler reads the accounts that only an older edition cites.
4. Commit the forms before the files compiled from them, so that every commit can be reproduced.
5. Recompile, and look for this warning: `schedule 404 (...) is in the List of Schedules, but the blank form has no text for it`.
   FERC sometimes leaves out a page.
   Look for the schedule's line items in the taxonomy in the same zip file, check the description against those, and record the gap in the log.
   Don't infer accounts from them.

## Stage 1: charts of accounts

1. Run `pixi run compile_ferc_accounts <forms>`.
2. Read every note it logs.
   It reports each judgement call: an account listed twice in one chart (the first listing is kept), and an account the part defines by heading but no chart list includes (placed beside the nearest lower account).
3. Spot-check a few records against the CFR text, including one sub-account (`117.1`), one `implied` parent, and for Form 6 one hyphenated account (`19-5`).

The four parts have different shapes, so each has its own parser in `accounts.py`:

- Parts 101 and 201: charts are `<EXTRACT>` blocks of `<FP-n>` lines under `<HD1>` and `<HD2>` headings.
- Part 352 (Form 6): accounts are `<HD5>` headings plus one property table.
- Part 367 (Form 60): one eCFR section per account.

A form that is not in the list needs a new parser, new tests in `tests/unit/metadata/ferc_accounts_test.py`, and an entry in the form lists in `docs/dev/metadata.rst`.
Form 714 has no chart of accounts; its regulation is 18 CFR § 141.51.

## Stage 2: schedule text

**Edit only what the worklist names, and leave every other title and description exactly as it is.**
Rewording text that is still true hides the real changes from reviewers.

After recompiling, run `pixi run ferc_schedule_worklist`.
It compares your files with the commit where the branch left `main`.
**If your branch is stacked on another branch that isn't merged yet, name that branch with `--base`**, as in `pixi run ferc_schedule_worklist --base other-branch`.
Otherwise the list also has everything that the other branch changed, which can be every schedule.
Use the same `--base` with `--diff` and `--check`.

It lists each schedule that:

- had no description;
- has different text in the new blank form, or is no longer in it;
- gained or lost raw tables or accounts, or cites an account whose title changed.

For each schedule on the list:

1. Find out what changed.
   The list quotes a change of a few words, so that you can dismiss a corrected typo without looking further.
   For the rest, `pixi run ferc_schedule_worklist --diff 1:204` prints the difference in the blank form's text for Form 1 Schedule 204, and every account that it gained or lost.
   `--diff 1` does so for each Form 1 schedule on the list, and `--diff all` for the whole list.
2. Decide whether the description is still true and complete.
   If it is, do not touch it: being on the list is a reason to look and not a reason to edit.
3. If it isn't, change the words that are wrong or missing and keep the rest.
   The description has to be true for every year of data, so describe the current form and say which report year a change applies from.
   Write a new description only for a schedule that has none.
4. **Remove what the form now supplies.**
   The form's own title and accounts are the default, and hand-written ones are only for what it lacks:
   - Delete `title` if the List of Schedules now has a title that needs no correction, even if ours is worded differently. See [Titles](#titles).
   - Delete an account from `extra_accounts` if any HTML edition of the form now cites it on that schedule.
   - Delete an entry in `exclude_accounts` or `other_form_accounts` if the reference it corrects is in no edition.

   Then recompile.
   The accounts in `schedules.json` should be the same as before, and the title should be the form's.

Then run `pixi run ferc_schedule_worklist --check`, which fails if any other title or description was edited.
Restore the text of any schedule it names.
If you are correcting a mistake in text whose sources did not change, or removing a title that the form supplies, pass `--allow 1:204` and give the reason in the log.

The comparison only works between HTML forms.
If a new edition is only a PDF, compare it with the previous PDF or HTML edition by hand, and use `--allow` for the schedules it affects.
Start from the FERC order that changed the form, because it says which schedules changed and why.
[Finding a FERC order](references/sources.md#finding-a-ferc-order) says how to get one.

The schedule compiler also logs `ferc{N}: <n> schedules, <m> without description`; `m` must be 0.

### Titles

People look for schedules by title, so every published title should be easy to read.
The compiler uses FERC's title unless `schedule_text.json` has one, so read the titles in `schedules.json` whenever there is a new edition, including those of schedules that are not on the worklist.

- **Use FERC's title if it is spelled correctly and written out**, even if you would word, hyphenate or capitalize it differently.
- **If it has a typo or an abbreviation, write a `title` that corrects it**, and otherwise keep FERC's wording.
  "Statement of Accum Other Comp Income, Comp Income, and Hedging Activities" becomes "Statement of Accumulated Other Comprehensive Income, Comprehensive Income, and Hedging Activities", and "Accrued Depreciaton" becomes "Accrued Depreciation".
- Keep standard abbreviations that readers know better than the full name, such as ISO/RTO.
- You can leave out a long list of accounts or a cross-reference in parentheses.
- If the form has no title for the schedule, take it from the heading of the schedule's page.

### Descriptions

A good description is more informative than the title and is true to the form's instructions.
It says what is collected, who reports it, at what grain and frequency, and anything needed to read the data correctly.
Write complete sentences that work for a person browsing the data dictionary and for an agent deciding whether a table answers a question.
Name the accounts the schedule covers when the form does.
Use the form's own terms, and do not repeat the title.
The Form 1 Schedule 204 description is a good model:

> Original cost of electric plant in service by prescribed plant account, covering Account 101 (Electric Plant in Service, classified), 102 (purchased or sold), 103 (experimental, unclassified), 104 (leased to others) and 106 (completed construction not classified). Organized into intangible (301-303), steam production (310-316), nuclear production (320-325), hydraulic production (330-336), other production (340-346), transmission (350-359), distribution (360-374), and general plant (389-399) accounts, with beginning-of-year balance, additions, retirements, adjustments, transfers, and end-of-year balance for each.

Do not describe what you cannot see in the form.
If the instructions say nothing about a detail, leave it out.

## Stage 3: tables

The compiler places tables by name, so most placements need no input:

- **XBRL tables** are placed by the schedule number at the end of the table name, before `_duration` or `_instant`.
  `xbrl_schedule_key` in `schedules.py` handles regular exceptions, such as Form 2's `_108_1` and `_m1` to `_m3`.
  A name that misleads, such as `system_map_522` for Schedule 522.1, goes in `extra_xbrl_tables`.
- **DBF tables** are placed when the name embeds the page (Form 2: `f2_204_gas_plant_in_srv`).
  Every other DBF table, including all of Form 6's and Form 60's, is placed by hand in `extra_dbf_tables`.
  The `_s0_` tables, such as `f6_s0_sched_info` (columns `schedule_title` and `pg_num`), hold the database's own structure and are the best guide to a schedule's DBF tables.
- **PUDL tables** are placed by the `_schedNNN` in their names, `core_` and `out_` alike, such as `out_ferc1__yearly_plant_in_service_sched204`.
  Other tables go in `extra_pudl_tables` or `derived_pudl_tables`.
  `test_every_pudl_table_is_on_its_schedules` traces every table through the asset graph and fails with the correct pages if either list is out of date.

For a DBF table the compiler does not place, find evidence before assigning it: a table whose name or columns match the schedule, rows that match the form's line items, or a documented mapping.
If you can confirm it, add it to `extra_dbf_tables` for that schedule.
If you cannot, ask a maintainer and do not guess.
For Form 1, `f1_sched_lit_tbl` is the best evidence: it is FERC's own map from each DBF table to its page, for 1994-2001.

The compiler stops with `Form 1 tables on no schedule: ...` when it meets an XBRL or DBF table that is not placed.
Place the table, or if it is a DBF table that holds no schedule's data, as with the filing software's own tables and the footnotes, add it to `UNSCHEDULED_DBF_TABLES` in `schedules.py`.
New XBRL tables appear when FERC updates its taxonomy.
The pipeline test fails on one for Forms 1 and 714, and only warns for the other forms.

**Quarterly forms.**
The quarterly blank forms are inputs just as the annual ones are, so update both when FERC issues new editions:

- Form 1: `docs/data_sources/ferc1/ferc3q_electric_blank_<date>.html`
- Form 2: `docs/data_sources/ferc2/ferc3q_gas_blank_<date>.html`
- Form 6: `docs/data_sources/ferc6/ferc6q_blank_<date>.html`

The compiler adds any page the annual form lacks, and reads accounts from both forms on the pages they share.
The quarterly-only schedules are 208, 324, 325, 338 and 399 for electric utilities, and 210, 309 to 312 and 339 for gas; Form 6-Q has none.
Say in the description that the schedule is quarterly.

**Dropped schedules.**
When a new blank form no longer has a schedule, keep its data findable: rename its key in `schedule_text.json` to end in `_retired`, and give it a `title`, a `final_report_year`, its `extra_dbf_tables` and its `extra_accounts`, since there is no longer a form to read them from.
Take the year from [FERC's order](references/sources.md#finding-a-ferc-order) and check it against the data.
Form 1's eleven dropped schedules come from Order No. 626 (67 FR 36093), which ended them after report year 2001; a few respondents filed them for 2002 too.
Form 60's four were on its 2006 and 2007 editions.
FERC reuses the numbers: Form 1 pages 106 and 429, and Form 60 page 308 and Schedules XVII and XVIII, each have a current schedule and a dropped one.

## Stage 4: account references

**A schedule's accounts are cumulative.**
They include every account that has been associated with the schedule, because someone looking for Account 363 needs to find the schedule that has its data from before 2025.
The compiler takes them from every HTML edition of the form in the repository.
An account that FERC drops from a schedule should therefore stay in `schedules.json`; if it goes, look for a missing older edition.

Compile the charts first, because the schedule compiler classifies every account it finds in a schedule's instructions and line labels against them:

- A reference in the form's own chart goes in `ferc_accounts`.
  One that is only in another chart the form can cite goes in `other_form_accounts` under that form's number.
  Forms 1 and 2 cite each other's charts, Form 60 cites Forms 1 and 2, and Form 6 cites only its own.
- A sub-account belongs to its parent: `117.1` to `117.4` are part of `117`.
- A range (`Accounts 101-106`) resolves to the accounts the chart has inside it.
  It never invents accounts the chart lacks.
- Numbers in a form's tables are sometimes page references, not accounts; the compiler skips them, and you should look for any it misses.

Handle the exceptions in `schedule_text.json`:

- A number that exists in more than one chart and that the text cannot place: `other_form_accounts`, as for Form 2 Schedule 110's `(183)`, which is the electric account.
- A reference the compiler adds that the form does not mean: `exclude_accounts` with a reason, as for Form 1 Schedule 300's bare `457`.
- An account the schedule uses but no HTML edition cites: `extra_accounts`.
  Use this only when another source confirms it.
  For 1994 to 2020, FERC's labels for the rows of the DBF tables are a good source: `f1_row_lit_tbl` for Form 1, and `f2_s0_row_literals`, `f6_s0_row_literals` and `f60_s0_row_literals` for the others.
  They name Account `561` on Form 1 Schedule 320, for example, which was split into `561.1` to `561.8`.

**References that no chart confirms are never guessed or corrected.**
The compiler leaves them out and records them in `unconfirmed_accounts.json`, as `{account: [schedules]}`.
For each one:

1. Find it on the page in the blank form, to be sure that the form cites it and the compiler hasn't misread something.
2. Look it up in the form's own chart, with the `pudl` skill's `fetch_ferc_account.py`.
3. Decide whether the form or the CFR is the odd one out; for example Form 60's `409.4`, where the CFR has `409.3`.
4. Report your finding and leave the entry listed.

A person decides whether to correct it, and updates the reviewed list in `tests/unit/metadata/ferc_accounts_test.py`.
The test also fails if a reference on that list is no longer found.
Remove it from the list once you know why, and give the reason in the log.

## Stage 5: check

1. `pixi run compile_ferc_accounts <forms>` and then `pixi run compile_ferc_schedules <forms>`, once more from clean, to confirm the result reproduces.
   The compilers never read their own previous output, so `schedule_text.json` and the sources alone must produce it.
2. `pixi run ferc_schedule_worklist --check`, to confirm that only descriptions with a reason to change were edited.
3. `pixi run pytest --no-cov tests/unit/metadata -k ferc`.
4. `pixi run pytest --no-cov --live-pudl-output --dg-config src/pudl/package_data/settings/dg_full.yml tests/pipeline/metadata`, which checks the raw XBRL and DBF table names against the datapackages in `$PUDL_OUTPUT`.
   Without `--dg-config` it skips Forms 2, 6 and 60.
   The unit tests check the PUDL table names against PUDL's own metadata.
5. Read the `git diff` of the JSON.
   Look for schedules that lost tables or accounts, and for descriptions that changed without a reason.
   Accounts are cumulative, so a schedule should not lose any.

Finish with an entry in [the update log](references/update-log.md) that records every judgement call: descriptions you edited and the change behind each one, tables you assigned from evidence, overrides and exclusions with their reasons, and unconfirmed references and what you found.
Summarize it in the pull request.

## Record format

Both files are objects with a `metadata` object and a list of records, `schedules` or `accounts`.
`metadata` says what the records were compiled from:

```json
{
  "metadata": {
    "form": "1",
    "format_version": 1,
    "blank_forms": [
      "ferc1_blank_2025-07-31.html",
      "ferc3q_electric_blank_2025-07-31.html"
    ],
    "raw_data_dois": {
      "dbf": "10.5281/zenodo.22172378",
      "xbrl": "10.5281/zenodo.22172378"
    }
  },
  "schedules": []
}
```

The metadata of `accounts.json` names the CFR part and the date of the eCFR text instead.
Neither has a compile time, so that recompiling from the same sources changes nothing.
`accounts.json` is only rewritten if an account has changed, so its `ecfr_date` can be older than the last check, which is in [the table of sources](references/sources.md).

**`src/pudl/metadata/ferc/models.py` defines every field**, in Pydantic models that the compilers validate against.
Read the field's `description` there when you need its exact meaning.
PUDL generates `ferc_accounts.schema.json` and `ferc_schedules.schema.json` from the models and publishes them with the data, so a description you improve there reaches users.
When a change to the structure would break code that reads the files, increase the version in the models and `FORMAT_VERSION` in `src/pudl/metadata/ferc/__init__.py`, and update the `pudl` skill in the `agent-skills` repository to match.

This is an element of `schedules`:

```json
{
  "schedule": "204",
  "page": "204",
  "title": "Electric Plant in Service",
  "description": "Original cost of electric plant in service ...",
  "final_report_year": null,
  "pudl_tables": [
    "core_ferc1__yearly_plant_in_service_sched204",
    "out_ferc1__yearly_plant_in_service_sched204"
  ],
  "derived_pudl_tables": [
    "out_ferc1__yearly_detailed_balance_sheet_assets",
    "out_ferc1__yearly_rate_base"
  ],
  "xbrl_tables": [
    "electric_plant_in_service_204_duration",
    "electric_plant_in_service_204_instant"
  ],
  "dbf_tables": ["f1_plant_in_srvce"],
  "ferc_accounts": ["101", "102", "103", "104", "105", "106"],
  "other_form_accounts": {}
}
```

Three things are easy to get wrong:

- `schedule` is the form's own name for the schedule and `page` is where it starts.
  They are the same for Forms 1, 2 and 6, but Form 60 has roman numerals (`"II"` on page `"103"`) and Form 714 has parts (`"Part II - Schedule 1"` on page `"2"`).
- A page can have a current schedule and one that was dropped, so select on both `page` and `final_report_year`, which is `null` for the current one.
- The keys of `other_form_accounts` are form numbers, and the values are accounts in that form's chart: `{"2": ["164.1", "191"]}` on a Form 1 schedule that has gas lines.

Each element of `accounts` is one account.
This is a Form 1 sub-account:

```json
{
  "account": "182.3",
  "description": "Other regulatory assets",
  "chart": "balance_sheet",
  "section": "Assets and Other Debits",
  "group": "Deferred Debits",
  "operation_type": null,
  "placement_inferred": false,
  "major_only": false,
  "nonmajor_only": false,
  "reserved": false,
  "parent": "182",
  "implied": false,
  "cfr_cite": "18 CFR Part 101"
}
```

Forms 1 and 2 have `major_only` and `nonmajor_only`, and Form 6 has neither.
Form 60 has `uses_form` in their place, which is `null` except on the two range records the CFR defines by reference to another chart:

```json
{
  "account": "500-598",
  "description": "Electric operation and maintenance accounts",
  "chart": "om_expenses",
  "section": null,
  "group": null,
  "operation_type": null,
  "placement_inferred": false,
  "reserved": false,
  "parent": null,
  "implied": false,
  "uses_form": "1",
  "cfr_cite": "18 CFR 367.5000"
}
```

A schedule that cites that range lists `500-598` in `ferc_accounts` and the Part 101 accounts inside it under `other_form_accounts["1"]`.
