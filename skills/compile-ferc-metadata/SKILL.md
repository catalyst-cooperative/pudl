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
  www.ecfr.gov, and $PUDL_OUTPUT pointing at a complete ETL run's FERC outputs
  (datapackages, DBF SQLite, XBRL DuckDB, Parquet).
metadata:
  author: Catalyst Cooperative
  email: hello@catalyst.coop
---

# Compiling FERC schedule and account metadata

PUDL publishes two machine-readable indexes for each FERC form it covers:

- `accounts.json` (Forms 1, 2, 6, 60): the form's chart of accounts, from 18 C.F.R.
- `schedules.json` (Forms 1, 2, 6, 60, 714): one record per schedule ("page") of the form, relating it to the XBRL tables, DBF tables, PUDL tables and FERC accounts that hold or describe its data.

They live in `src/pudl/package_data/ferc{N}/`, appear on the data dictionary pages in the docs, and are published beside the raw FERC datapackages as `ferc{N}_accounts.json` and `ferc{N}_schedules.json`.
Agents and people use them to answer "where is the data for Schedule 204?" and "which schedules cite Account 182.3?", so a wrong entry is worse than a missing one.

Read the "FERC charts of accounts and schedule indexes" section of `docs/dev/metadata.rst` first.
This prompt covers the work that needs judgement, and how to check it.

## Division of labor

Two compilers do the mechanical work, deterministically and from sources:

- `pixi run compile_ferc_accounts 1 2 6 60` parses the eCFR text of Part 101, 201, 352 and 367 (`src/pudl/metadata/ferc/accounts.py`).
- `pixi run compile_ferc_schedules 1 2 6 60 714` slices each blank form into schedules, places XBRL, DBF and PUDL tables by name, and classifies every account reference against the charts (`src/pudl/metadata/ferc/schedules.py`).

**Never edit `accounts.json`, `schedules.json` or `unconfirmed_accounts.json` by hand.**
Change the compiler or its inputs and recompile, so the next person can reproduce the file.

The inputs that are yours to write are in `package_data/ferc{N}/schedule_text.json`, a dict keyed by schedule:

| Key                   | Meaning                                                                                                                                      |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `title`               | Only where the blank form's List of Schedules gives no usable title: a few schedules in Forms 1, 2 and 6, and every Form 714 schedule.        |
| `description`         | What the schedule collects; see the guidance below. Every schedule needs one.                                                                  |
| `extra_dbf_tables`    | DBF tables you can confirm belong to the schedule but whose names do not embed its page number.                                               |
| `extra_accounts`      | Accounts the schedule uses but its form text does not cite.                                                                                    |
| `exclude_accounts`    | `{"account": "reason"}`: a reference the compiler would add but that is wrong. The reason is required.                                         |
| `other_form_accounts` | `{"1": ["183"]}`: assigns a number that exists in more than one chart to the chart the schedule means.                                         |
| `pudl_tables`         | Form 714 only: the PUDL tables built from the schedule. Other forms derive them from `out_ferc*__*_schedNNN` Parquet file names.              |

## What you need

Set `PUDL_OUTPUT` to a directory holding a complete ETL run's FERC outputs:

- `ferc{N}_xbrl_datapackage.json`, and `ferc{N}_xbrl.duckdb` to look inside the tables;
- `ferc{N}_dbf.sqlite` for Forms 1, 2, 6 and 60;
- `parquet/`, whose file names identify the PUDL tables.

The blank forms are in the repo: `docs/data_sources/ferc{N}/ferc{N}_blank_<date>.{html,pdf}`.
The date in a file name is when that edition stopped being valid.
Use the latest, which the compiler also does, and consult older editions only to answer a specific question about an older filing.
Prefer the HTML.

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

To read one account's regulatory text, use `pixi run ferc_account_text 1 182.3` (Form 1, Account 182.3).

## Stage 1: charts of accounts

1. Run `pixi run compile_ferc_accounts <forms>`.
2. Read every note it logs.
   It reports each judgement call: an account listed twice in one chart (the first listing is kept), and an account the part defines by heading but no chart list includes (placed beside the nearest lower account).
3. Spot-check a few records against the CFR text, including one sub-account (`117.1`), one `implied` parent, and for Form 6 one hyphenated account (`19-5`).

The four parts have different shapes, so each has its own parser in `accounts.py`:

- Parts 101 and 201: charts are `<EXTRACT>` blocks of `<FP-n>` lines under `<HD1>` and `<HD2>` headings.
- Part 352 (Form 6): accounts are `<HD5>` headings plus one property table.
- Part 367 (Form 60): one eCFR section per account.

A form that is not in the list needs a new parser, new tests in `tests/unit/metadata/ferc_accounts_test.py`, and an entry in the form tables in `docs/dev/metadata.rst`.
Form 714 has no chart of accounts; its regulation is 18 CFR § 141.51.

## Stage 2: schedule text

Run `pixi run compile_ferc_schedules <forms>`.
It logs `ferc{N}: <n> schedules, <m> without description`.
Write a `description` in `schedule_text.json` for each schedule that lacks one, then rerun until `m` is 0.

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
  `xbrl_schedule_key` in `schedules.py` handles the exceptions, such as Form 2's `_122_1`, `_255_1`, `_108_1`, `_m1` to `_m3` and `system_map_522`.
- **DBF tables** are placed when the name embeds the page (Form 2: `f2_204_gas_plant_in_srv`), or from Form 6's `FERC6_DBF` map and a roman numeral in a Form 60 name.
  The `_s0_` tables, such as `f6_s0_sched_info` (columns `schedule_title` and `pg_num`), hold the database's own structure and are the best guide to a schedule's DBF tables.
- **PUDL tables** are placed from the Parquet file names, such as `out_ferc1__yearly_plant_in_service_sched204`.

For a DBF table the compiler does not place, find evidence before assigning it: a table whose name or columns match the schedule, rows that match the form's line items, or a documented mapping.
If you can confirm it, add it to `extra_dbf_tables` for that schedule.
If you cannot, leave it out.
Leaving a table unassigned is an acceptable result.
The ones currently unassigned are Form 60's `f60_920_dept_salary`, `f60_xvii_expns_dept_srv` and `f60_stmt_comp_cap_billed`, and Form 1 tables with no XBRL counterpart and no schedule in the current blank form (`f1_208_elc_dep`, `f1_324_elc_expns`, `f1_325_elc_cust`, `f1_338_dep_depl`, `f1_399_mth_peak` and a few others).

## Stage 4: account references

Compile the charts first, because the schedule compiler classifies every account it finds in a schedule's instructions and line labels against them:

- A reference in the form's own chart goes in `ferc_accounts`.
  One that is only in another chart the form can cite goes in `other_form_accounts` under that form's number.
  Forms 1 and 2 cite each other's charts, Form 60 cites Forms 1 and 2, and Form 6 cites only its own.
- A sub-account belongs to its parent: `117.1` to `117.4` are part of `117`.
- A range (`Accounts 101-106`) resolves to the accounts the chart has inside it.
  It never invents accounts the chart lacks.
- Numbers in a form's tables are sometimes page references, not accounts; the compiler skips them, and you should look for any it misses.
- Accounts are never carried over from a previous compiled file.

Handle the exceptions in `schedule_text.json`:

- A number that exists in more than one chart and that the text cannot place: `other_form_accounts`, as for Form 2 Schedule 110's `(183)`, which is the electric account.
- A reference the compiler adds that the form does not mean: `exclude_accounts` with a reason, as for Form 1 Schedule 300's bare `457`.
- An account the schedule uses but the text does not cite: `extra_accounts`.
  Use this only when another source confirms it.

**References that no chart confirms are never guessed or corrected.**
The compiler leaves them out and records them in `unconfirmed_accounts.json`, as `{account: [schedules]}`.
Look each one up, with `pixi run ferc_account_text`, in the form's own chart.
Decide whether the form or the CFR is the odd one out; for example Form 2's `402.2`, which the CFR numbers `404.2`.
Report your finding and leave the entry listed.
A person decides whether to correct it, and then updates the reviewed list in `tests/unit/metadata/ferc_accounts_test.py`.

## Stage 5: check

1. `pixi run compile_ferc_accounts <forms>` and then `pixi run compile_ferc_schedules <forms>`, once more from clean, to confirm the result reproduces.
   For Forms 1, 2 and 6 the schedule compiler starts from the existing compiled file; use `--from-scratch` to prove that `schedule_text.json` and the sources alone produce it.
2. `pixi run pytest tests/unit/metadata/ferc_accounts_test.py tests/unit/metadata/ferc_schedules_test.py`.
3. `pixi run pytest --live-pudl-output tests/integration/metadata`, which checks every table name against the datapackages and Parquet files in `$PUDL_OUTPUT`.
4. Read the `git diff` of the JSON.
   Look for schedules that lost tables or accounts, and for descriptions that changed without a reason.

Finish with a short report of every judgement call: descriptions you wrote, tables you assigned from evidence, overrides and exclusions with their reasons, unconfirmed references and what you found, and DBF tables you left unassigned.

## Record format

Each element of `schedules.json` has these fields, in this order:

```json
{
  "title": "Electric Plant in Service",
  "description": "Original cost of electric plant in service ...",
  "pudl_tables": ["out_ferc1__yearly_plant_in_service_sched204"],
  "xbrl_tables": [
    "electric_plant_in_service_204_duration",
    "electric_plant_in_service_204_instant"
  ],
  "dbf_tables": ["f1_plant", "f1_plant_in_srvce"],
  "schedule": "204",
  "ferc_accounts": ["101", "102", "103", "104", "105", "106"],
  "other_form_accounts": {}
}
```

- `schedule` is the form's page number as a string (`"204"`, `"400a"`).
  Form 714 keys are `<part>_<schedule>` (`"03_2"`), matching its XBRL table names, and Form 714 has no DBF tables or accounts.
- The table lists are sorted, and an empty `pudl_tables` means the schedule is not integrated into PUDL.
- `other_form_accounts` maps a form number to accounts, for example `{"2": ["164.1", "191"]}` on a Form 1 schedule that has gas lines.

Each element of `accounts.json` is one account.
This is a Form 1 sub-account:

```json
{
  "account": "182.3",
  "description": "Other regulatory assets",
  "chart": "balance_sheet",
  "section": "Assets and Other Debits",
  "group": "Deferred Debits",
  "operation_type": null,
  "major_only": false,
  "nonmajor_only": false,
  "reserved": false,
  "parent": "182",
  "implied": false,
  "cfr_cite": "18 CFR Part 101"
}
```

- `account` is a string, unique within a form's file.
  Sub-accounts use a dot (`182.3`), or a hyphen in Form 6 (`19-5`).
- `description` is the title from the CFR, or `null` for an `implied` parent: one the CFR lists only through its sub-accounts, such as Form 1's `120`.
  An implied parent has no description and takes its first sub-account's `chart`, `section` and `group`.
- `chart` names the chart the CFR lists the account in.
  It is one of `balance_sheet`, `om_expenses`, `income`, `retained_earnings`, `operating_revenue` and `electric_plant` (Form 1), `gas_plant` (Form 2), `carrier_property`, `operating_expenses` and `retained_income` (Form 6), or `service_company_property` (Form 60).
- `section` and `group` are the headings above the account in the chart, or `null`.
  Form 60 has no `section`.
- `operation_type` is `Operation` or `Maintenance` for O&M expense accounts, and otherwise `null`.
- `reserved` is true when the CFR lists the number as `[Reserved]`.
- `parent` is the parent account of a sub-account, otherwise `null`.
- `cfr_cite` is `18 CFR Part N`, or the section (`18 CFR 367.9302`) for Form 60, whose accounts each have one.

The set of fields differs by form.
Forms 1 and 2 have `major_only` and `nonmajor_only`, for accounts the CFR restricts to Major or Nonmajor filers.
Form 6 has neither of those nor `uses_form`.
Form 60 has `uses_form` in place of them, which is `null` except on the two range records the CFR defines by reference to another chart:

```json
{
  "account": "500-598",
  "description": "Electric operation and maintenance accounts",
  "chart": "om_expenses",
  "section": null,
  "group": null,
  "operation_type": null,
  "reserved": false,
  "parent": null,
  "implied": false,
  "uses_form": "1",
  "cfr_cite": "18 CFR 367.5000"
}
```

A schedule that cites that range lists `500-598` in `ferc_accounts` and the Part 101 accounts inside it under `other_form_accounts["1"]`.
