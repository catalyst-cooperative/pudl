# Sources of the FERC metadata

Where each input comes from, whether it is official, and how to look for a newer version.
Update "Last checked" at every update, even when nothing has changed.

| Source                                                                         | Used for                                                                         | Status                                                                     | How to check                                                                                                                         | Last checked                                                      |
| ------------------------------------------------------------------------------ | -------------------------------------------------------------------------------- | -------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------- |
| [eCFR](https://www.ecfr.gov/current/title-18), 18 CFR Parts 101, 201, 352, 367 | Charts of accounts                                                               | Official source, updated continuously; text for any past date is available | `pixi run compile_ferc_accounts 1 2 6 60`, which rewrites a file only if an account has changed                                      | 2026-12-29 (text as of 2026-12-23)                                |
| Blank forms, HTML: Forms 1, 1-F, 2, 2-A, 3-Q, 6, 6-Q, 60 and 714, Version 2026-04-01, and older editions marked 2025-07-31 | Schedule names, pages and cited accounts | FERC documents. Version 2026-04-01 is from FERC's taxonomy packages; we collected the older editions in December 2022 | The latest package of each form on FERC's Taxonomy History page; see [FERC's yearly eForms update](#fercs-yearly-eforms-update) | 2026-12-29: Version 2026-04-01 is the latest |
| Blank forms, PDF: older editions of Forms 1, 2 and 714                         | Questions about older filings; not read by the compiler                          | FERC documents that we collected from 2021 to 2026; the series has gaps    | As above                                                                                                                             | Not checked                                                       |
| [Federal Register](https://www.federalregister.gov) and FERC orders            | When schedules were added, changed or dropped                                    | Official                                                                   | See [Finding a FERC order](#finding-a-ferc-order)                                                                                    | 2026-12-29                                                        |
| [FERC's yearly eForms update](#fercs-yearly-eforms-update), Docket RM19-12-000 | The first sign of a new version of any form's XBRL taxonomy                      | Official; a notice each November or December                               | Search the Federal Register for the docket                                                                                           | 2026-12-29: the latest notice is from December 19, 2025           |
| Raw DBF databases, archived on Zenodo                                          | DBF tables. Form 1's `f1_sched_lit_tbl` gives FERC's page for each one. FERC's row labels name accounts from 1994 to 2020 | FERC data in PUDL's archives; the format was replaced after 2020           | No new data is expected. The DOI is in each `schedules.json`                                                                         | 2026-12-29                                                        |
| Raw XBRL filings and taxonomies, archived on Zenodo                            | XBRL table names. The taxonomies also show which schedules a new version changed | FERC data in PUDL's archives, updated through the year                     | Run the ETL with the current DOIs, then `pixi run compile_ferc_schedules 1 2 6 60 714`, which stops if a table is on no schedule     | 2026-12-29                                                        |
| PUDL's table metadata and asset graph                                          | `pudl_tables` and `derived_pudl_tables`                                          | This repository                                                            | `tests/unit/metadata/ferc_schedules_test.py`                                                                                         | Every test run                                                    |
| `schedule_text.json`                                                           | Titles, descriptions and placements that no source states                        | Written by maintainers and LLM agents using this skill                     | `pixi run ferc_schedule_worklist`                                                                                                    | 2026-12-29                                                        |

## FERC's yearly eForms update

FERC plans to publish draft XBRL taxonomies, validation rules and rendering files for the next year each November or December, if any form needs an update.
It announces them in a notice in Docket RM19-12-000, which says what changed and which filings must use the new version:

```bash
curl -sG https://www.federalregister.gov/api/v1/documents.json \
  -d 'conditions[type][]=NOTICE' -d 'order=newest' \
  --data-urlencode 'conditions[term]="RM19-12-000"' \
  -d 'fields[]=title' -d 'fields[]=publication_date' -d 'fields[]=raw_text_url' | jq '.results[:5]'
```

- The final version takes effect in late March and is usually dated April 1.
  It applies to that year's Forms 1, 2, 3-Q and 6, but to the previous year's Forms 60 and 714.
  So Version 2026-04-01 is for the 2026 Form 1 and the 2025 Form 60.
- Most updates are only technical.
  The notice names the order behind any change to a form's content.
- The files are on the [Taxonomy History page](https://ecollection.ferc.gov/taxonomyHistory) of the eForms portal, in one zip file per form and version.
  The page refuses automated requests, so ask a maintainer to download them.
- **The zip files have the current blank forms**, as `Blank_Rendered_Sample_Form_1.html` and so on.
  Form 1's also has Forms 1-F and 3-Q (electric), Form 2's has Forms 2-A and 3-Q (gas), and Form 6's has Form 6-Q.
  They are in the same format as the HTML forms we have, so the compiler can read them.
- PUDL archives the taxonomies with the raw data, in `ferc{N}-xbrl-taxonomies.zip`, but not these zip files ([pudl-archiver issue 1520](https://github.com/catalyst-cooperative/pudl-archiver/issues/1520)).
  To see which schedules changed, compare the line items of each schedule in two versions.
  The taxonomies have official schedule titles too, but not the instructions, and their account references are incomplete, so they don't replace the blank forms.

## Finding a FERC order

FERC changes its forms and accounts through final rules, which are published in the Federal Register.
Its API needs no key and covers 1994 on.

To list the rules that mention a form since the last update:

```bash
curl -sG https://www.federalregister.gov/api/v1/documents.json \
  -d 'conditions[agencies][]=federal-energy-regulatory-commission' \
  -d 'conditions[type][]=RULE' -d 'order=newest' \
  -d 'conditions[publication_date][gte]=2025-01-01' \
  --data-urlencode 'conditions[term]="FERC Form No. 1"' \
  -d 'fields[]=title' -d 'fields[]=citation' -d 'fields[]=effective_on' \
  -d 'fields[]=raw_text_url' | jq '.results'
```

- To find an order by number or citation, drop the date and change the term to `"Order No. 626"` or `"67 FR 36093"`.
  Later rules that cite the order match too, so the order itself is usually the oldest result.
- `raw_text_url` is the full text.
  Rules are long, so search the text for the form's name and don't read it whole.
- The effective date is when the rule applies from, and the rule says which report year has the first changed filings.
- FERC often prints the revised schedules as images, which the text leaves out.
  Then use `pdf_url`, another field you can ask for.
- For an order that isn't in the Federal Register, or its docket's comments and errata, search [eLibrary](https://elibrary.ferc.gov) by docket number (such as `RM21-11`).
- `www.ferc.gov` often refuses automated requests.
  An agent should ask a maintainer to download what it needs from there, including new blank forms.

## Notes

- **The date in a blank form's file name** puts the editions in order, and the compiler reads the latest.
  The HTML forms marked 2025-07-31 don't print that date, or say which version they are.
  Name a new form by its taxonomy version, such as `ferc1_blank_2026-04-01.html`.
- **Two editions are enough for the accounts from 2022 on.**
  The 2025-07-31 and 2026-04-01 forms cite every account that any version from 2022-01-01 to 2026-04-01 does, except Account 400 on Form 1 Schedule 300, which is in `extra_accounts`.
- **The CFR does not define the schedules.**
  It prescribes each form (18 CFR 141.1 for Form 1, 260.1 for Form 2, 357.2 for Form 6, 366.23 for Form 60 and 141.51 for Form 714), but the blank form is the only authority on what its schedules are called.
- **Forms with no index of their own**: Form 1-F (`ferc1/ferc1f_blank_*`) and Form 2-A (`ferc2/ferc2a_blank_*`) are the shorter forms for Nonmajor companies.
  The compiler does not read them.
- **The 2025-07-31 forms are older than Order No. 898.**
  [Order No. 898](https://www.federalregister.gov/documents/2023/10/05/2023-14994/accounting-and-reporting-treatment-of-certain-renewable-energy-assets) (88 FR 69294) changed Forms 1, 1-F, 3-Q (electric) and 60 from January 1, 2025.
  The Version 2026-04-01 forms have its changes, and the 2025-07-31 forms don't, despite their date.
  The first taxonomies with them are Version 2025-04-01 for Form 1 and 2026-04-01 for Form 60.
- **The Version 2026-04-01 Form 1 has no page for Schedule 404**, Renewable Generating Plant Statistics.
  It is in the List of Schedules, but the link goes nowhere, and Version 2025-04-01 has the same gap.
  The schedule's line items are in the taxonomy package, in `schedules/ScheduleRenewableGeneratingPlantStatistics`.
