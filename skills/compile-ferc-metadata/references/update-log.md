# Update log for the FERC metadata

One entry per update, newest first.
Record what was checked, what changed and why, each judgement call, and what is still open.

## Template

```markdown
## YYYY-MM-DD: short summary

**Checked:** sources looked at, and what was new.
**Changed:** accounts, schedules and tables that changed, and the source change behind each.
**Descriptions edited:** FORM:KEY and the reason, including any `--allow`.
**Judgement calls:** what was decided, on what evidence.
**Open:** what a later update should look at.
```

## 2026-12-29: first compilation

**Checked:** 18 CFR Parts 101, 201, 352 and 367 as of 2026-12-22, and again as of 2026-12-23 with no change; the 2025-07-31 HTML blank forms; the raw data whose DOIs are in each `schedules.json`.

**Changed:** everything is new.
Forms 1, 2, 6 and 60 have charts of 624, 607, 151 and 180 accounts.
Forms 1, 2, 6, 60 and 714 have 92, 84, 42, 27 and 10 schedules.

**Descriptions edited:** all were written for this update, with LLM agents, from the blank forms.
The 15 dropped schedules are the exception: we have no copy of most of those pages, so their text comes from FERC's row and page labels in the DBF data, the columns of the tables, and equivalent Form 2 pages.
They deserve a closer look if a blank form from before 2002 turns up.

**Judgement calls:**

- **Dropped Form 1 schedules.**
  [Order No. 626](https://www.govinfo.gov/content/pkg/FR-2002-05-23/pdf/02-12798.pdf) (67 FR 36093, May 23, 2002) dropped 11 schedules starting with report year 2002, so `final_report_year` is 2001.
  A few respondents filed them for 2002 anyway.
- **Dropped Form 60 schedules.**
  Four schedules have data only for 2006 and 2007, so `final_report_year` is 2007.
  That comes from the data; we have not found the order.
- **Placement of DBF tables.**
  All 82 Form 1 tables that `f1_sched_lit_tbl` gives a page are on that page.
  `f1_mtrl_spply` is on 227 only and `f1_plant` on 214 only, although older PUDL documentation also listed them on 228 and 204.
- **Accounts are cumulative**, so each schedule lists every account that we have found on it in any year.
  FERC's row labels in the DBF data added a few that our HTML forms don't cite: `183.1`, `561` (Form 1), `489.1`, `489.2`, `489.4`, `495` (Form 2 Schedule 313), and `101`, `151`, `156`, `171`, `187` (Form 6 Schedules 216 and 217).
  The title of Form 1 Schedule 300 on the Version 2022-01-01 form added `400`.
- **Accounts the CFR defines but lists in no chart** take their place in the chart from a related account, and have `placement_inferred` set.
- **Form 1 pages 106 and 429, and Form 60 page 308,** each have a current schedule and a dropped one, because FERC reused the numbers.

**Open:**

- Form 60 page 301 cites Account `409.4`, where the CFR has `409.3`.
- **The electric and service company blank forms predate Order No. 898**, which applies from report year 2025.
  The charts of accounts have its new accounts, such as `338.1` to `338.34` for solar and wind and `387.1` to `387.12` for energy storage, and the XBRL tables follow the new forms.
  But the schedules' titles, descriptions and cited accounts come from the old ones: Form 1 Schedule 204 doesn't mention the new plant accounts, and Schedule 228 is still called "Allowances".
  The current forms are in the Version 2026-04-01 files from FERC's Taxonomy History page.
  Add them, and work through the worklist.
  Comparing the archived taxonomies from before and after the order shows which schedules to expect.
  In Form 1 these are 114, 204, 219, 227, 228, 320, 336, 354, 401a, 404, 414 and 419, with small changes to 2 and 108.
  In Form 60 it is only Schedule XVI (page 303).
- The order that dropped the four Form 60 schedules may be among the rules on Form 60 published on November 7, 2006 (71 FR 65049 and 71 FR 65200). Nobody has read them for this yet.
