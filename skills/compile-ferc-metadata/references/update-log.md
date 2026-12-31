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

## 2026-12-29: Version 2026-04-01 blank forms

**Checked:**

- 18 CFR Parts 101, 201, 352 and 367 as of 2026-12-23: no change.
- FERC's taxonomy packages, downloaded by a maintainer on 2026-12-29: Version 2026-04-01 is the latest for every form.
- Federal Register: the latest notice in Docket RM19-12-000 is from December 19, 2025. It says Version 2026-04-01 has minor technical improvements, and the changes from Order No. 898 for Form 60. No rule since January 2025 mentions Forms 1, 2, 60 or 714. The one that mentions Form 6 is the five-year review of the oil pipeline index (91 FR 22920), which we did not read.
- The raw data: the same DOIs as the last update, and no new tables.

**Changed:** added the ten Version 2026-04-01 blank forms, for Forms 1, 1-F, 2, 2-A, 3-Q (electric and gas), 6, 6-Q, 60 and 714.
No schedule was added or dropped in the indexes, and no table moved.

- [Order No. 898](https://www.federalregister.gov/documents/2023/10/05/2023-14994/accounting-and-reporting-treatment-of-certain-renewable-energy-assets) (88 FR 69294) is behind the changes of substance in Form 1 and Form 60.
  It gives solar, wind, other renewable and energy storage plant their own accounts and lines, and extends Schedule 228 to environmental credits.
  Form 1 Schedules 110, 114, 204, 228, 320, 324, 325 and 419 and Form 60 Schedule XVI gained accounts, and no schedule lost any.
- Form 1 Schedule 228 is now called "Allowances and Environmental Credits".
- Form 2 Schedule 252 has "Received" spelled correctly in its title.
- Forms 6 and 714 have no changes to their schedules.

**Descriptions edited:** 12, all on schedules in the worklist of 46.

- 1:204, 1:208, 1:219, 1:320, 1:324, 1:354, 1:401a: the new lines for solar, wind, other renewable and energy storage. (354 has only energy storage, and 401a has no new energy storage line.)
- 1:401a also now mentions energy stored, which was on the old form too, but missing from the description.
- 1:228: one inventory for Accounts 158.1, 158.3 and 158.4 replaces the SO2 and NOx sections, and "authoritative agency" replaces EPA. The old text also gave Account 158.2 to NOx allowances, but it is for withheld ones.
- 1:410: small renewable plants are now included.
- 1:414: Order No. 898 dropped the functional classification, and the form no longer cites Account 501.
- 1:419: the old form did not have this page, and the description said it was the same as 414. It has no megawatt-hours or revenues.
- 2:514: lines not fully owned are marked true or false, and no longer with an asterisk.

**Titles removed:** 20 written by hand, because the form's List of Schedules has readable ones.

- 1:404, 1:419 and 2:2 are new or corrected in this edition. That changes the title of 404, which was "Renewable Generating Plant Statistics (Large Plants)".
- 1:216, 1:272, 1:274, 1:276, 1:335, 1:336, 1:397, 6:108, 6:200, 6:204, 6:226, 6:250, 6:300, 6:301, 6:302, 6:305 and 6:351 were already in the older edition, with different wording. All but 1:216, 1:336 and 1:397 needed `--allow`.
- Ours stay where FERC's has a typo or abbreviations: 1:122a, 1:200, 1:208, 1:261, 1:324, 1:325, 1:338, 6:216 and 6:217.

The other schedules on the list have corrected typos, small changes of wording, or new lines that their descriptions already cover.

**Judgement calls:**

- "From report year 2025" is from the effective date of the order, January 1, 2025.
  In the XBRL data for Schedules 219, 320, 354, 401a and 414, the new columns are filled from 2025, and are empty or nearly empty before.
- `extra_accounts` was removed from 1:228, because the form now cites 158.3 and 158.4.
- Accounts 348, 351, 363, 548.1, 562.1, 570.1 and 584.1 were for energy storage equipment and expenses through 2024, and are now reserved.
  The new form doesn't cite them, but the older edition does, so Schedules 204, 320 and 324 still list them.
  The description of 204 names its three.
- Extra accounts were removed from 1:338 and 2:339, and the exclusion of Account 457 from 1:300, because the forms make them unnecessary.

**Open:**

- The new Form 1 has no page for Schedule 404, so its accounts can't be read and the schedule has none.
  Its description was checked against the line items in the taxonomy, and not against instructions.
- Form 60 Schedule XVI's row for gas distribution operation was `870-881` and is now `871-881`, so the new form no longer cites Account 870. The schedule still lists it, from the older edition.
  Order No. 898 doesn't mention Account 870, so this may be a mistake in the form.
- Form 60 page 301 still cites Account `409.4`, where the CFR has `409.3`.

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
