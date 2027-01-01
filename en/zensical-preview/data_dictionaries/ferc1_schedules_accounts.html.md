# FERC Form 1 Schedules and Accounts

This page lists the schedules and chart of accounts of FERC Form 1, and where the data for each is found in the raw data. It is generated from the compiled `ferc1_schedules.json` and `ferc1_accounts.json` files when the documentation is built. See [FERC charts of accounts and schedule indexes](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html#access-ferc-metadata>) to download them, and [FERC Form 1 -- Annual Report of Major Electric Utilities](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc1.html>) for more about the form.

Every schedule and account has its own link target, so it can be linked to directly. The anchors are `#ferc1-schedule-<page>` and `#ferc1-account-<account>`, with any dots or underscores in the number written as hyphens.

## Schedules

Schedules are identified by the page number of the blank form on which they begin, as in the form's own list of schedules. The form has 81 schedules. Also listed are 11 schedules that FERC has dropped, since the older raw data has them. FERC has reused some of their names and pages. The link target of a dropped schedule ends with the final year FERC required it, as in `#ferc1-schedule-<page>-<year>`.

### Schedule 1: Identification

Respondent identification and annual corporate officer certification: exact legal name, previous name and date of change, principal office address, contact person (name, title, address, telephone), whether the filing is an original or a resubmission, the report date, and the certifying officer's attestation that the report and its financial statements are correct. The page also holds the form's List of Schedules, in which the filer marks each schedule as complete or not applicable.

**PUDL tables:** [`core_ferc1__yearly_identification_certification`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-identification-certification>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`corporate_officer_certification_001_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/corporate_officer_certification_001_duration>), [`identification_001_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/identification_001_duration>)
>
> **Raw DBF tables:** [`f1_ident_attsttn`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_ident_attsttn>)

### Schedule 2: List of Schedules

The form's List of Schedules (Page 2), indexing every Form 1 schedule by title and reference page number, with a remarks column where the respondent marks schedules as not applicable or explains omissions. It carries no financial data of its own.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`list_of_schedules_002_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/list_of_schedules_002_duration>)
>
> **Raw DBF tables:** [`f1_schedules_list`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_schedules_list>)

### Schedule 101: General Information

General corporate information: the officer who has custody of the general books of account and where the books are kept, the state and date of incorporation (including any special law), whether the property was held by a receiver or trustee during the year, the type of utility service provided (electric, gas, other) and the states served, the date and state of any reorganization, merger or consolidation, and the number of employees at year end.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`general_information_101_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/general_information_101_duration>)
>
> **Raw DBF tables:** [`f1_general_info`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_general_info>)

### Schedule 102: Control Over Respondent

Control over the respondent at year end: the name of any corporation, business trust or similar organization (or jointly acting group) that held control, how and to what extent control was held, the chain of ownership up to the main parent in a holding company structure, and trustee and beneficiary details where control was held in trust. Free-text; one respondent usually has zero to a few rows.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`control_over_respondent_102_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/control_over_respondent_102_duration>)
>
> **Raw DBF tables:** [`f1_control_respdnt`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_control_respdnt>)

### Schedule 103: Corporations Controlled by Respondent

Corporations, business trusts and similar organizations controlled directly or indirectly by the respondent at any time during the year (subsidiaries and affiliates): company name, kind of business, and percent of voting stock owned. Footnotes explain how indirect, joint or ended control was exercised. Control is defined by the Uniform System of Accounts.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`corporations_controlled_by_respondent_103_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/corporations_controlled_by_respondent_103_duration>), [`corporations_controlled_by_respondent_103_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/corporations_controlled_by_respondent_103_instant>)
>
> **Raw DBF tables:** [`f1_respdnt_control`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_respdnt_control>)

### Schedule 104: Officers

Executive officers earning $50,000 or more (president, secretary, treasurer, vice presidents in charge of a principal business unit, and others with policy-making roles): title, name, salary for the year, and the dates each incumbent started and ended in the position, including previous incumbents when a change was made during the year.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`officers_104_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/officers_104_duration>)
>
> **Raw DBF tables:** [`f1_officers_co`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_officers_co>)

### Schedule 105: Directors

Directors who held office at any time during the year: name (and title if also an officer of the respondent), principal business address, whether the director was a member of the Executive Committee, and whether the director chaired it.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`directors_105_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/directors_105_duration>)
>
> **Raw DBF tables:** [`f1_co_directors`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_co_directors>)

### Schedule 106: Information on Formula Rates

Whether the respondent has FERC-accepted formula rates and, if so, the FERC rate schedule or tariff number and the FERC proceeding (docket number) that accepted each rate or a change to it. Used to identify respondents with formula-rate transmission or wholesale tariffs.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`information_on_formula_rates_106_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/information_on_formula_rates_106_duration>), [`information_on_formula_rates_106a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/information_on_formula_rates_106a_duration>), [`information_on_formula_rates_106b_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/information_on_formula_rates_106b_duration>)
>
> **Raw DBF tables:** [`f1_106_2009`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_106_2009>), [`f1_106a_2009`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_106a_2009>), [`f1_106b_2009`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_106b_2009>)

### Schedule 106: Security Holders and Voting Powers (dropped after 2001)

The respondent's largest holders of voting securities: each security holder with total votes and votes from common stock, preferred stock and other securities, with totals for all voting securities and all security holders. Also the latest closing date of the stock book, the total votes cast and votes cast by proxy at the latest general meeting, and the date and place of that meeting.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_security_holder`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_security_holder>)

### Schedule 108: Important Changes During the Year

Narrative disclosure of important changes during the year, answered in numbered inquiries: franchise rights acquired or relinquished, acquisitions or mergers, purchases and sales of operating units, important leaseholds, important extension or reduction of transmission or distribution systems, obligations and securities issued, changes in articles of incorporation, contracts with officers and directors, wage scale changes, and regulatory proceedings and other significant events. Responses are free text and often cross-reference other schedules.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`important_changes_during_the_quarter_year_108_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/important_changes_during_the_quarter_year_108_duration>)
>
> **Raw DBF tables:** [`f1_important_chg`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_important_chg>)

### Schedule 110: Comparative Balance Sheet

The comparative balance sheet at the end of the current year and the prior year-end, in dollars, organized by Uniform System of Accounts line items, each with a reference to its supporting schedule page. Assets and other debits: utility plant (Accounts 101-106, 114), construction work in progress (107), accumulated depreciation and amortization (108, 110, 111, 115), nuclear fuel (120.1-120.6), other property and investments (121-128), current and accrued assets (131-176, including cash, receivables, fuel and materials inventories, prepayments, and derivative assets), and deferred debits (181-190). Liabilities and other credits: proprietary capital (201-219), long-term debt (221-226), other noncurrent liabilities (227-230), current and accrued liabilities (231-245), and deferred credits (252-257, 281-283).

**PUDL tables:** [`core_ferc1__yearly_balance_sheet_assets_sched110`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-balance-sheet-assets-sched110>), [`core_ferc1__yearly_balance_sheet_liabilities_sched110`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-balance-sheet-liabilities-sched110>), [`out_ferc1__yearly_balance_sheet_assets_sched110`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-balance-sheet-assets-sched110>), [`out_ferc1__yearly_balance_sheet_liabilities_sched110`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-balance-sheet-liabilities-sched110>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_detailed_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-balance-sheet-assets>), [`out_ferc1__yearly_detailed_balance_sheet_liabilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-balance-sheet-liabilities>), [`out_ferc1__yearly_rate_base`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-rate-base>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`comparative_balance_sheet_assets_and_other_debits_110_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/comparative_balance_sheet_assets_and_other_debits_110_instant>), [`comparative_balance_sheet_liabilities_and_other_credits_110_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/comparative_balance_sheet_liabilities_and_other_credits_110_instant>)
>
> **Raw DBF tables:** [`f1_bal_sheet_cr`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_bal_sheet_cr>), [`f1_comp_balance_db`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_comp_balance_db>)
>
> **Accounts:** [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-101>), [101.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-101-1>), [102](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-102>), [103](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-103>), [103.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-103-1>), [104](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-104>), [105](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-105>), [106](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-106>), [107](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-107>), [108](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-108>), [110](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-110>), [111](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-111>), [114](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-114>), [115](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-115>), [116](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-116>), [120.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-1>), [120.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-2>), [120.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-3>), [120.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-4>), [120.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-5>), [120.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-6>), [121](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-121>), [122](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-122>), [123](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-123>), [123.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-123-1>), [124](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-124>), [125](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-125>), [126](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-126>), [127](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-127>), [128](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-128>), [129](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-129>), [130](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-130>), [131](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-131>), [132](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-132>), [133](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-133>), [134](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-134>), [135](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-135>), [136](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-136>), [141](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-141>), [142](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-142>), [143](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-143>), [144](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-144>), [145](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-145>), [146](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-146>), [151](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-151>), [152](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-152>), [153](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-153>), [154](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-154>), [155](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-155>), [156](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-156>), [157](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-157>), [158.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158-1>), [158.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158-2>), [158.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158-3>), [158.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158-4>), [163](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-163>), [165](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-165>), [171](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-171>), [172](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-172>), [173](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-173>), [174](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-174>), [175](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-175>), [176](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-176>), [181](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-181>), [182.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-182-1>), [182.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-182-2>), [182.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-182-3>), [183](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-183>), [184](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-184>), [185](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-185>), [186](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-186>), [187](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-187>), [188](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-188>), [189](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-189>), [190](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-190>), [201](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-201>), [202](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-202>), [203](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-203>), [204](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-204>), [205](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-205>), [206](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-206>), [207](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-207>), [208](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-208>), [209](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-209>), [210](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-210>), [211](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-211>), [212](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-212>), [213](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-213>), [214](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-214>), [215](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-215>), [215.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-215-1>), [216](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-216>), [216.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-216-1>), [217](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-217>), [218](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-218>), [219](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-219>), [221](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-221>), [222](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-222>), [223](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-223>), [224](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-224>), [225](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-225>), [226](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-226>), [227](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-227>), [228.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-228-1>), [228.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-228-2>), [228.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-228-3>), [228.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-228-4>), [229](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-229>), [230](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-230>), [231](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-231>), [232](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-232>), [233](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-233>), [234](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-234>), [235](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-235>), [236](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-236>), [237](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-237>), [238](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-238>), [239](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-239>), [240](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-240>), [241](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-241>), [242](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-242>), [243](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-243>), [244](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-244>), [245](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-245>), [252](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-252>), [253](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-253>), [254](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-254>), [255](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-255>), [256](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-256>), [257](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-257>), [281](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-281>), [282](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-282>), [283](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-283>)
>
> **Form 2 accounts:** [117](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117>), [164.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-164-1>), [164.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-164-2>), [164.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-164-3>), [166](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-166>), [167](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-167>), [183.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-183-1>), [183.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-183-2>), [191](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-191>)

### Schedule 114: Statement of Income for the Year

The statement of income for the year (and by quarter in quarterly filings), reported in total and split into electric, gas and other utility functions. Covers utility operating income (operating revenues Account 400, operation and maintenance expenses 401-402, depreciation and amortization 403-407, taxes 408.1-411), other income and deductions (415-421), interest charges (427-431), extraordinary items (434-435), and net income, with page references to the supporting schedules for each line.

**PUDL tables:** [`core_ferc1__yearly_income_statements_sched114`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-income-statements-sched114>), [`out_ferc1__yearly_income_statements_sched114`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-income-statements-sched114>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_detailed_income_statements`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-income-statements>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`statement_of_income_114_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/statement_of_income_114_duration>)
>
> **Raw DBF tables:** [`f1_incm_stmnt_2`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_incm_stmnt_2>), [`f1_income_stmnt`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_income_stmnt>)
>
> **Accounts:** [400](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-400>), [401](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-401>), [402](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-402>), [403](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-403>), [403.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-403-1>), [404](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-404>), [405](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-405>), [406](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-406>), [407](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-407>), [407.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-407-3>), [407.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-407-4>), [408.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-408-1>), [408.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-408-2>), [409.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-409-1>), [409.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-409-2>), [409.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-409-3>), [410.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-410-1>), [410.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-410-2>), [411.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-1>), [411.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-2>), [411.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-4>), [411.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-5>), [411.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-6>), [411.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-7>), [411.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-8>), [411.9](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-9>), [411.10](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-10>), [411.11](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-11>), [411.12](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-12>), [412](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-412>), [413](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-413>), [414](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-414>), [415](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-415>), [416](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-416>), [417](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-417>), [417.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-417-1>), [418](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-418>), [418.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-418-1>), [419](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-419>), [419.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-419-1>), [420](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-420>), [421](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-421>), [421.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-421-1>), [421.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-421-2>), [425](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-425>), [426.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426-1>), [426.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426-2>), [426.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426-3>), [426.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426-4>), [426.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426-5>), [427](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-427>), [428](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-428>), [428.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-428-1>), [429](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-429>), [429.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-429-1>), [430](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-430>), [431](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-431>), [432](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-432>), [434](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-434>), [435](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-435>)
>
> **Form 2 accounts:** [407.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-407-2>)

### Schedule 118: Statement of Retained Earnings for the Year

The statement of retained earnings for the year: beginning balances, credits and debits to unappropriated retained earnings (Accounts 433 and 436-439), appropriations (Account 215, 215.1), appropriated amortization reserve (Account 214), unappropriated undistributed subsidiary earnings (Account 216.1), dividends declared by class of stock, adjustments to opening retained earnings, and ending balances for the current and previous periods.

**PUDL tables:** [`core_ferc1__yearly_retained_earnings_sched118`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-retained-earnings-sched118>), [`out_ferc1__yearly_retained_earnings_sched118`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-retained-earnings-sched118>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_detailed_balance_sheet_liabilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-balance-sheet-liabilities>), [`out_ferc1__yearly_rate_base`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-rate-base>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`retained_earnings_118_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/retained_earnings_118_duration>), [`retained_earnings_118_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/retained_earnings_118_instant>), [`retained_earnings_appropriated_118_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/retained_earnings_appropriated_118_duration>), [`retained_earnings_appropriated_118_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/retained_earnings_appropriated_118_instant>), [`retained_earnings_appropriations_118_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/retained_earnings_appropriations_118_duration>), [`retained_earnings_common_stock_118_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/retained_earnings_common_stock_118_duration>), [`retained_earnings_credit_118_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/retained_earnings_credit_118_duration>), [`retained_earnings_debit_118_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/retained_earnings_debit_118_duration>), [`retained_earnings_preferred_stock_118_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/retained_earnings_preferred_stock_118_duration>), [`retained_earnings_unappropriated_undistributed_subsidiary_earnings_118_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/retained_earnings_unappropriated_undistributed_subsidiary_earnings_118_duration>)
>
> **Raw DBF tables:** [`f1_retained_erng`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_retained_erng>)
>
> **Accounts:** [215](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-215>), [215.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-215-1>), [216](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-216>), [216.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-216-1>), [418.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-418-1>), [433](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-433>), [436](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-436>), [437](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-437>), [438](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-438>), [439](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-439>)

### Schedule 120: Statement of Cash Flows

The statement of cash flows for the year to date: cash flows from operating activities (net income, noncash charges and credits to income, changes in operating assets and liabilities), investing activities (construction and acquisition of plant, investments, proceeds from disposals), and financing activities (proceeds from and payments on long-term debt, preferred and common stock issuance and retirement, dividends), with the net change in cash and cash equivalents reconciled to the balance sheet. Current and previous year columns.

**PUDL tables:** [`core_ferc1__yearly_cash_flows_sched120`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-cash-flows-sched120>), [`out_ferc1__yearly_cash_flows_sched120`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-cash-flows-sched120>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`statement_of_cash_flows_120_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/statement_of_cash_flows_120_duration>), [`statement_of_cash_flows_120_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/statement_of_cash_flows_120_instant>), [`statement_of_cash_flows_other_payment_for_retirement_to_financing_acitivities_120_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/statement_of_cash_flows_other_payment_for_retirement_to_financing_acitivities_120_duration>), [`statement_of_cash_flows_sequence_other_adjustments_by_outside_forces_to_financing_cash_flows_120_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/statement_of_cash_flows_sequence_other_adjustments_by_outside_forces_to_financing_cash_flows_120_duration>), [`statement_of_cash_flows_sequence_other_adjustments_to_financing_cash_flows_120_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/statement_of_cash_flows_sequence_other_adjustments_to_financing_cash_flows_120_duration>), [`statement_of_cash_flows_sequence_other_adjustments_to_investing_cash_flows_120_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/statement_of_cash_flows_sequence_other_adjustments_to_investing_cash_flows_120_duration>), [`statement_of_cash_flows_sequence_other_adjustments_to_operating_cash_flows_120_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/statement_of_cash_flows_sequence_other_adjustments_to_operating_cash_flows_120_duration>), [`statement_of_cash_flows_sequence_other_items_for_investing_cash_flows_120_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/statement_of_cash_flows_sequence_other_items_for_investing_cash_flows_120_duration>), [`statement_of_cash_flows_sequence_other_operating_cash_flows_120_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/statement_of_cash_flows_sequence_other_operating_cash_flows_120_duration>)
>
> **Raw DBF tables:** [`f1_cash_flow`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_cash_flow>)

### Schedule 122: Notes to Financial Statements

Notes to the financial statements: free-text notes on the balance sheet, income statement, retained earnings statement and cash flow statement, including significant contingent assets and liabilities, IRS actions, dividends in arrears on cumulative preferred stock, accounting policy changes, regulatory assets and liabilities, and other required disclosures.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`notes_to_financial_statements_122_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/notes_to_financial_statements_122_duration>)
>
> **Raw DBF tables:** [`f1_note_fin_stmnt`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_note_fin_stmnt>)
>
> **Accounts:** [116](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-116>), [189](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-189>)

### Schedule 122a: Statement of Accumulated Other Comprehensive Income, Comprehensive Income, and Hedging Activities

Statement of accumulated other comprehensive income, comprehensive income, and hedging activities for the year to date. Columns report, net of tax, unrealized gains and losses on available-for-sale securities, minimum pension liability adjustments, foreign currency hedges, other adjustments, interest rate swap cash flow hedges, and other cash flow hedges, with totals recorded in Account 219 and the link to net income and comprehensive income. Fair value hedges are explained in a footnote.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`statement_of_accumulated_other_comprehensive_income_comprehensive_income_and_hedging_activities_122a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/statement_of_accumulated_other_comprehensive_income_comprehensive_income_and_hedging_activities_122a_duration>), [`statement_of_accumulated_other_comprehensive_income_comprehensive_income_and_hedging_activities_122a_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/statement_of_accumulated_other_comprehensive_income_comprehensive_income_and_hedging_activities_122a_instant>)
>
> **Raw DBF tables:** [`f1_cmpinc_hedge`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_cmpinc_hedge>), [`f1_cmpinc_hedge_a`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_cmpinc_hedge_a>)
>
> **Accounts:** [219](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-219>)

### Schedule 200: Summary of Utility Plant & Accumulated Provisions for Depreciation, Amortization & Depletion

Summary of total utility plant and the accumulated provisions for depreciation, amortization and depletion, split by function: electric, gas, up to three other utility functions, and common, plus the total company. Covers plant in service, plant leased to others, plant held for future use, construction work in progress, nuclear fuel, and the accumulated provisions that offset them. Feeds the utility plant lines of the balance sheet (Schedule 110).

**PUDL tables:** [`core_ferc1__yearly_utility_plant_summary_sched200`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-utility-plant-summary-sched200>), [`out_ferc1__yearly_utility_plant_summary_sched200`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-utility-plant-summary-sched200>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_detailed_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-balance-sheet-assets>), [`out_ferc1__yearly_rate_base`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-rate-base>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`summary_of_utility_plant_and_accumulated_provisions_for_depreciation_amortization_and_depletion_200_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/summary_of_utility_plant_and_accumulated_provisions_for_depreciation_amortization_and_depletion_200_instant>)
>
> **Raw DBF tables:** [`f1_utltyplnt_smmry`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_utltyplnt_smmry>)

### Schedule 202: Nuclear Fuel Materials

Nuclear fuel materials (Accounts 120.1 through 120.6 and 157) owned by the respondent: costs of fuel in process of refinement, conversion, enrichment and fabrication, fuel in stock, fuel in reactor, and spent fuel in cooling. Reports beginning balance, additions, amortization, other reductions and ending balance; leased nuclear fuel is described in an attached statement.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`nuclear_fuel_materials_202_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/nuclear_fuel_materials_202_duration>), [`nuclear_fuel_materials_202_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/nuclear_fuel_materials_202_instant>)
>
> **Raw DBF tables:** [`f1_nuclear_fuel`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_nuclear_fuel>)
>
> **Accounts:** [120.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-1>), [120.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-2>), [120.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-3>), [120.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-4>), [120.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-5>), [120.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-6>), [157](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-157>)

### Schedule 204: Electric Plant in Service

Original cost of electric plant in service by prescribed plant account, covering Account 101 (Electric Plant in Service, classified), 102 (purchased or sold), 103 (experimental, unclassified), 104 (leased to others) and 106 (completed construction not classified). Organized into intangible (301-303), steam production (310-316), nuclear production (320-325), hydraulic production (330-336), solar production (338.1-338.13), wind production (338.20-338.34), other renewable production (339.1-339.13), other production (340-346), transmission (350-359), distribution (360-374), energy storage (387.1-387.12), and general plant (389-399) accounts, with beginning-of-year balance, additions, retirements, adjustments, transfers, and end-of-year balance for each. Asset retirement cost revisions are included in additions and adjustments. Solar, wind, other renewable and energy storage plant have their own accounts from report year 2025; until then, energy storage equipment was in Accounts 348, 351 and 363.

**PUDL tables:** [`core_ferc1__yearly_plant_in_service_sched204`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-plant-in-service-sched204>), [`out_ferc1__yearly_plant_in_service_sched204`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-plant-in-service-sched204>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_detailed_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-balance-sheet-assets>), [`out_ferc1__yearly_rate_base`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-rate-base>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`electric_plant_in_service_204_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_plant_in_service_204_duration>), [`electric_plant_in_service_204_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_plant_in_service_204_instant>)
>
> **Raw DBF tables:** [`f1_plant_in_srvce`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_plant_in_srvce>)
>
> **Accounts:** [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-101>), [102](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-102>), [103](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-103>), [104](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-104>), [105](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-105>), [106](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-106>), [301](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-301>), [302](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-302>), [303](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-303>), [310](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-310>), [311](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-311>), [312](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-312>), [313](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-313>), [314](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-314>), [315](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-315>), [315.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-315-1>), [315.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-315-2>), [315.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-315-3>), [316](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-316>), [317](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-317>), [320](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-320>), [321](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-321>), [322](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-322>), [323](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-323>), [324](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-324>), [324.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-324-1>), [324.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-324-2>), [324.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-324-3>), [325](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-325>), [326](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-326>), [330](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-330>), [331](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-331>), [332](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-332>), [333](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-333>), [334](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-334>), [334.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-334-1>), [334.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-334-2>), [334.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-334-3>), [335](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-335>), [336](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-336>), [337](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-337>), [338.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-1>), [338.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-2>), [338.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-4>), [338.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-5>), [338.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-6>), [338.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-7>), [338.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-8>), [338.9](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-9>), [338.10](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-10>), [338.11](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-11>), [338.12](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-12>), [338.13](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-13>), [338.20](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-20>), [338.21](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-21>), [338.23](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-23>), [338.24](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-24>), [338.26](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-26>), [338.27](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-27>), [338.28](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-28>), [338.29](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-29>), [338.30](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-30>), [338.31](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-31>), [338.32](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-32>), [338.33](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-33>), [338.34](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338-34>), [339.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339-1>), [339.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339-2>), [339.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339-3>), [339.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339-4>), [339.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339-6>), [339.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339-8>), [339.9](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339-9>), [339.10](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339-10>), [339.11](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339-11>), [339.12](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339-12>), [339.13](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339-13>), [340](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-340>), [341](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-341>), [342](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-342>), [343](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-343>), [344](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-344>), [345](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-345>), [345.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-345-1>), [345.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-345-2>), [345.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-345-3>), [346](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-346>), [347](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-347>), [348](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-348>), [350](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-350>), [351](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-351>), [351.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-351-1>), [351.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-351-2>), [351.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-351-3>), [352](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-352>), [353](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-353>), [354](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-354>), [355](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-355>), [356](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-356>), [357](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-357>), [358](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-358>), [359](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-359>), [359.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-359-1>), [360](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-360>), [361](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-361>), [362](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-362>), [363](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-363>), [363.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-363-1>), [363.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-363-2>), [363.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-363-3>), [364](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-364>), [365](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-365>), [366](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-366>), [367](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-367>), [368](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-368>), [369](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-369>), [370](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-370>), [371](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-371>), [372](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-372>), [373](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-373>), [374](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-374>), [380](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-380>), [381](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-381>), [382](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-382>), [383](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-383>), [384](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-384>), [385](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-385>), [386](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-386>), [387.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387-1>), [387.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387-2>), [387.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387-3>), [387.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387-5>), [387.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387-6>), [387.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387-7>), [387.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387-8>), [387.9](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387-9>), [387.10](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387-10>), [387.11](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387-11>), [387.12](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387-12>), [389](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-389>), [390](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-390>), [391](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-391>), [392](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-392>), [393](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-393>), [394](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-394>), [395](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-395>), [396](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-396>), [397](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-397>), [397.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-397-1>), [397.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-397-2>), [397.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-397-3>), [398](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-398>), [399](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-399>), [399.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-399-1>)

### Schedule 208: Electric Plant in Service and Accumulated Provision for Depreciation by Function

Original cost of electric plant in service (Accounts 101, 102 and 106) and the accumulated provision for its depreciation and amortization, as balances at the end of the quarter, by plant function: intangible, steam, nuclear, conventional hydraulic, pumped storage, solar, wind, other renewable and other production, transmission, distribution, regional transmission and market operation, energy storage, and general plant. Solar, wind, other renewable and energy storage plant were added in 2025. Reported each quarter on FERC Form 3-Q rather than in the annual Form 1. In the raw data it appears only in the DBF-derived database (2004-2020); there is no XBRL table for it.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_208_elc_dep`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_208_elc_dep>)
>
> **Accounts:** [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-101>), [102](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-102>), [106](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-106>)

### Schedule 213: Electric Plant Leased to Others

Electric plant leased to others (Account 104): lessee name and whether it is an associated company, description of the property leased, Commission authorization, lease expiration date, and the balance at end of year.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`electric_plant_leased_to_others_213_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_plant_leased_to_others_213_duration>), [`electric_plant_leased_to_others_213_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_plant_leased_to_others_213_instant>), [`electric_plant_leased_to_others_totals_213_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_plant_leased_to_others_totals_213_instant>)
>
> **Raw DBF tables:** [`f1_leased`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_leased>)
>
> **Accounts:** [104](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-104>)

### Schedule 214: Electric Plant Held for Future Use

Electric plant held for future use (Account 105): each property with original cost of $250,000 or more, listed with description and location, the date originally included in the account, the date expected to enter utility service, and the balance at end of year. Smaller items are grouped. For property previously used in operations, also gives the date utility use was discontinued and the date cost was transferred to Account 105.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`electric_plant_held_for_future_use_214_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_plant_held_for_future_use_214_duration>), [`electric_plant_held_for_future_use_214_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_plant_held_for_future_use_214_instant>), [`electric_plant_held_for_future_use_totals_214_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_plant_held_for_future_use_totals_214_instant>)
>
> **Raw DBF tables:** [`f1_plant`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_plant>)
>
> **Accounts:** [105](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-105>)

### Schedule 216: Construction Work in Progress-Electric

Construction work in progress for electric plant (Account 107): description of each project in process of construction and its balance at end of year. Research, development and demonstration projects are listed last, and minor projects (under 5 percent of the Account 107 balance or $1,000,000, whichever is less) may be grouped.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`construction_work_in_progress_electric_216_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/construction_work_in_progress_electric_216_duration>), [`construction_work_in_progress_electric_216_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/construction_work_in_progress_electric_216_instant>), [`construction_work_in_progress_electric_total_216_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/construction_work_in_progress_electric_total_216_instant>)
>
> **Raw DBF tables:** [`f1_work`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_work>)
>
> **Accounts:** [107](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-107>)

### Schedule 217: Construction Overheads-Electric (dropped after 2001)

Overheads charged to electric plant construction, by kind of overhead (for example engineering and supervision, administrative and general, payroll taxes, and the allowance for funds used during construction), with the total amount charged for the year.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_construction`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_construction>)

### Schedule 218: General Description of Construction Overhead Procedure (dropped after 2001)

How construction overheads were determined and charged, and the computation of rates for the allowance for funds used during construction: short-term debt, long-term debt, preferred stock and common equity amounts, capitalization ratios and cost rates, the average balance of construction work in progress, and the resulting rates for borrowed and other funds.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_overhead`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_overhead>)

### Schedule 219: Accumulated Provision for Depreciation of Electric Utility Plant

Accumulated provision for depreciation of electric utility plant (Account 108) in two sections. Section A gives the balance at beginning of year, depreciation provisions (Accounts 403, 403.1 and related), net charges for plant retired, cost of removal, salvage, other adjustments, and the ending balance, in total and for plant in service, plant held for future use (Account 105) and plant leased to others (Account 104). Section B breaks the ending balance down by functional classification: intangible, steam, nuclear, hydraulic, solar, wind, other renewable and other production, transmission, distribution, energy storage, and general plant. Solar, wind, other renewable and energy storage plant are separate from report year 2025.

**PUDL tables:** [`core_ferc1__yearly_depreciation_by_function_sched219`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-by-function-sched219>), [`core_ferc1__yearly_depreciation_changes_sched219`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-changes-sched219>), [`out_ferc1__yearly_depreciation_by_function_sched219`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-depreciation-by-function-sched219>), [`out_ferc1__yearly_depreciation_changes_sched219`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-depreciation-changes-sched219>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_detailed_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-balance-sheet-assets>), [`out_ferc1__yearly_rate_base`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-rate-base>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`accumulated_provision_for_depreciation_of_electric_utility_plant_changes_section_a_219_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_provision_for_depreciation_of_electric_utility_plant_changes_section_a_219_duration>), [`accumulated_provision_for_depreciation_of_electric_utility_plant_changes_section_a_219_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_provision_for_depreciation_of_electric_utility_plant_changes_section_a_219_instant>), [`accumulated_provision_for_depreciation_of_electric_utility_plant_changes_section_a_sequence_other_accounts_219_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_provision_for_depreciation_of_electric_utility_plant_changes_section_a_sequence_other_accounts_219_duration>), [`accumulated_provision_for_depreciation_of_electric_utility_plant_changes_section_a_sequence_other_items_219_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_provision_for_depreciation_of_electric_utility_plant_changes_section_a_sequence_other_items_219_duration>), [`accumulated_provision_for_depreciation_of_electric_utility_plant_functional_classification_section_b_219_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_provision_for_depreciation_of_electric_utility_plant_functional_classification_section_b_219_instant>)
>
> **Raw DBF tables:** [`f1_accumdepr_prvsn`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_accumdepr_prvsn>)
>
> **Accounts:** [108](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-108>), [403](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-403>), [403.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-403-1>), [413](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-413>)

### Schedule 221: Nonutility Property (Account 121) (dropped after 2001)

Nonutility property (Account 121) by description and location: balance at beginning of year, purchases, sales and transfers during the year, and balance at end of year, with minor items grouped by whether the property was previously devoted to public service.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_nonutility_prop`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_nonutility_prop>)
>
> **Accounts:** [121](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-121>)

### Schedule 224: Investment of Subsidiary Companies

Investments in subsidiary companies (Account 123.1), listed by subsidiary: securities owned (with date acquired, maturity, and amount at beginning of year), investment advances (notes and open accounts subject to repayment), and equity in undistributed subsidiary earnings (including earnings from Account 418.1), with revenues for the year, amounts of investment disposed of, and the ending balance. Each company is sub-totaled.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`investments_in_subsidiary_companies_224_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/investments_in_subsidiary_companies_224_duration>), [`investments_in_subsidiary_companies_224_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/investments_in_subsidiary_companies_224_instant>), [`investments_in_subsidiary_companies_totals_224_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/investments_in_subsidiary_companies_totals_224_duration>), [`investments_in_subsidiary_companies_totals_224_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/investments_in_subsidiary_companies_totals_224_instant>)
>
> **Raw DBF tables:** [`f1_sbsdry_detail`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_sbsdry_detail>), [`f1_sbsdry_totals`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_sbsdry_totals>)
>
> **Accounts:** [123.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-123-1>), [418.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-418-1>)

### Schedule 227: Materials and Supplies

Materials and supplies inventory at beginning and end of year by Uniform System of Accounts classification: fuel stock (Account 151), fuel stock expenses undistributed (152), residuals and extracted products (153), plant materials and operating supplies (154) by function (production, transmission, distribution, regional market, and so on), merchandise (155), other materials and supplies (156), nuclear materials held for sale (157), and stores expense undistributed (163), with the departments that use each class of material. Important inventory adjustments are explained in footnotes.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`materials_and_supplies_227_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/materials_and_supplies_227_duration>), [`materials_and_supplies_227_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/materials_and_supplies_227_instant>), [`materials_and_supplies_other_classes_227_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/materials_and_supplies_other_classes_227_duration>), [`materials_and_supplies_other_classes_227_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/materials_and_supplies_other_classes_227_instant>)
>
> **Raw DBF tables:** [`f1_mtrl_spply`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_mtrl_spply>)
>
> **Accounts:** [151](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-151>), [152](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-152>), [153](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-153>), [154](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-154>), [155](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-155>), [156](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-156>), [157](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-157>), [163](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-163>)

### Schedule 228: Allowances and Environmental Credits

Inventories and transactions of emission allowances and environmental credits, reported in counts (number) and dollar amounts by year of first eligibility for use: the current year, the three succeeding years, and the remaining later years. One inventory covers allowances (Account 158.1) and bundled and unbundled environmental credits (158.3 and 158.4), and a separate section covers withheld allowances (158.2). Through report year 2024 the form asked only for allowances, with SO2 and NOx allowances in separate sections. Lines give the beginning balance, allowances issued and returned by the authoritative agency (the EPA on older forms), acquisitions by purchase or transfer (with vendor names and associated-company flags), relinquishments (charged to Accounts 509, 555.2 and 555.3), sales and transfers (with purchaser names, cost, proceeds, and gains or losses), withheld allowances and their sale proceeds, and the ending balance.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`allowances_accounts_158_1_and_158_2_228a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_accounts_158_1_and_158_2_228a_duration>), [`allowances_accounts_158_1_and_158_2_228a_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_accounts_158_1_and_158_2_228a_instant>), [`allowances_accounts_158_1_and_158_2_cost_of_sales_and_transfers_228a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_accounts_158_1_and_158_2_cost_of_sales_and_transfers_228a_duration>), [`allowances_accounts_158_1_and_158_2_cost_of_sales_and_transfers_section_b_228b_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_accounts_158_1_and_158_2_cost_of_sales_and_transfers_section_b_228b_duration>), [`allowances_accounts_158_1_and_158_2_other_relinquished_228a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_accounts_158_1_and_158_2_other_relinquished_228a_duration>), [`allowances_accounts_158_1_and_158_2_other_relinquished_section_b_228b_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_accounts_158_1_and_158_2_other_relinquished_section_b_228b_duration>), [`allowances_accounts_158_1_and_158_2_purchases_and_transfers_228a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_accounts_158_1_and_158_2_purchases_and_transfers_228a_duration>), [`allowances_accounts_158_1_and_158_2_purchases_and_transfers_section_b_228b_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_accounts_158_1_and_158_2_purchases_and_transfers_section_b_228b_duration>), [`allowances_accounts_158_1_and_158_2_section_b_228b_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_accounts_158_1_and_158_2_section_b_228b_duration>), [`allowances_accounts_158_1_and_158_2_section_b_228b_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_accounts_158_1_and_158_2_section_b_228b_instant>), [`allowances_and_environmental_credits_accounts_158_1_158_2_158_3_and_158_4_228a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_and_environmental_credits_accounts_158_1_158_2_158_3_and_158_4_228a_duration>), [`allowances_and_environmental_credits_accounts_158_1_158_2_158_3_and_158_4_228a_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_and_environmental_credits_accounts_158_1_158_2_158_3_and_158_4_228a_instant>), [`allowances_and_environmental_credits_accounts_158_1_158_2_158_3_and_158_4_cost_of_sales_and_transfers_228a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_and_environmental_credits_accounts_158_1_158_2_158_3_and_158_4_cost_of_sales_and_transfers_228a_duration>), [`allowances_and_environmental_credits_accounts_158_1_158_2_158_3_and_158_4_other_relinquished_228a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_and_environmental_credits_accounts_158_1_158_2_158_3_and_158_4_other_relinquished_228a_duration>), [`allowances_and_environmental_credits_accounts_158_1_158_2_158_3_and_158_4_purchases_and_transfers_228a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/allowances_and_environmental_credits_accounts_158_1_158_2_158_3_and_158_4_purchases_and_transfers_228a_duration>)
>
> **Raw DBF tables:** [`f1_allowances`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_allowances>), [`f1_allowances_nox`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_allowances_nox>)
>
> **Accounts:** [158.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158-1>), [158.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158-2>), [158.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158-3>), [158.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158-4>), [509](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-509>), [555.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555-2>), [555.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555-3>)

### Schedule 230a: Extraordinary Property Losses

Extraordinary property losses (Account 182.1) written off during the year: description of each loss (including the date of Commission authorization to use Account 182.1 and the amortization period), total amount of loss, losses recognized during the year, and the amounts written off or yet to be recognized at year end.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`extraordinary_property_losses_230a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/extraordinary_property_losses_230a_duration>), [`extraordinary_property_losses_230a_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/extraordinary_property_losses_230a_instant>), [`extraordinary_property_losses_totals_230a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/extraordinary_property_losses_totals_230a_duration>), [`extraordinary_property_losses_totals_230a_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/extraordinary_property_losses_totals_230a_instant>)
>
> **Raw DBF tables:** [`f1_xtraordnry_loss`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_xtraordnry_loss>)
>
> **Accounts:** [182.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-182-1>)

### Schedule 230b: Unrecovered Plant and Regulatory Study Costs

Unrecovered plant and regulatory study costs (Account 182.2) written off during the year: description of each item (including the date of Commission authorization and the amortization period), total amount of charges, amounts recognized during the year, and amounts not yet recognized.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`unrecovered_plant_and_regulatory_study_costs_230b_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/unrecovered_plant_and_regulatory_study_costs_230b_duration>), [`unrecovered_plant_and_regulatory_study_costs_230b_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/unrecovered_plant_and_regulatory_study_costs_230b_instant>), [`unrecovered_plant_and_regulatory_study_costs_totals_230b_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/unrecovered_plant_and_regulatory_study_costs_totals_230b_duration>), [`unrecovered_plant_and_regulatory_study_costs_totals_230b_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/unrecovered_plant_and_regulatory_study_costs_totals_230b_instant>)
>
> **Raw DBF tables:** [`f1_unrcvrd_cost`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_unrcvrd_cost>)
>
> **Accounts:** [182.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-182-2>)

### Schedule 231: Transmission Service and Generation Interconnection Study Costs

Transmission service and generation interconnection study costs: each study listed separately with its description, the cost incurred during the period, the account charged with that cost, reimbursements received from the requester, and the account credited with the reimbursement. Transmission studies and generator interconnection studies are reported in separate groups.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`transmission_service_and_generation_interconnection_study_costs_231_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transmission_service_and_generation_interconnection_study_costs_231_duration>), [`transmission_service_and_generation_interconnection_study_costs_totals_231_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transmission_service_and_generation_interconnection_study_costs_totals_231_duration>)
>
> **Raw DBF tables:** [`f1_231_trn_stdycst`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_231_trn_stdycst>)

### Schedule 232: Other Regulatory Assets

Other regulatory assets (Account 182.3), listed by description and purpose, including the rate order docket number where applicable: balance at beginning of period, debits, amounts written off during the period with the account charged, credits, and balance at end of period. Minor items (under 5 percent of the Account 182.3 balance or $100,000, whichever is less) may be grouped, and the amortization period is shown for assets being amortized.

**PUDL tables:** [`core_ferc1__yearly_other_regulatory_assets_sched232`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-other-regulatory-assets-sched232>), [`out_ferc1__yearly_other_regulatory_assets_sched232`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-other-regulatory-assets-sched232>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`other_regulatory_assets_account_182_3_232_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_regulatory_assets_account_182_3_232_duration>), [`other_regulatory_assets_account_182_3_232_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_regulatory_assets_account_182_3_232_instant>), [`other_regulatory_assets_account_182_3_totals_232_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_regulatory_assets_account_182_3_totals_232_duration>), [`other_regulatory_assets_account_182_3_totals_232_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_regulatory_assets_account_182_3_totals_232_instant>)
>
> **Raw DBF tables:** [`f1_othr_reg_assets`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_othr_reg_assets>)
>
> **Accounts:** [182.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-182-3>)

### Schedule 233: Miscellaneous Deferred Debits

Miscellaneous deferred debits (Account 186) itemized by class: balance at beginning of year, debits, credits (with the account credited and the amount), and balance at end of year. The amortization period is shown for items being amortized, and minor items (1 percent of the Account 186 balance or $100,000, whichever is less) may be grouped. Includes a line for miscellaneous work in progress and deferred regulatory commission expenses.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`miscellaneous_deferred_debits_account_186_233_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/miscellaneous_deferred_debits_account_186_233_duration>), [`miscellaneous_deferred_debits_account_186_233_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/miscellaneous_deferred_debits_account_186_233_instant>), [`miscellaneous_deferred_debits_account_186_totals_233_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/miscellaneous_deferred_debits_account_186_totals_233_duration>), [`miscellaneous_deferred_debits_account_186_totals_233_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/miscellaneous_deferred_debits_account_186_totals_233_instant>)
>
> **Raw DBF tables:** [`f1_misc_dfrrd_dr`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_misc_dfrrd_dr>)
>
> **Accounts:** [186](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-186>)

### Schedule 234: Accumulated Deferred Income Taxes

Accumulated deferred income taxes (Account 190) with a description and location of each item, balance at beginning and end of year, reported separately for electric, gas, and other utility functions, with a total. Deferrals relating to other income and deductions are included in the Other (Specify) lines.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`accumulated_deferred_income_taxes_account_190_234_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_account_190_234_instant>), [`accumulated_deferred_income_taxes_account_190_electric_234_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_account_190_electric_234_duration>), [`accumulated_deferred_income_taxes_account_190_electric_234_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_account_190_electric_234_instant>), [`accumulated_deferred_income_taxes_account_190_gas_234_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_account_190_gas_234_duration>), [`accumulated_deferred_income_taxes_account_190_gas_234_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_account_190_gas_234_instant>), [`accumulated_deferred_income_taxes_account_190_notes_234_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_account_190_notes_234_duration>), [`accumulated_deferred_income_taxes_account_190_other_234_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_account_190_other_234_duration>), [`accumulated_deferred_income_taxes_account_190_other_234_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_account_190_other_234_instant>)
>
> **Raw DBF tables:** [`f1_adit_190_detail`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_adit_190_detail>), [`f1_adit_190_notes`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_adit_190_notes>)
>
> **Accounts:** [190](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-190>)

### Schedule 250: Capital Stock

Common and preferred capital stock at year end (Accounts 201 and 204; reacquired stock in Account 217): class and series of stock with the name of the stock exchange, shares authorized by charter, par or stated value per share, call price at year end, shares and dollar amounts outstanding per the balance sheet, and shares and amounts held by the respondent as reacquired stock or in sinking and other funds. Separate totals are shown for common and preferred stock.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`capital_stock_account_201_and_204_250_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/capital_stock_account_201_and_204_250_duration>), [`capital_stock_account_201_and_204_250_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/capital_stock_account_201_and_204_250_instant>), [`capital_stock_account_201_and_204_totals_250_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/capital_stock_account_201_and_204_totals_250_instant>), [`capital_stock_common_stock_account_201_250_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/capital_stock_common_stock_account_201_250_duration>), [`capital_stock_common_stock_account_201_250_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/capital_stock_common_stock_account_201_250_instant>), [`capital_stock_common_stock_account_201_totals_250_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/capital_stock_common_stock_account_201_totals_250_instant>), [`capital_stock_preferred_stock_account_204_250_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/capital_stock_preferred_stock_account_204_250_duration>), [`capital_stock_preferred_stock_account_204_250_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/capital_stock_preferred_stock_account_204_250_instant>), [`capital_stock_preferred_stock_account_204_totals_250_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/capital_stock_preferred_stock_account_204_totals_250_instant>)
>
> **Raw DBF tables:** [`f1_capital_stock`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_capital_stock>)
>
> **Accounts:** [201](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-201>), [204](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-204>), [217](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-217>)

### Schedule 252: Capital Stock Subscribed, Capital Stock Liability for Conversion, Premium on Capital Stock, and Installments Received on Capital Stock (dropped after 2001)

Capital stock subscribed (Accounts 202 common, 205 preferred), capital stock liability for conversion (203 common, 206 preferred), premium on capital stock (207), and installments received on capital stock (212): the number of shares and the amount for each account and class or series of stock.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_csscslc_pcsircs`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_csscslc_pcsircs>)
>
> **Accounts:** [202](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-202>), [203](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-203>), [205](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-205>), [206](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-206>), [207](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-207>), [212](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-212>)

### Schedule 253: Other Paid-in Capital

Other paid-in capital by account, each with beginning balance, changes, and ending balance reconciled to the balance sheet: donations received from stockholders (Account 208), reduction in par or stated value of capital stock (209), gain on resale or cancellation of reacquired capital stock (210), and miscellaneous paid-in capital (211). Changes in each account are explained with the accounting entries.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`other_paid_in_capital_accounts_208_211_253_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_paid_in_capital_accounts_208_211_253_duration>), [`other_paid_in_capital_accounts_208_211_donations_received_from_stockholders_253_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_paid_in_capital_accounts_208_211_donations_received_from_stockholders_253_duration>), [`other_paid_in_capital_accounts_208_211_miscellaneous_paid_in_capital_253_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_paid_in_capital_accounts_208_211_miscellaneous_paid_in_capital_253_duration>), [`other_paid_in_capital_accounts_208_211_reduction_in_par_or_stated_value_of_capital_stock_253_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_paid_in_capital_accounts_208_211_reduction_in_par_or_stated_value_of_capital_stock_253_duration>), [`other_paid_in_capital_accounts_208_211_required_capital_stock_253_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_paid_in_capital_accounts_208_211_required_capital_stock_253_duration>), [`other_paid_in_capital_accounts_208_211_total_253_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_paid_in_capital_accounts_208_211_total_253_duration>), [`other_paid_in_capital_accounts_208_211_total_253_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_paid_in_capital_accounts_208_211_total_253_instant>)
>
> **Raw DBF tables:** [`f1_othr_pd_in_cptl`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_othr_pd_in_cptl>)
>
> **Accounts:** [208](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-208>), [209](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-209>), [210](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-210>), [211](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-211>)

### Schedule 254a: Discount on Capital Stock (Account 213) (dropped after 2001)

Discount on capital stock (Account 213) by class and series of stock: balance at end of year.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_dscnt_cptl_stk`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_dscnt_cptl_stk>)
>
> **Accounts:** [213](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-213>)

### Schedule 254b: Capital Stock Expense

Capital stock expense (Account 214) by class and series of stock: balance at end of year, with an attached statement of any change during the year and the reason for any charge-off and the account charged.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`capital_stock_expense_account_214_254b_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/capital_stock_expense_account_214_254b_duration>), [`capital_stock_expense_account_214_254b_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/capital_stock_expense_account_214_254b_instant>), [`capital_stock_expense_account_214_totals_254b_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/capital_stock_expense_account_214_totals_254b_instant>)
>
> **Raw DBF tables:** [`f1_cptl_stk_expns`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_cptl_stk_expns>)
>
> **Accounts:** [214](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-214>)

### Schedule 256: Long-Term Debt

Long-term debt included in Accounts 221 (bonds), 222 (reacquired bonds), 223 (advances from associated companies), and 224 (other long-term debt), listed by class and series of obligation with coupon rate, related account number, principal amount issued, total expense, premium or discount, amounts outstanding, interest for the year (Accounts 427 and 430), and dates of issue and maturity. Advances from associated companies are split into notes and open accounts, and receivers' certificates show the court and order date.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`long_term_debt_account_221_222_223_and_224_256_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_account_221_222_223_and_224_256_duration>), [`long_term_debt_account_221_222_223_and_224_256_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_account_221_222_223_and_224_256_instant>), [`long_term_debt_account_221_222_223_and_224_subtotals_256_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_account_221_222_223_and_224_subtotals_256_duration>), [`long_term_debt_account_221_222_223_and_224_subtotals_256_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_account_221_222_223_and_224_subtotals_256_instant>), [`long_term_debt_account_221_222_223_and_224_totals_256_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_account_221_222_223_and_224_totals_256_duration>), [`long_term_debt_account_221_222_223_and_224_totals_256_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_account_221_222_223_and_224_totals_256_instant>), [`long_term_debt_advances_from_associated_companies_223_256_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_advances_from_associated_companies_223_256_duration>), [`long_term_debt_advances_from_associated_companies_223_256_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_advances_from_associated_companies_223_256_instant>), [`long_term_debt_bonds_221_256_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_bonds_221_256_duration>), [`long_term_debt_bonds_221_256_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_bonds_221_256_instant>), [`long_term_debt_other_long_term_debt_224_256_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_other_long_term_debt_224_256_duration>), [`long_term_debt_other_long_term_debt_224_256_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_other_long_term_debt_224_256_instant>), [`long_term_debt_reacquired_bonds_222_256_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_reacquired_bonds_222_256_duration>), [`long_term_debt_reacquired_bonds_222_256_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/long_term_debt_reacquired_bonds_222_256_instant>)
>
> **Raw DBF tables:** [`f1_long_term_debt`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_long_term_debt>)
>
> **Accounts:** [221](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-221>), [222](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-222>), [223](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-223>), [224](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-224>), [427](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-427>), [430](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-430>)

### Schedule 261: Reconciliation of Reported Net Income with Taxable Income for Federal Income Taxes

Reconciliation of reported net income with taxable income for federal income taxes, following the detail of Schedule M-1 of the tax return: net income for the year, taxable income not reported on books, deductions on the return not charged against book income, income recorded on books not included in the return, and deductions on the return not charged against book income, then the computation of the federal income tax accrual. Requires a reconciliation even with no taxable income, and for consolidated groups shows each member's separate-return basis and tax assigned.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_261_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_261_duration>), [`reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_deductions_on_return_not_charged_against_book_income_261_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_deductions_on_return_not_charged_against_book_income_261_duration>), [`reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_deductions_recorded_on_books_not_deducted_for_return_261_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_deductions_recorded_on_books_not_deducted_for_return_261_duration>), [`reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_income_recorded_on_books_not_included_in_return_261_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_income_recorded_on_books_not_included_in_return_261_duration>), [`reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_show_computation_of_tax_261_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_show_computation_of_tax_261_duration>), [`reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_taxable_income_not_reported_on_books_261_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_taxable_income_not_reported_on_books_261_duration>)
>
> **Raw DBF tables:** [`f1_reconrpt_netinc`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_reconrpt_netinc>)

### Schedule 262: Taxes Accrued, Prepaid and Charged During the Year

Taxes accrued, prepaid, and charged during the year, by kind and type of tax (federal income, state and local income, property, payroll, and others), state, and tax year: balance at beginning of year, taxes charged during the year, taxes paid, adjustments, and balance at end of year as accrued (Account 236) or prepaid (Account 165), plus the distribution of taxes charged to Accounts 408.1, 409.1 and other accounts such as utility plant and other income and deductions. Gasoline and sales taxes charged to the taxed material's account are excluded.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`taxes_accrued_prepaid_and_charged_during_year_262_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/taxes_accrued_prepaid_and_charged_during_year_262_duration>), [`taxes_accrued_prepaid_and_charged_during_year_262_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/taxes_accrued_prepaid_and_charged_during_year_262_instant>), [`taxes_accrued_prepaid_and_charged_during_year_totals_262_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/taxes_accrued_prepaid_and_charged_during_year_totals_262_duration>), [`taxes_accrued_prepaid_and_charged_during_year_totals_262_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/taxes_accrued_prepaid_and_charged_during_year_totals_262_instant>)
>
> **Raw DBF tables:** [`f1_taxacc_ppchrgyr`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_taxacc_ppchrgyr>)
>
> **Accounts:** [165](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-165>), [236](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-236>), [408.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-408-1>), [408.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-408-2>), [409.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-409-1>), [409.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-409-2>), [409.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-409-3>), [439](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-439>)

### Schedule 266: Accumulated Deferred Investment Tax Credits

Accumulated deferred investment tax credits (Account 255) by account subdivision (for example by credit rate of 3, 4, 7, or 10 percent), segregated between utility and nonutility operations: balance at beginning of year, credits deferred for the year, allocations to current year income (with the account and amount), adjustments, balance at end of year, and the average period of allocation to income.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`accumulated_deferred_investment_tax_credits_account_255_266_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_investment_tax_credits_account_255_266_duration>), [`accumulated_deferred_investment_tax_credits_account_255_266_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_investment_tax_credits_account_255_266_instant>), [`accumulated_deferred_investment_tax_credits_account_255_total_266_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_investment_tax_credits_account_255_total_266_duration>), [`accumulated_deferred_investment_tax_credits_account_255_total_266_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_investment_tax_credits_account_255_total_266_instant>)
>
> **Raw DBF tables:** [`f1_accumdfrrdtaxcr`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_accumdfrrdtaxcr>)
>
> **Accounts:** [255](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-255>)

### Schedule 269: Other Deferred Credits

Other deferred credits (Account 253) itemized by description: balance at beginning of year, debits (with the contra account and amount), credits, and balance at end of year. The amortization period is shown for items being amortized, and minor items (5 percent of the account balance or $100,000, whichever is greater) may be grouped.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`other_deferred_credits_account_253_269_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_deferred_credits_account_253_269_duration>), [`other_deferred_credits_account_253_269_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_deferred_credits_account_253_269_instant>), [`other_deferred_credits_account_253_totals_269_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_deferred_credits_account_253_totals_269_duration>), [`other_deferred_credits_account_253_totals_269_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_deferred_credits_account_253_totals_269_instant>)
>
> **Raw DBF tables:** [`f1_othr_dfrrd_cr`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_othr_dfrrd_cr>)
>
> **Accounts:** [253](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-253>)

### Schedule 272: Accumulated Deferred Income Taxes-Accelerated Amortization Property

Accumulated deferred income taxes for accelerated amortization property (Account 281), reported by electric, gas, and other utility function: balance at beginning of year, amounts debited to Account 410.1 and credited to Account 411.1 (utility operating income) and to Accounts 410.2 and 411.2 (other income and deductions), adjustments with the accounts credited and debited, and balance at end of year.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_classified_by_tax_types_272_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_classified_by_tax_types_272_duration>), [`accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_classified_by_tax_types_272_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_classified_by_tax_types_272_instant>), [`accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_classified_by_utility_types_272_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_classified_by_utility_types_272_duration>), [`accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_classified_by_utility_types_272_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_classified_by_utility_types_272_instant>), [`accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_other_272_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_other_272_duration>), [`accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_other_272_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_other_272_instant>), [`accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_other_electric_272_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_other_electric_272_duration>), [`accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_other_electric_272_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_other_electric_272_instant>), [`accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_other_gas_272_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_other_gas_272_duration>), [`accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_other_gas_272_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_accelerated_amortization_property_account_281_other_gas_272_instant>)
>
> **Raw DBF tables:** [`f1_adit_amrt_prop`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_adit_amrt_prop>)
>
> **Accounts:** [281](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-281>), [410.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-410-1>), [410.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-410-2>), [411.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-1>), [411.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-2>)

### Schedule 274: Accumulated Deferred Income Taxes-Other Property

Accumulated deferred income taxes for property not subject to accelerated amortization (Account 282), reported by electric, gas, and other function: balance at beginning of year, amounts debited to Account 410.1 and credited to Account 411.1 (utility operating income) and to Accounts 410.2 and 411.2 (other income and deductions), adjustments, and balance at end of year.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`accumulated_deferred_income_taxes_other_property_account_282_classified_by_business_activities_274_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_property_account_282_classified_by_business_activities_274_duration>), [`accumulated_deferred_income_taxes_other_property_account_282_classified_by_business_activities_274_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_property_account_282_classified_by_business_activities_274_instant>), [`accumulated_deferred_income_taxes_other_property_account_282_classified_by_tax_types_274_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_property_account_282_classified_by_tax_types_274_duration>), [`accumulated_deferred_income_taxes_other_property_account_282_classified_by_tax_types_274_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_property_account_282_classified_by_tax_types_274_instant>), [`accumulated_deferred_income_taxes_other_property_account_282_non_utility_details_274_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_property_account_282_non_utility_details_274_duration>), [`accumulated_deferred_income_taxes_other_property_account_282_non_utility_details_274_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_property_account_282_non_utility_details_274_instant>)
>
> **Raw DBF tables:** [`f1_adit_other_prop`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_adit_other_prop>)
>
> **Accounts:** [282](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-282>), [410.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-410-1>), [410.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-410-2>), [411.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-1>), [411.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-2>)

### Schedule 276: Accumulated Deferred Income Taxes-Other

Accumulated deferred income taxes for items other than property (Account 283), reported by electric, gas, and other function: balance at beginning of year, amounts debited to Account 410.1 and credited to Account 411.1 (utility operating income) and to Accounts 410.2 and 411.2 (other income and deductions), adjustments, and balance at end of year. An explanation of significant items is provided in the space below the schedule.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`accumulated_deferred_income_taxes_other_account_283_classified_by_business_activities_276_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_account_283_classified_by_business_activities_276_duration>), [`accumulated_deferred_income_taxes_other_account_283_classified_by_business_activities_276_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_account_283_classified_by_business_activities_276_instant>), [`accumulated_deferred_income_taxes_other_account_283_classified_by_business_activities_total_276_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_account_283_classified_by_business_activities_total_276_duration>), [`accumulated_deferred_income_taxes_other_account_283_classified_by_business_activities_total_276_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_account_283_classified_by_business_activities_total_276_instant>), [`accumulated_deferred_income_taxes_other_account_283_classified_by_tax_types_276_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_account_283_classified_by_tax_types_276_duration>), [`accumulated_deferred_income_taxes_other_account_283_classified_by_tax_types_276_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_account_283_classified_by_tax_types_276_instant>), [`accumulated_deferred_income_taxes_other_account_283_classified_by_tax_types_notes_276_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_account_283_classified_by_tax_types_notes_276_duration>), [`accumulated_deferred_income_taxes_other_account_283_electric_276_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_account_283_electric_276_duration>), [`accumulated_deferred_income_taxes_other_account_283_electric_276_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_account_283_electric_276_instant>), [`accumulated_deferred_income_taxes_other_account_283_gas_276_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_account_283_gas_276_duration>), [`accumulated_deferred_income_taxes_other_account_283_gas_276_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/accumulated_deferred_income_taxes_other_account_283_gas_276_instant>)
>
> **Raw DBF tables:** [`f1_adit_other`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_adit_other>)
>
> **Accounts:** [283](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-283>), [410.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-410-1>), [410.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-410-2>), [411.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-1>), [411.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-2>)

### Schedule 278: Other Regulatory Liabilities

Other regulatory liabilities (Account 254), listed by description and purpose, including the rate order docket number where applicable: balance at beginning of period, debits (with the account credited and amount), credits, and balance at end of period. Minor items (under 5 percent of the account balance or $100,000, whichever is less) may be grouped, and the amortization period is shown for liabilities being amortized.

**PUDL tables:** [`core_ferc1__yearly_other_regulatory_liabilities_sched278`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-other-regulatory-liabilities-sched278>), [`out_ferc1__yearly_other_regulatory_liabilities_sched278`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-other-regulatory-liabilities-sched278>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`other_regulatory_liabilities_account_254_278_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_regulatory_liabilities_account_254_278_duration>), [`other_regulatory_liabilities_account_254_278_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_regulatory_liabilities_account_254_278_instant>), [`other_regulatory_liabilities_account_254_totals_278_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_regulatory_liabilities_account_254_totals_278_duration>), [`other_regulatory_liabilities_account_254_totals_278_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/other_regulatory_liabilities_account_254_totals_278_instant>)
>
> **Raw DBF tables:** [`f1_othr_reg_liab`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_othr_reg_liab>)
>
> **Accounts:** [254](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-254>)

### Schedule 300: Electric Operating Revenues

Electric operating revenues by prescribed revenue account (Accounts 440-457: residential, commercial and industrial, public street and highway lighting, other sales to public authorities, sales to railroads, interdepartmental sales, sales for resale (447), forfeited discounts, miscellaneous service revenues, rent from electric property, interdepartmental rents, other electric revenues, and transmission revenues in Accounts 456, 456.1 and 457.1), with current and previous year revenue, megawatt-hours sold, and average number of customers per month. Customers are counted on a meter basis, and unbilled revenues are included in the annual report.

**PUDL tables:** [`core_ferc1__yearly_operating_revenues_sched300`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-operating-revenues-sched300>), [`out_ferc1__yearly_operating_revenues_sched300`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-operating-revenues-sched300>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_detailed_income_statements`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-income-statements>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`electric_operating_revenues_300_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_operating_revenues_300_duration>), [`electric_operating_revenues_other_300_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_operating_revenues_other_300_duration>), [`electric_operating_revenues_unbilled_revenues_300_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_operating_revenues_unbilled_revenues_300_duration>)
>
> **Raw DBF tables:** [`f1_elc_oper_rev_nb`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_elc_oper_rev_nb>), [`f1_elctrc_oper_rev`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_elctrc_oper_rev>)
>
> **Accounts:** [400](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-400>), [440](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-440>), [442](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-442>), [444](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-444>), [445](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-445>), [446](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-446>), [447](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-447>), [448](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-448>), [449.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-449-1>), [450](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-450>), [451](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-451>), [453](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-453>), [454](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-454>), [455](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-455>), [456](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-456>), [456.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-456-1>), [457.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-457-1>), [457.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-457-2>)

### Schedule 302: Regional Transmission Service Revenues (Account 457.1)

Regional transmission service revenues (Account 457.1): revenue collected for each service performed under a Commission-approved tariff (for example control area administration or market administration), with balances reported by quarter and for the year. All separately billed amounts are detailed.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`regional_transmission_service_revenues_account_457_1_302_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/regional_transmission_service_revenues_account_457_1_302_duration>), [`regional_transmission_service_revenues_account_457_1_totals_302_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/regional_transmission_service_revenues_account_457_1_totals_302_duration>)
>
> **Raw DBF tables:** [`f1_rg_trn_srv_rev`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_rg_trn_srv_rev>)
>
> **Accounts:** [457.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-457-1>)

### Schedule 304: Sales of Electricity by Rate Schedules

Sales of electricity by rate schedule, excluding sales for resale (which are on Schedule 310): for each rate schedule in effect during the year, grouped under the prescribed operating revenue account from Schedule 300, the megawatt-hours sold, revenue, average number of customers, kilowatt-hours of sales per customer, and revenue per kilowatt-hour. Includes billed and unbilled totals for all accounts.

**PUDL tables:** [`core_ferc1__yearly_sales_by_rate_schedules_sched304`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-sales-by-rate-schedules-sched304>), [`out_ferc1__yearly_sales_by_rate_schedules_sched304`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-sales-by-rate-schedules-sched304>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`sales_of_electricity_by_rate_schedules_account_440_residential_304_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_of_electricity_by_rate_schedules_account_440_residential_304_duration>), [`sales_of_electricity_by_rate_schedules_account_442_commercial_304_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_of_electricity_by_rate_schedules_account_442_commercial_304_duration>), [`sales_of_electricity_by_rate_schedules_account_442_industrial_304_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_of_electricity_by_rate_schedules_account_442_industrial_304_duration>), [`sales_of_electricity_by_rate_schedules_account_442_total_commercial_and_industrial_304_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_of_electricity_by_rate_schedules_account_442_total_commercial_and_industrial_304_duration>), [`sales_of_electricity_by_rate_schedules_account_444_public_street_and_highway_lighting_304_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_of_electricity_by_rate_schedules_account_444_public_street_and_highway_lighting_304_duration>), [`sales_of_electricity_by_rate_schedules_account_445_other_sales_to_public_authorities_304_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_of_electricity_by_rate_schedules_account_445_other_sales_to_public_authorities_304_duration>), [`sales_of_electricity_by_rate_schedules_account_446_sales_to_railroads_and_railways_304_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_of_electricity_by_rate_schedules_account_446_sales_to_railroads_and_railways_304_duration>), [`sales_of_electricity_by_rate_schedules_account_448_interdepartmental_sales_304_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_of_electricity_by_rate_schedules_account_448_interdepartmental_sales_304_duration>), [`sales_of_electricity_by_rate_schedules_account_449_1_provision_for_rate_refunds_304_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_of_electricity_by_rate_schedules_account_449_1_provision_for_rate_refunds_304_duration>), [`sales_of_electricity_by_rate_schedules_account_totals_304_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_of_electricity_by_rate_schedules_account_totals_304_duration>), [`sales_of_electricity_by_rate_schedules_historical_data_304_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_of_electricity_by_rate_schedules_historical_data_304_duration>), [`sales_of_electricity_by_rate_schedules_historical_data_totals_304_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_of_electricity_by_rate_schedules_historical_data_totals_304_duration>)
>
> **Raw DBF tables:** [`f1_sales_by_sched`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_sales_by_sched>)

### Schedule 310: Sales for Resale

Sales for resale (Account 447) on a settlement basis: all sales to purchasers other than ultimate consumers, excluding exchanges (which go on Schedule 326). For each purchaser: name and affiliation, statistical classification code (for example RQ requirements service, and other firm and non-firm codes), FERC rate schedule or tariff number, average monthly billing, non-coincident and coincident peak demand in megawatts, megawatt-hours sold, and demand, energy, other, and total charges in dollars.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`sales_for_resale_account_447_310_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_for_resale_account_447_310_duration>), [`sales_for_resale_account_447_total_310_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/sales_for_resale_account_447_total_310_duration>)
>
> **Raw DBF tables:** [`f1_sale_for_resale`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_sale_for_resale>)
>
> **Accounts:** [447](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-447>)

### Schedule 320: Electric Operation and Maintenance Expenses

Electric operation and maintenance expenses for the current and previous year by prescribed expense account (Accounts 500-935): power production (steam, nuclear, hydraulic, solar, wind, other renewable and other power generation, other power supply expenses), transmission, regional market, energy storage, distribution, customer accounts, customer service and information, sales, and administrative and general, each split into operation and maintenance. Includes purchased power (555), transmission by others (565), and totals for each group. Solar, wind, other renewable and energy storage expenses have their own accounts (558-559 and 577-578) from report year 2025.

**PUDL tables:** [`core_ferc1__yearly_operating_expenses_sched320`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-operating-expenses-sched320>), [`out_ferc1__yearly_operating_expenses_sched320`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-operating-expenses-sched320>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_detailed_income_statements`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-income-statements>), [`out_ferc1__yearly_rate_base`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-rate-base>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`electric_operations_and_maintenance_expenses_320_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_operations_and_maintenance_expenses_320_duration>)
>
> **Raw DBF tables:** [`f1_elc_op_mnt_expn`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_elc_op_mnt_expn>)
>
> **Accounts:** [500](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-500>), [501](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-501>), [502](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-502>), [503](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-503>), [504](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-504>), [505](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-505>), [506](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-506>), [507](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-507>), [509](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-509>), [510](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-510>), [511](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-511>), [512](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-512>), [513](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-513>), [513.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-513-1>), [513.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-513-2>), [513.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-513-3>), [514](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-514>), [517](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-517>), [518](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-518>), [519](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-519>), [520](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-520>), [521](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-521>), [522](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-522>), [523](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-523>), [524](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-524>), [525](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-525>), [528](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-528>), [529](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-529>), [530](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-530>), [531](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-531>), [531.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-531-1>), [531.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-531-2>), [531.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-531-3>), [532](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-532>), [535](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-535>), [536](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-536>), [537](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-537>), [538](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-538>), [539](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-539>), [540](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-540>), [541](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-541>), [542](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-542>), [543](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-543>), [544](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-544>), [544.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-544-1>), [544.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-544-2>), [544.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-544-3>), [545](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-545>), [546](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-546>), [547](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-547>), [548](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-548>), [548.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-548-1>), [549](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-549>), [550](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-550>), [551](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-551>), [552](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-552>), [553](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-553>), [553.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-553-1>), [553.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-553-2>), [553.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-553-3>), [554](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-554>), [555](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555>), [555.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555-1>), [555.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555-2>), [555.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555-3>), [556](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-556>), [557](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-557>), [558.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-1>), [558.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-2>), [558.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-4>), [558.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-6>), [558.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-7>), [558.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-8>), [558.9](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-9>), [558.10](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-10>), [558.11](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-11>), [558.13](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-13>), [558.14](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-14>), [558.16](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-16>), [558.18](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-18>), [558.19](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-19>), [558.20](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-20>), [558.21](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-21>), [558.22](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-22>), [558.23](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-23>), [559.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-1>), [559.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-2>), [559.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-3>), [559.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-4>), [559.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-6>), [559.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-7>), [559.9](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-9>), [559.10](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-10>), [559.12](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-12>), [559.13](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-13>), [559.14](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-14>), [559.15](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-15>), [560](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-560>), [561](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561>), [561.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-1>), [561.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-2>), [561.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-3>), [561.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-4>), [561.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-5>), [561.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-6>), [561.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-7>), [561.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-8>), [562](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-562>), [562.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-562-1>), [563](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-563>), [564](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-564>), [565](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-565>), [566](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-566>), [567](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-567>), [568](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-568>), [569](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569>), [569.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569-1>), [569.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569-2>), [569.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569-3>), [569.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569-4>), [570](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-570>), [570.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-570-1>), [571](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-571>), [572](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-572>), [573](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-573>), [575.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-1>), [575.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-2>), [575.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-3>), [575.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-4>), [575.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-5>), [575.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-6>), [575.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-7>), [575.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-8>), [576.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576-1>), [576.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576-2>), [576.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576-3>), [576.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576-4>), [576.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576-5>), [577.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577-1>), [577.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577-2>), [577.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577-3>), [577.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577-4>), [578.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-1>), [578.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-2>), [578.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-3>), [578.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-4>), [578.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-5>), [578.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-6>), [580](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-580>), [581](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-581>), [582](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-582>), [583](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-583>), [584](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-584>), [584.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-584-1>), [585](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-585>), [586](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-586>), [587](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-587>), [588](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-588>), [589](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-589>), [590](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-590>), [591](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-591>), [592](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592>), [592.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592-2>), [592.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592-3>), [592.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592-4>), [593](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-593>), [594](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-594>), [595](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-595>), [596](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-596>), [597](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-597>), [598](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-598>), [901](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-901>), [902](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-902>), [903](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-903>), [904](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-904>), [905](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-905>), [907](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-907>), [908](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-908>), [909](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-909>), [910](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-910>), [911](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-911>), [912](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-912>), [913](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-913>), [916](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-916>), [920](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-920>), [921](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-921>), [922](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-922>), [923](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-923>), [924](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-924>), [925](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-925>), [926](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-926>), [927](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-927>), [928](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-928>), [929](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-929>), [930.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-930-1>), [930.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-930-2>), [931](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-931>), [935](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-935>), [935.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-935-1>), [935.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-935-2>), [935.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-935-3>)

### Schedule 323: Number of Electric Department Employees (dropped after 2001)

Number of electric department employees for a payroll period: the payroll period's end date, the number of regular full-time employees, the number of part-time and temporary employees, and the total. Printed at the end of the electric operation and maintenance expenses.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_nbr_elc_deptemp`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_nbr_elc_deptemp>)

### Schedule 324: Electric Production, Other Power Supply, Transmission and Distribution Expenses

Year to date electric operation and maintenance expenses for power production (Accounts 500-554 and 558-559), other power supply (555-557), transmission (560-574), regional market (575-576), energy storage (577-578) and distribution (580-598). Production, energy storage and distribution expenses are totals for groups of accounts, while other power supply, transmission and regional market expenses are reported by account. Solar, wind, other renewable and energy storage expenses were added in 2025. Reported each quarter on FERC Form 3-Q rather than in the annual Form 1. In the raw data it appears only in the DBF-derived database (2004-2020); there is no XBRL table for it.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_324_elc_expns`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_324_elc_expns>)
>
> **Accounts:** [500](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-500>), [501](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-501>), [502](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-502>), [503](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-503>), [504](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-504>), [505](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-505>), [506](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-506>), [507](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-507>), [508](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-508>), [509](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-509>), [510](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-510>), [511](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-511>), [512](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-512>), [513](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-513>), [513.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-513-1>), [513.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-513-2>), [513.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-513-3>), [514](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-514>), [515](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-515>), [517](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-517>), [518](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-518>), [519](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-519>), [520](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-520>), [521](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-521>), [522](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-522>), [523](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-523>), [524](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-524>), [525](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-525>), [528](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-528>), [529](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-529>), [530](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-530>), [531](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-531>), [531.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-531-1>), [531.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-531-2>), [531.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-531-3>), [532](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-532>), [535](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-535>), [536](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-536>), [537](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-537>), [538](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-538>), [539](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-539>), [540](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-540>), [540.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-540-1>), [541](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-541>), [542](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-542>), [543](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-543>), [544](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-544>), [544.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-544-1>), [544.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-544-2>), [544.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-544-3>), [545](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-545>), [545.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-545-1>), [546](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-546>), [547](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-547>), [548](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-548>), [548.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-548-1>), [549](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-549>), [550](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-550>), [550.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-550-1>), [551](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-551>), [552](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-552>), [553](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-553>), [553.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-553-1>), [553.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-553-2>), [553.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-553-3>), [554](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-554>), [554.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-554-1>), [555](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555>), [555.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555-1>), [555.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555-2>), [555.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555-3>), [556](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-556>), [557](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-557>), [558.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-1>), [558.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-2>), [558.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-3>), [558.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-4>), [558.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-5>), [558.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-6>), [558.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-7>), [558.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-8>), [558.9](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-9>), [558.10](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-10>), [558.11](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-11>), [558.12](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-12>), [558.13](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-13>), [558.14](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-14>), [558.15](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-15>), [558.16](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-16>), [558.17](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-17>), [558.18](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-18>), [558.19](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-19>), [558.20](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-20>), [558.21](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-21>), [558.22](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-22>), [558.23](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-23>), [558.24](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558-24>), [559.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-1>), [559.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-2>), [559.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-3>), [559.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-4>), [559.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-5>), [559.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-6>), [559.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-7>), [559.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-8>), [559.9](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-9>), [559.10](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-10>), [559.11](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-11>), [559.12](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-12>), [559.13](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-13>), [559.14](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-14>), [559.15](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-15>), [559.16](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559-16>), [560](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-560>), [561](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561>), [561.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-1>), [561.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-2>), [561.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-3>), [561.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-4>), [561.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-5>), [561.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-6>), [561.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-7>), [561.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561-8>), [562](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-562>), [562.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-562-1>), [563](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-563>), [564](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-564>), [565](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-565>), [566](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-566>), [567](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-567>), [567.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-567-1>), [568](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-568>), [569](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569>), [569.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569-1>), [569.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569-2>), [569.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569-3>), [569.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569-4>), [570](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-570>), [570.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-570-1>), [571](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-571>), [572](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-572>), [573](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-573>), [574](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-574>), [575.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-1>), [575.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-2>), [575.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-3>), [575.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-4>), [575.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-5>), [575.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-6>), [575.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575-7>), [576.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576-1>), [576.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576-2>), [576.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576-3>), [576.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576-4>), [576.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576-5>), [577.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577-1>), [577.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577-2>), [577.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577-3>), [577.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577-4>), [577.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577-5>), [578.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-1>), [578.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-2>), [578.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-3>), [578.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-4>), [578.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-5>), [578.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-6>), [578.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578-7>), [580](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-580>), [581](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-581>), [581.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-581-1>), [582](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-582>), [583](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-583>), [584](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-584>), [584.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-584-1>), [585](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-585>), [586](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-586>), [587](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-587>), [588](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-588>), [589](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-589>), [590](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-590>), [591](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-591>), [592](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592>), [592.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592-1>), [592.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592-2>), [592.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592-3>), [592.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592-4>), [593](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-593>), [594](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-594>), [594.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-594-1>), [595](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-595>), [596](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-596>), [597](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-597>), [598](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-598>)

### Schedule 325: Electric Customer Accounts, Service, Sales, Administrative and General Expenses

Year to date electric expenses for customer accounts (Accounts 901-905), customer service and information (907-910) and sales (911-917), each as a single total, and for administrative and general operation and maintenance (920-935) by account. Reported each quarter on FERC Form 3-Q rather than in the annual Form 1. In the raw data it appears only in the DBF-derived database (2004-2020); there is no XBRL table for it.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_325_elc_cust`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_325_elc_cust>)
>
> **Accounts:** [901](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-901>), [902](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-902>), [903](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-903>), [904](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-904>), [905](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-905>), [907](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-907>), [908](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-908>), [909](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-909>), [910](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-910>), [911](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-911>), [912](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-912>), [913](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-913>), [916](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-916>), [917](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-917>), [920](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-920>), [921](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-921>), [922](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-922>), [923](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-923>), [924](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-924>), [925](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-925>), [926](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-926>), [927](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-927>), [928](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-928>), [929](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-929>), [930.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-930-1>), [930.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-930-2>), [931](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-931>), [935](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-935>), [935.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-935-1>), [935.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-935-2>), [935.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-935-3>)

### Schedule 326: Purchased Power

Purchased power (Account 555): all power purchases during the year plus exchanges of electricity and settlements of imbalanced exchanges. For each seller or exchange party: name and affiliation, statistical classification code (for example RQ requirements service, and long-term, intermediate-term and short-term firm and non-firm codes), FERC rate schedule or tariff number, average monthly billing, non-coincident peak and coincident peak demand in megawatts, megawatt-hours purchased and received/delivered for exchanges, and demand, energy, other, and total settlement charges in dollars.

**PUDL tables:** [`core_ferc1__codes_power_purchase_types`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-codes-power-purchase-types>), [`core_ferc1__yearly_purchased_power_and_exchanges_sched326`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-purchased-power-and-exchanges-sched326>), [`out_ferc1__yearly_purchased_power_and_exchanges_sched326`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-purchased-power-and-exchanges-sched326>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`purchased_power_326_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/purchased_power_326_duration>), [`purchased_power_totals_326_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/purchased_power_totals_326_duration>)
>
> **Raw DBF tables:** [`f1_purchased_pwr`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_purchased_pwr>)
>
> **Accounts:** [555](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555>)

### Schedule 328: Transmission of Electricity for Others

Transmission of electricity for others (Account 456.1), including wheeling, provided to other utilities, cooperatives, public authorities, qualifying facilities, non-traditional suppliers, and ultimate customers: the company that paid for the service, where the energy was received from and delivered to, statistical classification of the service, FERC rate schedule or tariff, megawatt-hours received and delivered, demand figures, and revenue by type (transmission, energy, other, total).

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`transmission_of_electricity_for_others_328_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transmission_of_electricity_for_others_328_duration>), [`transmission_of_electricity_for_others_totals_328_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transmission_of_electricity_for_others_totals_328_duration>)
>
> **Raw DBF tables:** [`f1_xmssn_elc_fothr`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_xmssn_elc_fothr>)
>
> **Accounts:** [456.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-456-1>)

### Schedule 331: Transmission of Electricity by ISO/RTOs

Transmission of electricity by ISO/RTOs: the transmission owner receiving revenue from the ISO/RTO, a statistical classification code (firm network, point-to-point, non-firm, other and out-of-period adjustment codes), the FERC rate schedule or tariff number, and total revenue by rate schedule and in total.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`transmission_of_electricity_by_iso_rtos_331_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transmission_of_electricity_by_iso_rtos_331_duration>), [`transmission_of_electricity_by_iso_rtos_totals_331_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transmission_of_electricity_by_iso_rtos_totals_331_duration>)
>
> **Raw DBF tables:** [`f1_331_transiso`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_331_transiso>)

### Schedule 332: Transmission of Electricity by Others

Transmission of electricity by others (Account 565), including wheeling provided by other utilities, cooperatives, municipalities, public authorities, and qualifying facilities: provider name and affiliation, statistical classification code, megawatt-hours received and delivered, and demand, transmission, energy, other, and total charges in dollars.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`transmission_of_electricity_by_others_332_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transmission_of_electricity_by_others_332_duration>), [`transmission_of_electricity_by_others_totals_332_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transmission_of_electricity_by_others_totals_332_duration>)
>
> **Raw DBF tables:** [`f1_xmssn_elc_bothr`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_xmssn_elc_bothr>)
>
> **Accounts:** [565](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-565>)

### Schedule 335: Miscellaneous General Expenses-Electric

Miscellaneous general expenses (Account 930.2) for the electric function, itemized: industry association dues, nuclear power research expenses, other experimental and general research expenses, publication and distribution of information to stockholders and expenses of servicing outstanding securities, and other miscellaneous general expenses. Other expenses of $5,000 or more show their purpose, recipient, and amount; smaller items are grouped. Total ties to Account 930.2.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`miscellaneous_general_expenses_335_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/miscellaneous_general_expenses_335_duration>), [`miscellaneous_general_expenses_totals_335_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/miscellaneous_general_expenses_totals_335_duration>)
>
> **Raw DBF tables:** [`f1_miscgen_expnelc`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_miscgen_expnelc>)
>
> **Accounts:** [930.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-930-2>)

### Schedule 336: Depreciation and Amortization of Electric Plant (Account 403, 404, 405)

Depreciation and amortization of electric plant (Accounts 403, 403.1, 404 and 405). Section A gives the year's depreciation expense (403), depreciation expense for asset retirement costs (403.1), amortization of limited-term electric plant (404), amortization of other electric plant (405) and their total by functional classification of plant. Section B reports the rates and basis used for amortization charges under Accounts 404 and 405. Section C reports depreciable plant base, estimated service life, net salvage, applied depreciation rate, mortality curve type, and average remaining life by plant account, given in full every fifth year and with only changes in intervening years.

**PUDL tables:** [`core_ferc1__yearly_depreciation_factors_sched336`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-factors-sched336>), [`core_ferc1__yearly_depreciation_summary_sched336`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-summary-sched336>), [`out_ferc1__yearly_depreciation_factors_sched336`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-depreciation-factors-sched336>), [`out_ferc1__yearly_depreciation_summary_sched336`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-depreciation-summary-sched336>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_detailed_income_statements`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-income-statements>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`basis_for_amortization_changes_section_b_336_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/basis_for_amortization_changes_section_b_336_duration>), [`factors_used_in_estimating_depreciation_charges_section_c_336_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/factors_used_in_estimating_depreciation_charges_section_c_336_duration>), [`summary_of_depreciation_and_amortization_charges_section_a_336_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/summary_of_depreciation_and_amortization_charges_section_a_336_duration>)
>
> **Raw DBF tables:** [`f1_acb_epda`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_acb_epda>), [`f1_dacs_epda`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_dacs_epda>), [`f1_edcfu_epda`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_edcfu_epda>)
>
> **Accounts:** [403](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-403>), [403.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-403-1>), [404](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-404>), [405](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-405>)

### Schedule 338: Depreciation, Depletion and Amortization of Electric Plant Except Amortization of Acquisition Adjustments

Year to date depreciation and amortization of electric plant, except amortization of acquisition adjustments, by plant function. Separate columns report depreciation expense (Account 403), depreciation expense for asset retirement costs (403.1), amortization of limited-term electric plant (404) and amortization of other electric plant (405). Reported each quarter on FERC Form 3-Q rather than in the annual Form 1. In the raw data it appears only in the DBF-derived database (2004-2020); there is no XBRL table for it.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_338_dep_depl`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_338_dep_depl>)
>
> **Accounts:** [403](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-403>), [403.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-403-1>), [404](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-404>), [405](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-405>)

### Schedule 340: Particulars Concerning Certain Income Deductions and Interest Charges Accounts (dropped after 2001)

Items making up certain income deductions and interest charges: miscellaneous amortization (Account 425), miscellaneous income deductions (Accounts 426.1 to 426.5), interest on debt to associated companies (430) and other interest expense (431), with the amount of each item. The account is often given only in the item's text.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_pccidica`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_pccidica>)
>
> **Accounts:** [425](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-425>), [426.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426-1>), [426.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426-2>), [426.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426-3>), [426.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426-4>), [426.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426-5>), [430](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-430>), [431](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-431>)

### Schedule 350: Regulatory Commission Expenses

Regulatory commission expenses incurred during the year or in prior years that are being amortized, for formal cases before a regulatory body: description (commission or body, docket or case number, and case description), expenses assessed by the commission and expenses of the utility, deferred and amortized amounts (with the period of amortization and the account charged), amounts charged currently to income, plant, and other accounts, and the deferred balance in Account 182.3 at beginning and end of year. Minor items (under $25,000) may be grouped.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`regulatory_commission_expenses_350_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/regulatory_commission_expenses_350_duration>), [`regulatory_commission_expenses_350_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/regulatory_commission_expenses_350_instant>), [`regulatory_commission_expenses_total_350_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/regulatory_commission_expenses_total_350_duration>), [`regulatory_commission_expenses_total_350_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/regulatory_commission_expenses_total_350_instant>)
>
> **Raw DBF tables:** [`f1_reg_comm_expn`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_reg_comm_expn>)
>
> **Accounts:** [182.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-182-3>)

### Schedule 352: Research, Development and Demonstration Activities

Research, development, and demonstration (R, D and D) activities: costs incurred and accounts charged for technological research projects initiated, continued, or concluded during the year, classified by area (for example hydroelectric, fossil-fuel steam, nuclear, transmission, distribution, environmental, and other), with a description, costs incurred internally and externally, the account charged (including Accounts 107 and 188), the amounts, and support given to others for jointly sponsored projects. The respondent's cost and the cost chargeable to others are shown separately.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`research_development_and_demonstration_activities_352_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/research_development_and_demonstration_activities_352_duration>), [`research_development_and_demonstration_activities_352_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/research_development_and_demonstration_activities_352_instant>)
>
> **Raw DBF tables:** [`f1_r_d_demo_actvty`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_r_d_demo_actvty>)
>
> **Accounts:** [107](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-107>), [188](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-188>)

### Schedule 354: Distribution of Salaries and Wages

Distribution of total salaries and wages for the year between operation and maintenance of the electric, gas, and other utility departments (production, transmission, regional market, distribution, energy storage from report year 2025, customer accounts, customer service, sales, administrative and general), construction, plant removals, and other accounts. Columns give direct payroll distribution, the allocation of payroll originally charged to clearing accounts, and the total; an approximation method is permitted for the clearing-account allocation.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`distribution_of_salaries_and_wages_354_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/distribution_of_salaries_and_wages_354_duration>), [`distribution_of_salaries_and_wages_other_accounts_354_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/distribution_of_salaries_and_wages_other_accounts_354_duration>)
>
> **Raw DBF tables:** [`f1_slry_wg_dstrbtn`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_slry_wg_dstrbtn>)

### Schedule 356: Common Utility Plant and Expenses

Common utility plant and expenses: a description of property carried as common utility plant (Electric Plant Instruction 13), its book cost at year end by account, the allocation of cost to the utility departments that use it with the basis and factors of allocation, the accumulated provisions for depreciation and amortization and their allocation, and the year's common-plant expenses (including depreciation and amortization) and their allocation.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`common_utility_plant_and_expenses_356_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/common_utility_plant_and_expenses_356_duration>)
>
> **Raw DBF tables:** [`f1_cmmn_utlty_p_e`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_cmmn_utlty_p_e>)

### Schedule 397: Amounts included in ISO/RTO Settlement Statements

Amounts included in ISO/RTO settlement statements that were recorded in Account 555 (Purchased Power, including 555.1) and Account 447 (Sales for Resale). Transactions are netted hourly for each ISO/RTO energy market, so net megawatt-hours decide whether the respondent was a net seller or net purchaser in each hour. Lines cover energy, net purchases, net sales, transmission rights, ancillary services, and other items, with balances at the end of each of the first three quarters and at year end.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`amounts_included_in_iso_rto_settlement_statements_397_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/amounts_included_in_iso_rto_settlement_statements_397_duration>), [`amounts_included_in_iso_rto_settlement_statements_other_397_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/amounts_included_in_iso_rto_settlement_statements_other_397_duration>)
>
> **Raw DBF tables:** [`f1_397_isorto_stl`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_397_isorto_stl>)
>
> **Accounts:** [447](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-447>), [555](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555>), [555.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555-1>)

### Schedule 398: Purchase and Sale of Ancillary Services

Purchases and sales of ancillary services as defined in Order No. 888 and the respondent's Open Access Transmission Tariff: scheduling, system control and dispatch; reactive supply and voltage control; regulation and frequency response; energy imbalance; spinning and supplemental operating reserves; and other services. For purchases and sales separately, reports the number of units, the unit of measure, and dollars.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`purchases_and_sales_of_ancillary_services_398_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/purchases_and_sales_of_ancillary_services_398_duration>)
>
> **Raw DBF tables:** [`f1_398_ancl_ps`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_398_ancl_ps>)

### Schedule 399: Monthly Peak Loads and Energy Output

Total energy output in megawatt hours, non-requirements sales for resale and their associated losses, and the peak load in megawatts with its day and hour, for each month and each power system that is not physically integrated with the respondent's others. Reported each quarter on FERC Form 3-Q rather than in the annual Form 1. In the raw data it appears only in the DBF-derived database (2004-2020); there is no XBRL table for it.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_399_mth_peak`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_399_mth_peak>)

### Schedule 400: Monthly Transmission System Peak Load

Monthly peak load on the respondent's transmission system (one block per non-integrated system): total monthly peak megawatts, day and hour of the peak, and the monthly maximum megawatt load by statistical service classification (firm network service for self, firm network service for others, long-term firm point-to-point reservations, other long-term firm service, short-term firm point-to-point reservations, and other service).

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`monthly_transmission_system_peak_load_400_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/monthly_transmission_system_peak_load_400_duration>)
>
> **Raw DBF tables:** [`f1_400_sys_peak`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_400_sys_peak>)

### Schedule 400a: Monthly ISO/RTO Transmission System Peak Load

Monthly peak load on the transmission system of a respondent in an ISO/RTO: total monthly peak megawatts, day and hour of the peak, imports into and exports from the ISO/RTO, through and out service, network service usage, point-to-point service usage, and total usage (the sum of network and point-to-point usage). One block is reported for each non-integrated system, with quarterly totals.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`monthly_iso_rto_transmission_system_peak_load_400a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/monthly_iso_rto_transmission_system_peak_load_400a_duration>)
>
> **Raw DBF tables:** [`f1_400a_iso_peak`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_400a_iso_peak>)

### Schedule 401a: Electric Energy Account

Electric energy account in megawatt-hours for the year. Sources of energy: generation excluding station use (steam, nuclear, hydro, pumped storage, other, and from report year 2025 solar, wind and other renewable), purchases, power exchanges received and delivered, and net transmission for others (wheeling) and by others. Disposition of energy: sales to ultimate consumers (including interdepartmental sales), requirements and non-requirements sales for resale, energy furnished without charge, energy used by the company, total energy losses, and total energy stored.

**PUDL tables:** [`core_ferc1__yearly_energy_dispositions_sched401`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-energy-dispositions-sched401>), [`core_ferc1__yearly_energy_sources_sched401`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-energy-sources-sched401>), [`out_ferc1__yearly_energy_dispositions_sched401`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-energy-dispositions-sched401>), [`out_ferc1__yearly_energy_sources_sched401`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-energy-sources-sched401>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`electric_energy_account_401a_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/electric_energy_account_401a_duration>)
>
> **Raw DBF tables:** [`f1_elctrc_erg_acct`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_elctrc_erg_acct>)

### Schedule 401b: Monthly Peaks and Output

Monthly peaks and output: for each month, the system's total energy output in megawatt-hours, non-requirements sales for resale with associated losses, the monthly maximum megawatt load (60-minute integration), and the day and hour of that peak. One block is reported for each non-integrated system.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`monthly_peaks_and_output_401b_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/monthly_peaks_and_output_401b_duration>)
>
> **Raw DBF tables:** [`f1_mthly_peak_otpt`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_mthly_peak_otpt>)

### Schedule 402: Steam Electric Generating Plant Statistics

Statistics for large steam electric generating plants in service (steam of 25,000 kW or more installed capacity, plus gas turbine and internal combustion plants of 10,000 kW or more and nuclear plants), one column per plant: kind and type of construction, year built, installed and net capability, net peak demand, plant hours connected to load, average number of employees, net generation, cost of plant by land, structures, and equipment accounts (including Accounts 501, 547, 549, 553 and 554 fuel and expense lines), cost per kilowatt of installed capacity, production expenses (operation, maintenance, fuel), fuel burned by type (coal, oil, gas, nuclear) with quantity, average cost per unit and per million Btu, and generation per kilowatt-hour.

**PUDL tables:** [`core_ferc1__yearly_steam_plants_fuel_sched402`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-steam-plants-fuel-sched402>), [`core_ferc1__yearly_steam_plants_sched402`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-steam-plants-sched402>), [`out_ferc1__yearly_steam_plants_fuel_by_plant_sched402`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-steam-plants-fuel-by-plant-sched402>), [`out_ferc1__yearly_steam_plants_fuel_sched402`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-steam-plants-fuel-sched402>), [`out_ferc1__yearly_steam_plants_sched402`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-steam-plants-sched402>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_all_plants`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-all-plants>), [`out_pudl__yearly_assn_eia_ferc1_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-pudl-yearly-assn-eia-ferc1-plant-parts>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`steam_electric_generating_plant_statistics_large_plants_402_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/steam_electric_generating_plant_statistics_large_plants_402_duration>), [`steam_electric_generating_plant_statistics_large_plants_402_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/steam_electric_generating_plant_statistics_large_plants_402_instant>), [`steam_electric_generating_plant_statistics_large_plants_fuel_statistics_402_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/steam_electric_generating_plant_statistics_large_plants_fuel_statistics_402_duration>)
>
> **Raw DBF tables:** [`f1_fuel`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_fuel>), [`f1_steam`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_steam>)
>
> **Accounts:** [501](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-501>), [547](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-547>), [549](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-549>), [553](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-553>), [554](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-554>)

### Schedule 404: Renewable Generating Plant Statistics

Statistics for large renewable generating plants (solar, wind, and similar), one entry per plant: plant name, kind of plant and type of construction, year originally constructed and year last unit installed, installed capacity, net peak demand, hours connected to load, net continuous plant capability, net generation excluding plant use, cost of plant by category (land, structures, solar panels, wind turbines and generators, collector system, step-up transformers, inverters, other equipment, computer hardware and software, communication equipment, asset retirement costs), cost per kilowatt of installed capacity, and production expenses for operation and maintenance. Reported only in XBRL filings.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`renewable_generating_plant_statistics_large_plants_404_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/renewable_generating_plant_statistics_large_plants_404_duration>), [`renewable_generating_plant_statistics_large_plants_404_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/renewable_generating_plant_statistics_large_plants_404_instant>)

### Schedule 406: Hydroelectric Generating Plant Statistics

Statistics for large hydroelectric generating plants (10,000 kW or more installed capacity), one column per plant: FERC licensed project number, kind of plant (run-of-river or storage), type of construction, year built, installed capacity, net peak demand, plant hours connected to load, net plant capability under most favorable and most adverse operating conditions, average employees, net generation, cost of plant (land and land rights, structures and improvements, reservoirs, dams and waterways, equipment, roads, railroads and bridges, asset retirement costs), cost per kilowatt of installed capacity, and production expenses for operation (water for power, hydraulic and electric expenses) and maintenance.

**PUDL tables:** [`core_ferc1__yearly_hydroelectric_plants_sched406`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-hydroelectric-plants-sched406>), [`out_ferc1__yearly_hydroelectric_plants_sched406`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-hydroelectric-plants-sched406>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_all_plants`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-all-plants>), [`out_pudl__yearly_assn_eia_ferc1_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-pudl-yearly-assn-eia-ferc1-plant-parts>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`hydroelectric_generating_plant_statistics_large_plants_406_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/hydroelectric_generating_plant_statistics_large_plants_406_duration>), [`hydroelectric_generating_plant_statistics_large_plants_406_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/hydroelectric_generating_plant_statistics_large_plants_406_instant>)
>
> **Raw DBF tables:** [`f1_hydro`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_hydro>)

### Schedule 408: Pumped Storage Generating Plant Statistics

Statistics for large pumped storage generating plants (10,000 kW or more installed capacity), one column per plant: FERC licensed project number, type of construction, year built, installed and net capability, net peak demand, hours connected to load while generating, hours pumping, average employees, net generation, energy used for pumping, net output for load, cost of plant by account, cost per kilowatt of installed capacity, pumping expenses, and operation and maintenance production expenses.

**PUDL tables:** [`core_ferc1__yearly_pumped_storage_plants_sched408`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-pumped-storage-plants-sched408>), [`out_ferc1__yearly_pumped_storage_plants_sched408`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-pumped-storage-plants-sched408>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_all_plants`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-all-plants>), [`out_pudl__yearly_assn_eia_ferc1_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-pudl-yearly-assn-eia-ferc1-plant-parts>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`pumped_storage_generating_plant_statistics_large_plants_408_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/pumped_storage_generating_plant_statistics_large_plants_408_duration>), [`pumped_storage_generating_plant_statistics_large_plants_408_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/pumped_storage_generating_plant_statistics_large_plants_408_instant>)
>
> **Raw DBF tables:** [`f1_pumped_storage`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_pumped_storage>)

### Schedule 410: Generating Plant Statistics Pages

Statistics for small generating plants (steam under 25,000 kW; internal combustion, gas turbine, conventional hydro, pumped storage and renewable under 10,000 kW), one row per plant under subheadings by plant type: plant name, year originally constructed, installed capacity (nameplate), net peak demand, net generation excluding plant use, cost of plant and plant cost per megawatt, operation expenses, maintenance expenses, production expenses per net kilowatt-hour, and fuel used (fuel cost per megawatt-hour). Two XBRL taxonomy table names (generating plant statistics and small plants) carry the same data.

**PUDL tables:** [`core_ferc1__yearly_small_plants_sched410`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-small-plants-sched410>), [`out_ferc1__yearly_small_plants_sched410`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-small-plants-sched410>)

**PUDL tables combining other schedules:** [`out_ferc1__yearly_all_plants`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-all-plants>), [`out_pudl__yearly_assn_eia_ferc1_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-pudl-yearly-assn-eia-ferc1-plant-parts>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`generating_plant_statistics_410_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/generating_plant_statistics_410_duration>), [`generating_plant_statistics_410_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/generating_plant_statistics_410_instant>), [`generating_plant_statistics_small_plants_410_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/generating_plant_statistics_small_plants_410_duration>), [`generating_plant_statistics_small_plants_410_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/generating_plant_statistics_small_plants_410_instant>)
>
> **Raw DBF tables:** [`f1_gnrt_plant`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_gnrt_plant>)

### Schedule 414: Energy Storage Operations (Large Plants)

Energy storage operations for large plants (10,000 kW or more): per storage project, the name and location, megawatt-hours purchased, generated, or received for storage, megawatt-hours delivered to the grid to support production, transmission and distribution, megawatt-hours lost in conversion, storage and discharge, megawatt-hours sold, revenues from storage operations, costs of purchased power (Account 555.1), fuel and other costs of self-generated power, and total project plant cost with the account it is in. Through report year 2024, energy delivered, energy lost and plant cost were divided between production, transmission and distribution.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`energy_storage_operations_large_plants_414_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/energy_storage_operations_large_plants_414_duration>), [`energy_storage_operations_large_plants_totals_414_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/energy_storage_operations_large_plants_totals_414_duration>)
>
> **Accounts:** [501](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-501>), [555.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555-1>)

### Schedule 419: Energy Storage Operations (Small Plants)

Energy storage operations for small plants (less than 10,000 kW): per storage project, the name and location, project plant cost, operation expenses excluding fuel, maintenance expenses, cost of fuel used in storage operations, cost of power purchased for storage operations (Account 555.1), and other expenses. Unlike Schedule 414 for large plants, it does not report megawatt-hours or revenues.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`energy_storage_operations_small_plants_419_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/energy_storage_operations_small_plants_419_duration>), [`energy_storage_operations_small_plants_totals_419_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/energy_storage_operations_small_plants_totals_419_duration>)
>
> **Accounts:** [555.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555-1>)

### Schedule 422: Transmission Line Statistics Pages

Transmission line statistics: each transmission line of 132 kV or greater listed individually (lower voltages in group totals), with start and end points, operating and designed voltage, type of supporting structure, line length on structures of the designated line and on structures shared with other lines, number of circuits, size and specification of conductor, land and right-of-way cost, construction and other costs, total cost, and operation, maintenance, and rent expenses. Lines carried in Account 121 (nonutility property) are excluded and substations are not reported here.

**PUDL tables:** [`core_ferc1__yearly_transmission_lines_sched422`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-transmission-lines-sched422>), [`out_ferc1__yearly_transmission_lines_sched422`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-transmission-lines-sched422>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`transmission_line_statistics_422_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transmission_line_statistics_422_duration>), [`transmission_line_statistics_totals_422_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transmission_line_statistics_totals_422_duration>)
>
> **Raw DBF tables:** [`f1_xmssn_line`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_xmssn_line>)
>
> **Accounts:** [121](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-121>)

### Schedule 424: Transmission Lines Added During Year

Transmission lines added or substantially altered during the year (minor revisions excluded), listed separately for overhead and underground construction: start and end points, line length in miles, type and average number of supporting structures per mile, number of circuits, conductor size and material, voltage (operating and designed), land and right-of-way cost, poles, towers and fixtures, conductors and devices, asset retirement costs, and total cost. Estimated costs are designated as such.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`transmission_lines_added_during_year_424_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transmission_lines_added_during_year_424_duration>), [`transmission_lines_added_during_year_total_424_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transmission_lines_added_during_year_total_424_duration>)
>
> **Raw DBF tables:** [`f1_xmssn_adds`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_xmssn_adds>)

### Schedule 426: Substations

Substations at year end: name and location, functional character (transmission or distribution, attended or unattended), primary, secondary and tertiary voltage, capacity in megavolt-amperes, number of transformers and spare transformers, and special equipment such as rotary converters, rectifiers and condensers. Substations under 10 MVA may be grouped by functional character, and capacities are summarized by function at the end of the schedule.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`substations_426_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/substations_426_duration>), [`substations_426_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/substations_426_instant>), [`substations_total_426_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/substations_total_426_duration>), [`substations_total_426_instant`](<https://data.catalyst.coop/preview/ferc1_xbrl/substations_total_426_instant>)
>
> **Raw DBF tables:** [`f1_substations`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_substations>)

### Schedule 429: Transactions with Associated (Affiliated) Companies

Transactions with associated (affiliated) companies: non-power goods and services received from or provided to affiliates with annual amounts of $250,000 or more. Each entry gives a description of the specific good or service, the affiliated company name, the account or accounts charged or credited, and the amount, in separate groups for goods and services provided by and to affiliates. Allocation-based amounts are explained in footnotes.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`transactions_with_associated_affiliated_companies_provided_by_429_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transactions_with_associated_affiliated_companies_provided_by_429_duration>), [`transactions_with_associated_affiliated_companies_provided_for_429_duration`](<https://data.catalyst.coop/preview/ferc1_xbrl/transactions_with_associated_affiliated_companies_provided_for_429_duration>)
>
> **Raw DBF tables:** [`f1_429_trans_aff`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_429_trans_aff>)

### Schedule 429: Electric Distribution Meters and Line Transformers (dropped after 2001)

Number of watt-hour meters, and number and total capacity of line transformers: at beginning of year, additions (purchases and those acquired with utility plant), reductions (retirements and those sold with utility plant), and at end of year, with the year-end total split into in stock, locked meters on customers' premises, inactive transformers on system, in customers' use, and in company's use.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_electric`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_electric>)

### Schedule 430: Environmental Protection Facilities (dropped after 2001)

Cost of environmental protection facilities by type (air pollution control, water pollution control, solid waste disposal, noise abatement, esthetic, additional plant capacity, miscellaneous): additions, retirements and adjustments during the year, balance at end of year, and actual cost, with construction work in progress.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_envrnmntl_fclty`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_envrnmntl_fclty>)

### Schedule 431: Environmental Protection Expenses (dropped after 2001)

Expenses of environmental protection facilities and programs: depreciation; labor, maintenance, materials and supplies; fuel-related costs (operation of facilities, fly ash and sulfur sludge removal, and the added cost of environmentally clean fuels); replacement power; taxes and fees; administrative and general; and other, with the amount and the actual expenses.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_envrnmntl_expns`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_envrnmntl_expns>)

### Schedule 450: Footnote Data

Footnote data: the text of footnotes associated with schedule entries elsewhere in the form, cross-referenced to the schedule and data element they explain.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f1_footnote_data`](<https://data.catalyst.coop/preview/ferc1_dbf/f1_footnote_data>)

## Chart of accounts

The chart has 624 accounts, in the order of the regulation. Accounts the regulation implies but doesn't list on their own are included so that every sub-account has a parent.

### Balance sheet

Defined in [18 CFR Part 101](<https://www.ecfr.gov/current/title-18/part-101>).

> [!NOTE]
>
> **Show the 143 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 101 | Electric plant in service | Assets and Other Debits | Utility Plant | Major respondents only |
> | 101.1 | Property under capital leases | Assets and Other Debits | Utility Plant | Sub-account of [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-101>) |
> | 102 | Electric plant purchased or sold | Assets and Other Debits | Utility Plant | — |
> | 103 | Experimental electric plant unclassified | Assets and Other Debits | Utility Plant | Major respondents only |
> | 103.1 | Electric plant in process of reclassification | Assets and Other Debits | Utility Plant | Sub-account of [103](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-103>); Non-major respondents only |
> | 104 | Electric plant leased to others | Assets and Other Debits | Utility Plant | — |
> | 105 | Electric plant held for future use | Assets and Other Debits | Utility Plant | — |
> | 106 | Completed construction not classified—Electric | Assets and Other Debits | Utility Plant | Major respondents only |
> | 107 | Construction work in progress—Electric | Assets and Other Debits | Utility Plant | — |
> | 108 | Accumulated provision for depreciation of electric utility plant | Assets and Other Debits | Utility Plant | Major respondents only |
> | 109 | \[Reserved\] | Assets and Other Debits | Utility Plant | Reserved |
> | 110 | Accumulated provision for depreciation and amortization of electric utility plant | Assets and Other Debits | Utility Plant | Non-major respondents only |
> | 111 | Accumulated provision for amortization of electric utility plant | Assets and Other Debits | Utility Plant | Major respondents only |
> | 112 | \[Reserved\] | Assets and Other Debits | Utility Plant | Reserved |
> | 113 | \[Reserved\] | Assets and Other Debits | Utility Plant | Reserved |
> | 114 | Electric plant acquisition adjustments | Assets and Other Debits | Utility Plant | — |
> | 115 | Accumulated provision for amortization of electric plant acquisition adjustments | Assets and Other Debits | Utility Plant | Major respondents only |
> | 116 | Other electric plant adjustments | Assets and Other Debits | Utility Plant | — |
> | 118 | Other utility plant | Assets and Other Debits | Utility Plant | — |
> | 119 | Accumulated provision for depreciation and amortization of other utility plant | Assets and Other Debits | Utility Plant | — |
> | 120 | — | Assets and Other Debits | Utility Plant | Not listed on its own in the CFR |
> | 120.1 | Nuclear fuel in process of refinement, conversion, enrichment and fabrication | Assets and Other Debits | Utility Plant | Sub-account of [120](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120>); Major respondents only |
> | 120.2 | Nuclear fuel materials and assemblies—Stock account | Assets and Other Debits | Utility Plant | Sub-account of [120](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120>); Major respondents only |
> | 120.3 | Nuclear fuel assemblies in reactor | Assets and Other Debits | Utility Plant | Sub-account of [120](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120>); Major respondents only |
> | 120.4 | Spent nuclear fuel | Assets and Other Debits | Utility Plant | Sub-account of [120](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120>); Major respondents only |
> | 120.5 | Accumulated provision for amortization of nuclear fuel assemblies | Assets and Other Debits | Utility Plant | Sub-account of [120](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120>); Major respondents only |
> | 120.6 | Nuclear fuel under capital leases | Assets and Other Debits | Utility Plant | Sub-account of [120](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120>); Major respondents only |
> | 121 | Nonutility property | Assets and Other Debits | Other Property and Investments | — |
> | 122 | Accumulated provision for depreciation and amortization of nonutility property | Assets and Other Debits | Other Property and Investments | — |
> | 123 | Investment in associated companies | Assets and Other Debits | Other Property and Investments | Major respondents only |
> | 123.1 | Investment in subsidiary companies | Assets and Other Debits | Other Property and Investments | Sub-account of [123](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-123>); Major respondents only |
> | 124 | Other investments | Assets and Other Debits | Other Property and Investments | — |
> | 125 | Sinking funds | Assets and Other Debits | Other Property and Investments | Major respondents only |
> | 126 | Depreciation fund | Assets and Other Debits | Other Property and Investments | Major respondents only |
> | 127 | Amortization fund—Federal | Assets and Other Debits | Other Property and Investments | Major respondents only |
> | 128 | Other special funds | Assets and Other Debits | Other Property and Investments | Major respondents only |
> | 129 | Special funds | Assets and Other Debits | Other Property and Investments | Non-major respondents only |
> | 130 | Cash and working funds | Assets and Other Debits | Current and Accrued Assets | Non-major respondents only |
> | 131 | Cash | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 132 | Interest special deposits | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 133 | Dividend special deposits | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 134 | Other special deposits | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 135 | Working funds | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 136 | Temporary cash investments | Assets and Other Debits | Current and Accrued Assets | — |
> | 141 | Notes receivable | Assets and Other Debits | Current and Accrued Assets | — |
> | 142 | Customer accounts receivable | Assets and Other Debits | Current and Accrued Assets | — |
> | 143 | Other accounts receivable | Assets and Other Debits | Current and Accrued Assets | — |
> | 144 | Accumulated provision for uncollectible accounts—credit | Assets and Other Debits | Current and Accrued Assets | — |
> | 145 | Notes receivable from associated companies | Assets and Other Debits | Current and Accrued Assets | — |
> | 146 | Accounts receivable from associated companies | Assets and Other Debits | Current and Accrued Assets | — |
> | 151 | Fuel stock | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 152 | Fuel stock expenses undistributed | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 153 | Residuals | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 154 | Plant materials and operating supplies | Assets and Other Debits | Current and Accrued Assets | — |
> | 155 | Merchandise | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 156 | Other materials and supplies | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 157 | Nuclear materials held for sale | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 158 | — | Assets and Other Debits | Current and Accrued Assets | Not listed on its own in the CFR |
> | 158.1 | Allowance inventory | Assets and Other Debits | Current and Accrued Assets | Sub-account of [158](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158>) |
> | 158.2 | Allowances withheld | Assets and Other Debits | Current and Accrued Assets | Sub-account of [158](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158>) |
> | 158.3 | Bundled environmental credits inventory | Assets and Other Debits | Current and Accrued Assets | Sub-account of [158](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158>) |
> | 158.4 | Unbundled environmental credits inventory | Assets and Other Debits | Current and Accrued Assets | Sub-account of [158](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158>) |
> | 163 | Stores expense undistributed | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 165 | Prepayments | Assets and Other Debits | Current and Accrued Assets | — |
> | 171 | Interest and dividends receivable | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 172 | Rents receivable | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 173 | Accrued utility revenues | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 174 | Miscellaneous current and accrued assets | Assets and Other Debits | Current and Accrued Assets | — |
> | 175 | Derivative instrument assets | Assets and Other Debits | Current and Accrued Assets | — |
> | 176 | Derivative instrument assets-Hedges | Assets and Other Debits | Current and Accrued Assets | — |
> | 181 | Unamortized debt expense | Assets and Other Debits | Deferred Debits | — |
> | 182 | — | Assets and Other Debits | Deferred Debits | Not listed on its own in the CFR |
> | 182.1 | Extraordinary property losses | Assets and Other Debits | Deferred Debits | Sub-account of [182](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-182>) |
> | 182.2 | Unrecovered plant and regulatory study costs | Assets and Other Debits | Deferred Debits | Sub-account of [182](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-182>) |
> | 182.3 | Other regulatory assets | Assets and Other Debits | Deferred Debits | Sub-account of [182](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-182>) |
> | 183 | Preliminary survey and investigation charges | Assets and Other Debits | Deferred Debits | Major respondents only |
> | 184 | Clearing accounts | Assets and Other Debits | Deferred Debits | Major respondents only |
> | 185 | Temporary facilities | Assets and Other Debits | Deferred Debits | Major respondents only |
> | 186 | Miscellaneous deferred debits | Assets and Other Debits | Deferred Debits | — |
> | 187 | Deferred losses from disposition of utility plant | Assets and Other Debits | Deferred Debits | — |
> | 188 | Research, development, and demonstration expenditures | Assets and Other Debits | Deferred Debits | Major respondents only |
> | 189 | Unamortized loss on reacquired debt | Assets and Other Debits | Deferred Debits | — |
> | 190 | Accumulated deferred income taxes | Assets and Other Debits | Deferred Debits | — |
> | 201 | Common stock issued | Liabilities and Other Credits | Proprietary Capital | — |
> | 202 | Common stock subscribed | Liabilities and Other Credits | Proprietary Capital | Major respondents only |
> | 203 | Common stock liability for conversion | Liabilities and Other Credits | Proprietary Capital | Major respondents only |
> | 204 | Preferred stock issued | Liabilities and Other Credits | Proprietary Capital | — |
> | 205 | Preferred stock subscribed | Liabilities and Other Credits | Proprietary Capital | Major respondents only |
> | 206 | Preferred stock liability for conversion | Liabilities and Other Credits | Proprietary Capital | Major respondents only |
> | 207 | Premium on capital stock | Liabilities and Other Credits | Proprietary Capital | Major respondents only |
> | 208 | Donations received from stockholders | Liabilities and Other Credits | Proprietary Capital | Major respondents only |
> | 209 | Reduction in par or stated value of capital stock | Liabilities and Other Credits | Proprietary Capital | Major respondents only |
> | 210 | Gain on resale or cancellation of reacquired capital stock | Liabilities and Other Credits | Proprietary Capital | Major respondents only |
> | 211 | Miscellaneous paid-in capital | Liabilities and Other Credits | Proprietary Capital | — |
> | 212 | Installments received on capital stock | Liabilities and Other Credits | Proprietary Capital | — |
> | 213 | Discount on capital stock | Liabilities and Other Credits | Proprietary Capital | — |
> | 214 | Capital stock expense | Liabilities and Other Credits | Proprietary Capital | — |
> | 215 | Appropriated retained earnings | Liabilities and Other Credits | Proprietary Capital | — |
> | 215.1 | Appropriated retained earnings—Amortization reserve, Federal | Liabilities and Other Credits | Proprietary Capital | Sub-account of [215](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-215>) |
> | 216 | Unappropriated retained earnings | Liabilities and Other Credits | Proprietary Capital | — |
> | 216.1 | Unappropriated undistributed subsidiary earnings | Liabilities and Other Credits | Proprietary Capital | Sub-account of [216](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-216>); Major respondents only |
> | 217 | Reacquired capital stock | Liabilities and Other Credits | Proprietary Capital | — |
> | 218 | Noncorporate proprietorship | Liabilities and Other Credits | Proprietary Capital | Non-major respondents only |
> | 219 | Accumulated other comprehensive income | Liabilities and Other Credits | Proprietary Capital | — |
> | 221 | Bonds | Liabilities and Other Credits | Long-Term Debt | — |
> | 222 | Reacquired bonds | Liabilities and Other Credits | Long-Term Debt | Major respondents only |
> | 223 | Advances from associated companies | Liabilities and Other Credits | Long-Term Debt | — |
> | 224 | Other long-term debt | Liabilities and Other Credits | Long-Term Debt | — |
> | 225 | Unamortized premium on long-term debt | Liabilities and Other Credits | Long-Term Debt | — |
> | 226 | Unamortized discount on long-term debt—Debit | Liabilities and Other Credits | Long-Term Debt | — |
> | 227 | Obligations under capital lease—noncurrent | Liabilities and Other Credits | Other Noncurrent Liabilities | — |
> | 228 | — | Liabilities and Other Credits | Other Noncurrent Liabilities | Not listed on its own in the CFR |
> | 228.1 | Accumulated provision for property insurance | Liabilities and Other Credits | Other Noncurrent Liabilities | Sub-account of [228](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-228>) |
> | 228.2 | Accumulated provision for injuries and damages | Liabilities and Other Credits | Other Noncurrent Liabilities | Sub-account of [228](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-228>) |
> | 228.3 | Accumulated provision for pensions and benefits | Liabilities and Other Credits | Other Noncurrent Liabilities | Sub-account of [228](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-228>) |
> | 228.4 | Accumulated miscellaneous operating provisions | Liabilities and Other Credits | Other Noncurrent Liabilities | Sub-account of [228](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-228>) |
> | 229 | Accumulated provision for rate refunds | Liabilities and Other Credits | Other Noncurrent Liabilities | — |
> | 230 | Asset retirement obligations | Liabilities and Other Credits | Other Noncurrent Liabilities | — |
> | 231 | Notes payable | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 232 | Accounts payable | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 233 | Notes payable to associated companies | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 234 | Accounts payable to associated companies | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 235 | Customer deposits | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 236 | Taxes accrued | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 237 | Interest accrued | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 238 | Dividends declared | Liabilities and Other Credits | Current and Accrued Liabilities | Major respondents only |
> | 239 | Matured long-term debt | Liabilities and Other Credits | Current and Accrued Liabilities | Major respondents only |
> | 240 | Matured interest | Liabilities and Other Credits | Current and Accrued Liabilities | Major respondents only |
> | 241 | Tax collections payable | Liabilities and Other Credits | Current and Accrued Liabilities | Major respondents only |
> | 242 | Miscellaneous current and accrued liabilities | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 243 | Obligations under capital leases—current | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 244 | Derivatives instrument liabilities | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 245 | Derivative instrument liabilities-Hedges | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 251 | \[Reserved\] | Liabilities and Other Credits | Deferred Credits | Reserved |
> | 252 | Customer advances for construction | Liabilities and Other Credits | Deferred Credits | — |
> | 253 | Other deferred credits | Liabilities and Other Credits | Deferred Credits | — |
> | 254 | Other regulatory liabilities | Liabilities and Other Credits | Deferred Credits | — |
> | 255 | Accumulated deferred investment tax credits | Liabilities and Other Credits | Deferred Credits | — |
> | 256 | Deferred gains from disposition of utility plant | Liabilities and Other Credits | Deferred Credits | — |
> | 257 | Unamortized gain on reacquired debt | Liabilities and Other Credits | Deferred Credits | — |
> | 281 | Accumulated deferred income taxes—Accelerated amortization property | Liabilities and Other Credits | Deferred Credits | — |
> | 282 | Accumulated deferred income taxes—Other property | Liabilities and Other Credits | Deferred Credits | — |
> | 283 | Accumulated deferred income taxes—Other | Liabilities and Other Credits | Deferred Credits | — |

### Electric plant

Defined in [18 CFR Part 101](<https://www.ecfr.gov/current/title-18/part-101>).

> [!NOTE]
>
> **Show the 157 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 301 | Organization | 1\. Intangible Plant | — | — |
> | 302 | Franchises and consents | 1\. Intangible Plant | — | — |
> | 303 | Miscellaneous intangible plant | 1\. Intangible Plant | — | — |
> | 310 | Land and land rights | 2\. Production Plant | Steam Production | — |
> | 311 | Structures and improvements | 2\. Production Plant | Steam Production | — |
> | 312 | Boiler plant equipment | 2\. Production Plant | Steam Production | — |
> | 313 | Engines and engine-driven generators | 2\. Production Plant | Steam Production | — |
> | 314 | Turbogenerator units | 2\. Production Plant | Steam Production | — |
> | 315 | Accessory electric equipment | 2\. Production Plant | Steam Production | — |
> | 315.1 | Computer hardware | 2\. Production Plant | Steam Production | Sub-account of [315](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-315>) |
> | 315.2 | Computer software | 2\. Production Plant | Steam Production | Sub-account of [315](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-315>) |
> | 315.3 | Communication equipment | 2\. Production Plant | Steam Production | Sub-account of [315](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-315>) |
> | 316 | Miscellaneous power plant equipment | 2\. Production Plant | Steam Production | — |
> | 317 | Asset retirement costs for steam production plant | 2\. Production Plant | Steam Production | — |
> | 320 | Land and land rights | 2\. Production Plant | Nuclear Production | Major respondents only |
> | 321 | Structures and improvements | 2\. Production Plant | Nuclear Production | Major respondents only |
> | 322 | Reactor plant equipment | 2\. Production Plant | Nuclear Production | Major respondents only |
> | 323 | Turbogenerator units | 2\. Production Plant | Nuclear Production | Major respondents only |
> | 324 | Accessory electric equipment | 2\. Production Plant | Nuclear Production | Major respondents only |
> | 324.1 | Computer hardware | 2\. Production Plant | Nuclear Production | Sub-account of [324](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-324>) |
> | 324.2 | Computer software | 2\. Production Plant | Nuclear Production | Sub-account of [324](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-324>) |
> | 324.3 | Communication equipment | 2\. Production Plant | Nuclear Production | Sub-account of [324](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-324>) |
> | 325 | Miscellaneous power plant equipment | 2\. Production Plant | Nuclear Production | Major respondents only |
> | 326 | Asset retirement costs for nuclear production plant | 2\. Production Plant | Nuclear Production | Major respondents only |
> | 330 | Land and land rights | 2\. Production Plant | Hydraulic Production | — |
> | 331 | Structures and improvements | 2\. Production Plant | Hydraulic Production | — |
> | 332 | Reservoirs, dams, and waterways | 2\. Production Plant | Hydraulic Production | — |
> | 333 | Water wheels, turbines and generators | 2\. Production Plant | Hydraulic Production | — |
> | 334 | Accessory electric equipment | 2\. Production Plant | Hydraulic Production | — |
> | 334.1 | Computer hardware | 2\. Production Plant | Hydraulic Production | Sub-account of [334](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-334>) |
> | 334.2 | Computer software | 2\. Production Plant | Hydraulic Production | Sub-account of [334](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-334>) |
> | 334.3 | Communication equipment | 2\. Production Plant | Hydraulic Production | Sub-account of [334](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-334>) |
> | 335 | Miscellaneous power plant equipment | 2\. Production Plant | Hydraulic Production | — |
> | 336 | Roads, railroads and bridges | 2\. Production Plant | Hydraulic Production | — |
> | 337 | Asset retirement costs for hydraulic production plant | 2\. Production Plant | Hydraulic Production | — |
> | 338 | — | 2\. Production Plant | Solar Production | Not listed on its own in the CFR |
> | 338.1 | Land and land rights | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.2 | Structures and improvements | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.3 | \[Reserved\] | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>); Reserved |
> | 338.4 | Solar panels | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.5 | Collector system | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.6 | Generator step-up transformers (GSU) | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.7 | Inverters | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.8 | Other accessory electrical equipment | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.9 | Computer hardware | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.10 | Computer software | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.11 | Communication equipment | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.12 | Miscellaneous power plant equipment | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.13 | Asset retirement costs for solar production | 2\. Production Plant | Solar Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.20 | Land and land rights | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.21 | Structures and improvements | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.22 | \[Reserved\] | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>); Reserved |
> | 338.23 | Wind turbines | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.24 | Wind towers and fixtures | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.25 | \[Reserved\] | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>); Reserved |
> | 338.26 | Collector system | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.27 | Generator step-up transformers (GSU) | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.28 | Inverters | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.29 | Other accessory electrical equipment | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.30 | Computer hardware | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.31 | Computer software | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.32 | Communication equipment | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.33 | Miscellaneous power plant equipment | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 338.34 | Asset retirement costs for wind production | 2\. Production Plant | Wind Production | Sub-account of [338](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-338>) |
> | 339 | — | 2\. Production Plant | Other Renewable Production | Not listed on its own in the CFR |
> | 339.1 | Land and land rights | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>) |
> | 339.2 | Structures and improvements | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>) |
> | 339.3 | Fuel holders | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>) |
> | 339.4 | Boilers | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>) |
> | 339.5 | \[Reserved\] | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>); Reserved |
> | 339.6 | Generators | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>) |
> | 339.7 | \[Reserved\] | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>); Reserved |
> | 339.8 | Other accessory electrical equipment | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>) |
> | 339.9 | Computer hardware | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>) |
> | 339.10 | Computer software | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>) |
> | 339.11 | Communication equipment | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>) |
> | 339.12 | Miscellaneous power plant equipment | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>) |
> | 339.13 | Asset retirement costs for other renewable production | 2\. Production Plant | Other Renewable Production | Sub-account of [339](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-339>) |
> | 340 | Land and land rights | 2\. Production Plant | Other Production | — |
> | 341 | Structures and improvements | 2\. Production Plant | Other Production | — |
> | 342 | Fuel holders, producers, and accessories | 2\. Production Plant | Other Production | — |
> | 343 | Prime movers | 2\. Production Plant | Other Production | — |
> | 344 | Generators | 2\. Production Plant | Other Production | — |
> | 345 | Accessory electric equipment | 2\. Production Plant | Other Production | — |
> | 345.1 | Computer hardware | 2\. Production Plant | Other Production | Sub-account of [345](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-345>) |
> | 345.2 | Computer software | 2\. Production Plant | Other Production | Sub-account of [345](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-345>) |
> | 345.3 | Communication equipment | 2\. Production Plant | Other Production | Sub-account of [345](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-345>) |
> | 346 | Miscellaneous power plant equipment | 2\. Production Plant | Other Production | — |
> | 347 | Asset retirement costs for other production plant | 2\. Production Plant | Other Production | — |
> | 348 | \[Reserved\] | 2\. Production Plant | Other Production | Reserved |
> | 350 | Land and land rights | 3\. Transmission Plant | — | — |
> | 351 | \[Reserved\] | 3\. Transmission Plant | — | Reserved |
> | 351.1 | Computer hardware | 3\. Transmission Plant | — | Sub-account of [351](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-351>) |
> | 351.2 | Computer software | 3\. Transmission Plant | — | Sub-account of [351](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-351>) |
> | 351.3 | Communication equipment | 3\. Transmission Plant | — | Sub-account of [351](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-351>) |
> | 352 | Structures and improvements | 3\. Transmission Plant | — | — |
> | 353 | Station equipment | 3\. Transmission Plant | — | — |
> | 354 | Towers and fixtures | 3\. Transmission Plant | — | — |
> | 355 | Poles and fixtures | 3\. Transmission Plant | — | — |
> | 356 | Overhead conductors and devices | 3\. Transmission Plant | — | — |
> | 357 | Underground conduit | 3\. Transmission Plant | — | — |
> | 358 | Underground conductors and devices | 3\. Transmission Plant | — | — |
> | 359 | Roads and trails | 3\. Transmission Plant | — | — |
> | 359.1 | Asset retirement costs for transmission plant | 3\. Transmission Plant | — | Sub-account of [359](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-359>) |
> | 360 | Land and land rights | 4\. Distribution Plant | — | — |
> | 361 | Structures and improvements | 4\. Distribution Plant | — | — |
> | 362 | Station equipment | 4\. Distribution Plant | — | — |
> | 363 | \[Reserved\] | 4\. Distribution Plant | — | Reserved |
> | 363.1 | Computer hardware | 4\. Distribution Plant | — | Sub-account of [363](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-363>) |
> | 363.2 | Computer software | 4\. Distribution Plant | — | Sub-account of [363](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-363>) |
> | 363.3 | Communication equipment | 4\. Distribution Plant | — | Sub-account of [363](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-363>) |
> | 364 | Poles, towers and fixtures | 4\. Distribution Plant | — | — |
> | 365 | Overhead conductors and devices | 4\. Distribution Plant | — | — |
> | 366 | Underground conduit | 4\. Distribution Plant | — | — |
> | 367 | Underground conductors and devices | 4\. Distribution Plant | — | — |
> | 368 | Line transformers | 4\. Distribution Plant | — | — |
> | 369 | Services | 4\. Distribution Plant | — | — |
> | 370 | Meters | 4\. Distribution Plant | — | — |
> | 371 | Installations on customers' premises | 4\. Distribution Plant | — | — |
> | 372 | Leased property on customers' premises | 4\. Distribution Plant | — | — |
> | 373 | Street lighting and signal systems | 4\. Distribution Plant | — | — |
> | 374 | Asset retirement costs for distribution plant | 4\. Distribution Plant | — | — |
> | 380 | Land and land rights | 5\. Regional Transmission and Market Operation Plant | — | — |
> | 381 | Structures and improvements | 5\. Regional Transmission and Market Operation Plant | — | — |
> | 382 | Computer hardware | 5\. Regional Transmission and Market Operation Plant | — | — |
> | 383 | Computer software | 5\. Regional Transmission and Market Operation Plant | — | — |
> | 384 | Communication Equipment | 5\. Regional Transmission and Market Operation Plant | — | — |
> | 385 | Miscellaneous Regional Transmission and Market Operation Plant | 5\. Regional Transmission and Market Operation Plant | — | — |
> | 386 | Asset Retirement Costs for Regional Transmission and Market Operation Plant | 5\. Regional Transmission and Market Operation Plant | — | — |
> | 387 | \[Reserved\] | 6\. Energy Storage Plant | — | Reserved |
> | 387.1 | Land and land rights | 6\. Energy Storage Plant | — | Sub-account of [387](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387>) |
> | 387.2 | Structures and improvements | 6\. Energy Storage Plant | — | Sub-account of [387](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387>) |
> | 387.3 | Energy storage equipment | 6\. Energy Storage Plant | — | Sub-account of [387](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387>) |
> | 387.4 | \[Reserved\] | 6\. Energy Storage Plant | — | Sub-account of [387](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387>); Reserved |
> | 387.5 | Collector system | 6\. Energy Storage Plant | — | Sub-account of [387](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387>) |
> | 387.6 | Generator step-up transformers (GSU) | 6\. Energy Storage Plant | — | Sub-account of [387](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387>) |
> | 387.7 | Inverters | 6\. Energy Storage Plant | — | Sub-account of [387](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387>) |
> | 387.8 | Computer hardware | 6\. Energy Storage Plant | — | Sub-account of [387](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387>) |
> | 387.9 | Computer software | 6\. Energy Storage Plant | — | Sub-account of [387](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387>) |
> | 387.10 | Communication equipment | 6\. Energy Storage Plant | — | Sub-account of [387](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387>) |
> | 387.11 | Miscellaneous energy storage equipment | 6\. Energy Storage Plant | — | Sub-account of [387](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387>) |
> | 387.12 | Asset retirement costs for energy storage | 6\. Energy Storage Plant | — | Sub-account of [387](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-387>) |
> | 389 | Land and land rights | 7\. General Plant | — | — |
> | 390 | Structures and improvements | 7\. General Plant | — | — |
> | 391 | Office furniture and equipment | 7\. General Plant | — | — |
> | 392 | Transportation equipment | 7\. General Plant | — | — |
> | 393 | Stores equipment | 7\. General Plant | — | — |
> | 394 | Tools, shop and garage equipment | 7\. General Plant | — | — |
> | 395 | Laboratory equipment | 7\. General Plant | — | — |
> | 396 | Power operated equipment | 7\. General Plant | — | — |
> | 397 | \[Reserved\] | 7\. General Plant | — | Reserved |
> | 397.1 | Computer hardware | 7\. General Plant | — | Sub-account of [397](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-397>) |
> | 397.2 | Computer software | 7\. General Plant | — | Sub-account of [397](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-397>) |
> | 397.3 | Communication equipment | 7\. General Plant | — | Sub-account of [397](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-397>) |
> | 398 | Miscellaneous equipment | 7\. General Plant | — | — |
> | 399 | Other tangible property | 7\. General Plant | — | — |
> | 399.1 | Asset retirement costs for general plant | 7\. General Plant | — | Sub-account of [399](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-399>) |

### Income

Defined in [18 CFR Part 101](<https://www.ecfr.gov/current/title-18/part-101>).

> [!NOTE]
>
> **Show the 66 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 400 | Operating revenues | 1\. Utility Operating Income | — | — |
> | 401 | Operation expense | 1\. Utility Operating Income | — | — |
> | 402 | Maintenance expense | 1\. Utility Operating Income | — | — |
> | 403 | Depreciation expense | 1\. Utility Operating Income | — | — |
> | 404 | Amortization of limited-term electric plant | 1\. Utility Operating Income | — | — |
> | 405 | Amortization of other electric plant | 1\. Utility Operating Income | — | — |
> | 406 | Amortization of electric plant acquisition adjustments | 1\. Utility Operating Income | — | — |
> | 407 | Amortization of property losses, unrecovered plant and regulatory study costs | 1\. Utility Operating Income | — | — |
> | 407.3 | Regulatory debits | 1\. Utility Operating Income | — | Sub-account of [407](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-407>) |
> | 407.4 | Regulatory credits | 1\. Utility Operating Income | — | Sub-account of [407](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-407>) |
> | 408 | \[Reserved\] | 1\. Utility Operating Income | — | Reserved |
> | 408.1 | Taxes other than income taxes, utility operating income | 1\. Utility Operating Income | — | Sub-account of [408](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-408>) |
> | 409 | \[Reserved\] | 1\. Utility Operating Income | — | Reserved |
> | 409.1 | Income taxes, utility operating income | 1\. Utility Operating Income | — | Sub-account of [409](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-409>) |
> | 410 | \[Reserved\] | 1\. Utility Operating Income | — | Reserved |
> | 410.1 | Provisions for deferred income taxes, utility operating income | 1\. Utility Operating Income | — | Sub-account of [410](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-410>) |
> | 411 | \[Reserved\] | 1\. Utility Operating Income | — | Reserved |
> | 411.1 | Provision for deferred income taxes—Credit, utility operating income | 1\. Utility Operating Income | — | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411>) |
> | 411.3 | \[Reserved\] | 1\. Utility Operating Income | — | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411>); Reserved |
> | 411.4 | Investment tax credit adjustments, utility operations | 1\. Utility Operating Income | — | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411>) |
> | 411.6 | Gains from disposition of utility plant | 1\. Utility Operating Income | — | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411>) |
> | 411.7 | Losses from disposition of utility plant | 1\. Utility Operating Income | — | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411>) |
> | 411.8 | Gains from disposition of allowances | 1\. Utility Operating Income | — | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411>) |
> | 411.9 | Losses from disposition of allowances | 1\. Utility Operating Income | — | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411>) |
> | 411.11 | Gains from disposition of environmental credits | 1\. Utility Operating Income | — | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411>) |
> | 411.12 | Losses from disposition of environmental credits | 1\. Utility Operating Income | — | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411>) |
> | 412 | Revenues from electric plant leased to others | 1\. Utility Operating Income | — | — |
> | 413 | Expenses of electric plant leased to others | 1\. Utility Operating Income | — | — |
> | 414 | Other utility operating income | 1\. Utility Operating Income | — | — |
> | 415 | Revenues from merchandising, jobbing, and contract work | 2\. Other Income and Deductions | Other Income | — |
> | 416 | Costs and expenses of merchandising, jobbing, and contract work | 2\. Other Income and Deductions | Other Income | — |
> | 417 | Revenues from nonutility operations | 2\. Other Income and Deductions | Other Income | — |
> | 417.1 | Expenses of nonutility operations | 2\. Other Income and Deductions | Other Income | Sub-account of [417](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-417>) |
> | 418 | Nonoperating rental income | 2\. Other Income and Deductions | Other Income | — |
> | 418.1 | Equity in earnings of subsidiary companies | 2\. Other Income and Deductions | Other Income | Sub-account of [418](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-418>); Major respondents only |
> | 419 | Interest and dividend income | 2\. Other Income and Deductions | Other Income | — |
> | 419.1 | Allowance for other funds used during construction | 2\. Other Income and Deductions | Other Income | Sub-account of [419](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-419>) |
> | 420 | Investment tax credits | 2\. Other Income and Deductions | Other Income | — |
> | 421 | Miscellaneous nonoperating income | 2\. Other Income and Deductions | Other Income | — |
> | 421.1 | Gain on disposition of property | 2\. Other Income and Deductions | Other Income | Sub-account of [421](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-421>) |
> | 421.2 | Loss on disposition of property | 2\. Other Income and Deductions | Other Income Deductions | Sub-account of [421](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-421>) |
> | 425 | Miscellaneous amortization | 2\. Other Income and Deductions | Other Income Deductions | — |
> | 426 | \[Reserved\] | 2\. Other Income and Deductions | Other Income Deductions | Reserved |
> | 426.1 | Donations | 2\. Other Income and Deductions | Other Income Deductions | Sub-account of [426](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426>) |
> | 426.2 | Life insurance | 2\. Other Income and Deductions | Other Income Deductions | Sub-account of [426](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426>) |
> | 426.3 | Penalties | 2\. Other Income and Deductions | Other Income Deductions | Sub-account of [426](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426>) |
> | 426.4 | Expenditures for certain civic, political and related activities | 2\. Other Income and Deductions | Other Income Deductions | Sub-account of [426](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426>) |
> | 426.5 | Other deductions | 2\. Other Income and Deductions | Other Income Deductions | Sub-account of [426](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-426>) |
> | 408.2 | Taxes other than income taxes, other income and deductions | 2\. Other Income and Deductions | Taxes Applicable to Other Income and Deductions | Sub-account of [408](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-408>) |
> | 409.2 | Income tax, other income and deductions | 2\. Other Income and Deductions | Taxes Applicable to Other Income and Deductions | Sub-account of [409](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-409>) |
> | 409.3 | Income taxes, extraordinary items | 2\. Other Income and Deductions | Taxes Applicable to Other Income and Deductions | Sub-account of [409](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-409>) |
> | 410.2 | Provision for deferred income taxes, other income and deductions | 2\. Other Income and Deductions | Taxes Applicable to Other Income and Deductions | Sub-account of [410](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-410>) |
> | 411.2 | Provision for deferred income taxes—Credit, other income and deductions | 2\. Other Income and Deductions | Taxes Applicable to Other Income and Deductions | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411>) |
> | 411.5 | Investment tax credit adjustments, nonutility operations | 2\. Other Income and Deductions | Taxes Applicable to Other Income and Deductions | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411>) |
> | 427 | Interest on long-term debt | 3\. Interest Charges | — | — |
> | 428 | Amortization of debt discount and expense | 3\. Interest Charges | — | — |
> | 428.1 | Amortization of loss on reacquired debt | 3\. Interest Charges | — | Sub-account of [428](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-428>) |
> | 429 | Amortization of premium on debt-Cr | 3\. Interest Charges | — | — |
> | 429.1 | Amortization of gain on reacquired debt—Credit | 3\. Interest Charges | — | Sub-account of [429](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-429>) |
> | 430 | Interest on debt to associated companies | 3\. Interest Charges | — | — |
> | 431 | Other interest expense | 3\. Interest Charges | — | — |
> | 432 | Allowance for borrowed funds used during construction—Credit | 3\. Interest Charges | — | — |
> | 434 | Extraordinary income | 4\. Extraordinary Items | — | — |
> | 435 | Extraordinary deductions | 4\. Extraordinary Items | — | — |
> | 403.1 | Depreciation expense for asset retirement costs | 1\. Utility Operating Income | — | Sub-account of [403](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-403>) |
> | 411.10 | Accretion expense | 1\. Utility Operating Income | — | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411>) |

### Retained earnings

Defined in [18 CFR Part 101](<https://www.ecfr.gov/current/title-18/part-101>).

> [!NOTE]
>
> **Show the 5 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 433 | Balance transferred from income | — | — | — |
> | 436 | Appropriations of retained earnings | — | — | — |
> | 437 | Dividends declared—preferred stock | — | — | — |
> | 438 | Dividends declared—common stock | — | — | — |
> | 439 | Adjustments to retained earnings | — | — | — |

### Operating revenue

Defined in [18 CFR Part 101](<https://www.ecfr.gov/current/title-18/part-101>).

> [!NOTE]
>
> **Show the 19 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 440 | Residential sales | 1\. Sales of Electricity | — | — |
> | 442 | Commercial and industrial sales | 1\. Sales of Electricity | — | — |
> | 444 | Public street and highway lighting | 1\. Sales of Electricity | — | — |
> | 445 | Other sales to public authorities | 1\. Sales of Electricity | — | Major respondents only |
> | 446 | Sales to railroads and railways | 1\. Sales of Electricity | — | Major respondents only |
> | 447 | Sales for resale | 1\. Sales of Electricity | — | — |
> | 448 | Interdepartmental sales | 1\. Sales of Electricity | — | — |
> | 449 | Other sales | 1\. Sales of Electricity | — | Non-major respondents only |
> | 449.1 | Provision for rate refunds | 1\. Sales of Electricity | — | Sub-account of [449](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-449>) |
> | 450 | Forfeited discounts | 2\. Other Operating Revenues | — | — |
> | 451 | Miscellaneous service revenues | 2\. Other Operating Revenues | — | — |
> | 453 | Sales of water and water power | 2\. Other Operating Revenues | — | — |
> | 454 | Rent from electric property | 2\. Other Operating Revenues | — | — |
> | 455 | Interdepartmental rents | 2\. Other Operating Revenues | — | — |
> | 456 | Other electric revenues | 2\. Other Operating Revenues | — | — |
> | 456.1 | Revenues from transmission of electricity of others | 2\. Other Operating Revenues | — | Sub-account of [456](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-456>) |
> | 457 | — | 2\. Other Operating Revenues | — | Not listed on its own in the CFR |
> | 457.1 | Regional transmission service revenues | 2\. Other Operating Revenues | — | Sub-account of [457](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-457>) |
> | 457.2 | Miscellaneous revenues | 2\. Other Operating Revenues | — | Sub-account of [457](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-457>) |

### Operation and maintenance expenses

Defined in [18 CFR Part 101](<https://www.ecfr.gov/current/title-18/part-101>).

> [!NOTE]
>
> **Show the 234 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 500 | Operation supervision and engineering | 1\. Power Production Expenses | Steam Power Generation | Operation |
> | 501 | Fuel | 1\. Power Production Expenses | Steam Power Generation | Operation |
> | 502 | Steam expenses | 1\. Power Production Expenses | Steam Power Generation | Major respondents only; Operation |
> | 503 | Steam from other sources | 1\. Power Production Expenses | Steam Power Generation | Operation |
> | 504 | Steam transferred—Credit | 1\. Power Production Expenses | Steam Power Generation | Operation |
> | 505 | Electric expenses | 1\. Power Production Expenses | Steam Power Generation | Major respondents only; Operation |
> | 506 | Miscellaneous steam power expenses | 1\. Power Production Expenses | Steam Power Generation | Major respondents only; Operation |
> | 507 | Rents | 1\. Power Production Expenses | Steam Power Generation | Operation |
> | 508 | Operation supplies and expenses | 1\. Power Production Expenses | Steam Power Generation | Non-major respondents only; Operation |
> | 509 | Allowances | 1\. Power Production Expenses | Steam Power Generation | Operation |
> | 510 | Maintenance supervision and engineering | 1\. Power Production Expenses | Steam Power Generation | Major respondents only; Maintenance |
> | 511 | Maintenance of structures | 1\. Power Production Expenses | Steam Power Generation | Major respondents only; Maintenance |
> | 512 | Maintenance of boiler plant | 1\. Power Production Expenses | Steam Power Generation | Major respondents only; Maintenance |
> | 513 | Maintenance of electric plant | 1\. Power Production Expenses | Steam Power Generation | Major respondents only; Maintenance |
> | 513.1 | Maintenance of computer hardware | 1\. Power Production Expenses | Steam Power Generation | Sub-account of [513](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-513>); Major respondents only; Maintenance |
> | 513.2 | Maintenance of computer software | 1\. Power Production Expenses | Steam Power Generation | Sub-account of [513](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-513>); Major respondents only; Maintenance |
> | 513.3 | Maintenance of communication equipment | 1\. Power Production Expenses | Steam Power Generation | Sub-account of [513](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-513>); Major respondents only; Maintenance |
> | 514 | Maintenance of miscellaneous steam plant | 1\. Power Production Expenses | Steam Power Generation | Major respondents only; Maintenance |
> | 515 | Maintenance of steam production plant | 1\. Power Production Expenses | Steam Power Generation | Non-major respondents only; Maintenance |
> | 517 | Operation supervision and engineering | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Operation |
> | 518 | Nuclear fuel expense | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Operation |
> | 519 | Coolants and water | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Operation |
> | 520 | Steam expenses | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Operation |
> | 521 | Steam from other sources | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Operation |
> | 522 | Steam transferred—Credit | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Operation |
> | 523 | Electric expenses | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Operation |
> | 524 | Miscellaneous nuclear power expenses | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Operation |
> | 525 | Rents | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Operation |
> | 528 | Maintenance supervision and engineering | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Maintenance |
> | 529 | Maintenance of structures | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Maintenance |
> | 530 | Maintenance of reactor plant equipment | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Maintenance |
> | 531 | Maintenance of electric plant | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Maintenance |
> | 531.1 | Maintenance of computer hardware | 1\. Power Production Expenses | Nuclear Power Generation | Sub-account of [531](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-531>); Major respondents only; Maintenance |
> | 531.2 | Maintenance of computer software | 1\. Power Production Expenses | Nuclear Power Generation | Sub-account of [531](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-531>); Major respondents only; Maintenance |
> | 531.3 | Maintenance of communication equipment | 1\. Power Production Expenses | Nuclear Power Generation | Sub-account of [531](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-531>); Major respondents only; Maintenance |
> | 532 | Maintenance of miscellaneous nuclear plant | 1\. Power Production Expenses | Nuclear Power Generation | Major respondents only; Maintenance |
> | 535 | Operation supervision and engineering | 1\. Power Production Expenses | Hydraulic Power Generation | Operation |
> | 536 | Water for power | 1\. Power Production Expenses | Hydraulic Power Generation | Operation |
> | 537 | Hydraulic expenses | 1\. Power Production Expenses | Hydraulic Power Generation | Major respondents only; Operation |
> | 538 | Electric expenses | 1\. Power Production Expenses | Hydraulic Power Generation | Major respondents only; Operation |
> | 539 | Miscellaneous hydraulic power generation expenses | 1\. Power Production Expenses | Hydraulic Power Generation | Major respondents only; Operation |
> | 540 | Rents | 1\. Power Production Expenses | Hydraulic Power Generation | Operation |
> | 540.1 | Operation supplies and expenses | 1\. Power Production Expenses | Hydraulic Power Generation | Sub-account of [540](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-540>); Non-major respondents only; Operation |
> | 541 | Maintenance supervision and engineering | 1\. Power Production Expenses | Hydraulic Power Generation | Major respondents only; Maintenance |
> | 542 | Maintenance of structures | 1\. Power Production Expenses | Hydraulic Power Generation | Major respondents only; Maintenance |
> | 543 | Maintenance of reservoirs, dams and waterways | 1\. Power Production Expenses | Hydraulic Power Generation | Major respondents only; Maintenance |
> | 544 | Maintenance of electric plant | 1\. Power Production Expenses | Hydraulic Power Generation | Major respondents only; Maintenance |
> | 544.1 | Maintenance of computer hardware | 1\. Power Production Expenses | Hydraulic Power Generation | Sub-account of [544](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-544>); Major respondents only; Maintenance |
> | 544.2 | Maintenance of computer software | 1\. Power Production Expenses | Hydraulic Power Generation | Sub-account of [544](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-544>); Major respondents only; Maintenance |
> | 544.3 | Maintenance of communication equipment | 1\. Power Production Expenses | Hydraulic Power Generation | Sub-account of [544](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-544>); Major respondents only; Maintenance |
> | 545 | Maintenance of miscellaneous hydraulic plant | 1\. Power Production Expenses | Hydraulic Power Generation | Major respondents only; Maintenance |
> | 545.1 | Maintenance of hydraulic production plant | 1\. Power Production Expenses | Hydraulic Power Generation | Sub-account of [545](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-545>); Non-major respondents only; Maintenance |
> | 546 | Operation supervision and engineering | 1\. Power Production Expenses | Other Power Generation | Operation |
> | 547 | Fuel | 1\. Power Production Expenses | Other Power Generation | Operation |
> | 548 | Generation expenses | 1\. Power Production Expenses | Other Power Generation | Major respondents only; Operation |
> | 548.1 | \[Reserved\] | 1\. Power Production Expenses | Other Power Generation | Sub-account of [548](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-548>); Reserved; Operation |
> | 549 | Miscellaneous other power generation expenses | 1\. Power Production Expenses | Other Power Generation | Major respondents only; Operation |
> | 550 | Rents | 1\. Power Production Expenses | Other Power Generation | Operation |
> | 550.1 | Operation supplies and expenses | 1\. Power Production Expenses | Other Power Generation | Sub-account of [550](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-550>); Non-major respondents only; Operation |
> | 551 | Maintenance supervision and engineering | 1\. Power Production Expenses | Other Power Generation | Major respondents only; Maintenance |
> | 552 | Maintenance of structures | 1\. Power Production Expenses | Other Power Generation | Major respondents only; Maintenance |
> | 553 | Maintenance of generating and electric plant | 1\. Power Production Expenses | Other Power Generation | Major respondents only; Maintenance |
> | 553.1 | Maintenance of computer hardware | 1\. Power Production Expenses | Other Power Generation | Sub-account of [553](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-553>); Major respondents only; Maintenance |
> | 553.2 | Maintenance of computer software | 1\. Power Production Expenses | Other Power Generation | Sub-account of [553](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-553>); Major respondents only; Maintenance |
> | 553.3 | Maintenance of communication equipment | 1\. Power Production Expenses | Other Power Generation | Sub-account of [553](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-553>); Major respondents only; Maintenance |
> | 554 | Maintenance of miscellaneous other power generation plant | 1\. Power Production Expenses | Other Power Generation | Major respondents only; Maintenance |
> | 554.1 | Maintenance of other power production plant | 1\. Power Production Expenses | Other Power Generation | Sub-account of [554](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-554>); Non-major respondents only; Maintenance |
> | 555 | Purchased power | 1\. Power Production Expenses | Other Power Supply Expenses | — |
> | 555.1 | Power Purchased for Storage Operations | 1\. Power Production Expenses | Other Power Supply Expenses | Sub-account of [555](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555>) |
> | 555.2 | Bundled environmental credits | 1\. Power Production Expenses | Other Power Supply Expenses | Sub-account of [555](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555>) |
> | 555.3 | Unbundled environmental credits | 1\. Power Production Expenses | Other Power Supply Expenses | Sub-account of [555](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-555>) |
> | 556 | System control and load dispatching | 1\. Power Production Expenses | Other Power Supply Expenses | Major respondents only |
> | 557 | Other expenses | 1\. Power Production Expenses | Other Power Supply Expenses | — |
> | 558 | — | 1\. Power Production Expenses | Solar Generation | Not listed on its own in the CFR; Operation |
> | 558.1 | Operation supervision and engineering | 1\. Power Production Expenses | Solar Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Operation |
> | 558.2 | Solar panel generation and other plant operating expenses | 1\. Power Production Expenses | Solar Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Operation |
> | 558.3 | \[Reserved\] | 1\. Power Production Expenses | Solar Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Reserved; Operation |
> | 558.4 | Rents | 1\. Power Production Expenses | Solar Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Operation |
> | 558.5 | Operation supplies and expenses | 1\. Power Production Expenses | Solar Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Non-major respondents only; Operation |
> | 558.6 | Maintenance supervision and engineering | 1\. Power Production Expenses | Solar Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Maintenance |
> | 558.7 | Maintenance of solar panels, structures, and equipment | 1\. Power Production Expenses | Solar Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Maintenance |
> | 558.8 | Maintenance of computer hardware | 1\. Power Production Expenses | Solar Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Maintenance |
> | 558.9 | Maintenance of computer software | 1\. Power Production Expenses | Solar Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Maintenance |
> | 558.10 | Maintenance of communication equipment | 1\. Power Production Expenses | Solar Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Maintenance |
> | 558.11 | Maintenance of miscellaneous solar generation plant | 1\. Power Production Expenses | Solar Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Maintenance |
> | 558.12 | Maintenance of solar generation plant | 1\. Power Production Expenses | Solar Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Non-major respondents only; Maintenance |
> | 558.13 | Operation supervision and engineering | 1\. Power Production Expenses | Wind Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Operation |
> | 558.14 | Wind turbine generation and other plant operating expenses | 1\. Power Production Expenses | Wind Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Operation |
> | 558.15 | \[Reserved\] | 1\. Power Production Expenses | Wind Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Reserved; Operation |
> | 558.16 | Rents | 1\. Power Production Expenses | Wind Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Operation |
> | 558.17 | Operation supplies and expenses | 1\. Power Production Expenses | Wind Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Non-major respondents only; Operation |
> | 558.18 | Maintenance supervision and engineering | 1\. Power Production Expenses | Wind Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Maintenance |
> | 558.19 | Maintenance of wind turbines, structures, and equipment | 1\. Power Production Expenses | Wind Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Maintenance |
> | 558.20 | Maintenance of computer hardware | 1\. Power Production Expenses | Wind Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Maintenance |
> | 558.21 | Maintenance of computer software | 1\. Power Production Expenses | Wind Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Maintenance |
> | 558.22 | Maintenance of communication equipment | 1\. Power Production Expenses | Wind Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Maintenance |
> | 558.23 | Maintenance of miscellaneous wind generation plant | 1\. Power Production Expenses | Wind Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Major respondents only; Maintenance |
> | 558.24 | Maintenance of wind generation plant | 1\. Power Production Expenses | Wind Generation | Sub-account of [558](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-558>); Non-major respondents only; Maintenance |
> | 559 | — | 1\. Power Production Expenses | Other Renewable Generation | Not listed on its own in the CFR; Operation |
> | 559.1 | Operation supervision and engineering | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Operation |
> | 559.2 | Other miscellaneous generation and other plant operating expenses | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Major respondents only; Operation |
> | 559.3 | Fuel | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Operation |
> | 559.4 | Rents | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Operation |
> | 559.5 | Operation supplies and expenses | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Non-major respondents only; Operation |
> | 559.6 | Maintenance supervision and engineering | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Major respondents only; Maintenance |
> | 559.7 | Maintenance of structures | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Major respondents only; Maintenance |
> | 559.8 | \[Reserved\] | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Reserved; Maintenance |
> | 559.9 | Maintenance of boilers | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Major respondents only; Maintenance |
> | 559.10 | Maintenance of generating and electric equipment | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Major respondents only; Maintenance |
> | 559.11 | \[Reserved\] | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Reserved; Maintenance |
> | 559.12 | Maintenance of computer hardware | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Major respondents only; Maintenance |
> | 559.13 | Maintenance of computer software | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Major respondents only; Maintenance |
> | 559.14 | Maintenance of communication equipment | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Major respondents only; Maintenance |
> | 559.15 | Maintenance of miscellaneous other renewable generation plant | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Major respondents only; Maintenance |
> | 559.16 | Maintenance of other renewable generation plant | 1\. Power Production Expenses | Other Renewable Generation | Sub-account of [559](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-559>); Non-major respondents only; Maintenance |
> | 560 | Operation supervision and engineering | 2\. Transmission Expenses | — | Operation |
> | 561 | — | 2\. Transmission Expenses | — | Not listed on its own in the CFR; Operation |
> | 561.1 | Load dispatch—Reliability | 2\. Transmission Expenses | — | Sub-account of [561](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561>); Operation |
> | 561.2 | Load dispatch—Monitor and operate transmission system | 2\. Transmission Expenses | — | Sub-account of [561](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561>); Operation |
> | 561.3 | Load dispatch—Transmission service and scheduling | 2\. Transmission Expenses | — | Sub-account of [561](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561>); Operation |
> | 561.4 | Scheduling, system control and dispatch services | 2\. Transmission Expenses | — | Sub-account of [561](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561>); Operation |
> | 561.5 | Reliability planning and standards development | 2\. Transmission Expenses | — | Sub-account of [561](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561>); Operation |
> | 561.6 | Transmission service studies | 2\. Transmission Expenses | — | Sub-account of [561](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561>); Operation |
> | 561.7 | Generation interconnection studies | 2\. Transmission Expenses | — | Sub-account of [561](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561>); Operation |
> | 561.8 | Reliability planning and standards development services | 2\. Transmission Expenses | — | Sub-account of [561](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-561>); Operation |
> | 562 | Station expenses | 2\. Transmission Expenses | — | Major respondents only; Operation |
> | 562.1 | \[Reserved\] | 2\. Transmission Expenses | — | Sub-account of [562](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-562>); Reserved; Operation |
> | 563 | Overhead line expense | 2\. Transmission Expenses | — | Major respondents only; Operation |
> | 564 | Underground line expenses | 2\. Transmission Expenses | — | Major respondents only; Operation |
> | 565 | Transmission of electricity by others | 2\. Transmission Expenses | — | Major respondents only; Operation |
> | 566 | Miscellaneous transmission expenses | 2\. Transmission Expenses | — | Major respondents only; Operation |
> | 567 | Rents | 2\. Transmission Expenses | — | Operation |
> | 567.1 | Operation supplies and expenses | 2\. Transmission Expenses | — | Sub-account of [567](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-567>); Non-major respondents only; Operation |
> | 568 | Maintenance supervision and engineering | 2\. Transmission Expenses | — | Major respondents only; Maintenance |
> | 569 | Maintenance of structures | 2\. Transmission Expenses | — | Major respondents only; Maintenance |
> | 569.1 | Maintenance of computer hardware | 2\. Transmission Expenses | — | Sub-account of [569](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569>); Major respondents only; Maintenance |
> | 569.2 | Maintenance of computer software | 2\. Transmission Expenses | — | Sub-account of [569](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569>); Major respondents only; Maintenance |
> | 569.3 | Maintenance of communication equipment | 2\. Transmission Expenses | — | Sub-account of [569](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569>); Major respondents only; Maintenance |
> | 569.4 | Maintenance of miscellaneous regional transmission plant | 2\. Transmission Expenses | — | Sub-account of [569](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-569>); Maintenance |
> | 570 | Maintenance of station equipment | 2\. Transmission Expenses | — | Major respondents only; Maintenance |
> | 570.1 | \[Reserved\] | 2\. Transmission Expenses | — | Sub-account of [570](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-570>); Reserved; Maintenance |
> | 571 | Maintenance of overhead lines | 2\. Transmission Expenses | — | Major respondents only; Maintenance |
> | 572 | Maintenance of underground lines | 2\. Transmission Expenses | — | Major respondents only; Maintenance |
> | 573 | Maintenance of miscellaneous transmission plant | 2\. Transmission Expenses | — | Major respondents only; Maintenance |
> | 574 | Maintenance of transmission plant | 2\. Transmission Expenses | — | Non-major respondents only; Maintenance |
> | 575 | — | 3\. Regional Market Expenses | — | Not listed on its own in the CFR; Operation |
> | 575.1 | Operation Supervision | 3\. Regional Market Expenses | — | Sub-account of [575](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575>); Operation |
> | 575.2 | Day-ahead and real-time market administration | 3\. Regional Market Expenses | — | Sub-account of [575](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575>); Operation |
> | 575.3 | Transmission rights market administration | 3\. Regional Market Expenses | — | Sub-account of [575](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575>); Operation |
> | 575.4 | Capacity market administration | 3\. Regional Market Expenses | — | Sub-account of [575](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575>); Operation |
> | 575.5 | Ancillary services market administration | 3\. Regional Market Expenses | — | Sub-account of [575](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575>); Operation |
> | 575.6 | Market monitoring and compliance | 3\. Regional Market Expenses | — | Sub-account of [575](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575>); Operation |
> | 575.7 | Market facilitation, monitoring and compliance services | 3\. Regional Market Expenses | — | Sub-account of [575](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575>); Operation |
> | 575.8 | Rents | 3\. Regional Market Expenses | — | Sub-account of [575](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-575>); Operation |
> | 576 | — | 3\. Regional Market Expenses | — | Not listed on its own in the CFR; Maintenance |
> | 576.1 | Maintenance of structures and improvements | 3\. Regional Market Expenses | — | Sub-account of [576](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576>); Maintenance |
> | 576.2 | Maintenance of computer hardware | 3\. Regional Market Expenses | — | Sub-account of [576](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576>); Maintenance |
> | 576.3 | Maintenance of computer software | 3\. Regional Market Expenses | — | Sub-account of [576](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576>); Maintenance |
> | 576.4 | Maintenance of communication equipment | 3\. Regional Market Expenses | — | Sub-account of [576](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576>); Maintenance |
> | 576.5 | Maintenance of miscellaneous market operation plant | 3\. Regional Market Expenses | — | Sub-account of [576](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-576>); Maintenance |
> | 577 | — | 4\. Energy Storage Expenses | — | Not listed on its own in the CFR; Operation |
> | 577.1 | Operation supervision and engineering | 4\. Energy Storage Expenses | — | Sub-account of [577](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577>); Operation |
> | 577.2 | Operation of energy storage equipment | 4\. Energy Storage Expenses | — | Sub-account of [577](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577>); Major respondents only; Operation |
> | 577.3 | Storage fuel | 4\. Energy Storage Expenses | — | Sub-account of [577](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577>); Operation |
> | 577.4 | Rents | 4\. Energy Storage Expenses | — | Sub-account of [577](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577>); Operation |
> | 577.5 | Operation supplies and expenses | 4\. Energy Storage Expenses | — | Sub-account of [577](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-577>); Non-major respondents only; Operation |
> | 578 | — | 4\. Energy Storage Expenses | — | Not listed on its own in the CFR; Maintenance |
> | 578.1 | Maintenance supervision and engineering | 4\. Energy Storage Expenses | — | Sub-account of [578](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578>); Major respondents only; Maintenance |
> | 578.2 | Maintenance of energy storage equipment and structures | 4\. Energy Storage Expenses | — | Sub-account of [578](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578>); Major respondents only; Maintenance |
> | 578.3 | Maintenance of computer hardware | 4\. Energy Storage Expenses | — | Sub-account of [578](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578>); Major respondents only; Maintenance |
> | 578.4 | Maintenance of computer software | 4\. Energy Storage Expenses | — | Sub-account of [578](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578>); Major respondents only; Maintenance |
> | 578.5 | Maintenance of communication equipment | 4\. Energy Storage Expenses | — | Sub-account of [578](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578>); Major respondents only; Maintenance |
> | 578.6 | Maintenance of miscellaneous other energy storage plant | 4\. Energy Storage Expenses | — | Sub-account of [578](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578>); Major respondents only; Maintenance |
> | 578.7 | Maintenance of other energy storage plant | 4\. Energy Storage Expenses | — | Sub-account of [578](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-578>); Non-major respondents only; Maintenance |
> | 580 | Operation supervision and engineering | 5\. Distribution Expenses | — | Operation |
> | 581 | Load dispatching | 5\. Distribution Expenses | — | Major respondents only; Operation |
> | 581.1 | Line and station expenses | 5\. Distribution Expenses | — | Sub-account of [581](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-581>); Non-major respondents only; Operation |
> | 582 | Station expenses | 5\. Distribution Expenses | — | Major respondents only; Operation |
> | 583 | Overhead line expenses | 5\. Distribution Expenses | — | Major respondents only; Operation |
> | 584 | Underground line expenses | 5\. Distribution Expenses | — | Major respondents only; Operation |
> | 584.1 | \[Reserved\] | 5\. Distribution Expenses | — | Sub-account of [584](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-584>); Reserved; Operation |
> | 585 | Street lighting and signal system expenses | 5\. Distribution Expenses | — | Operation |
> | 586 | Meter expenses | 5\. Distribution Expenses | — | Operation |
> | 587 | Customer installations expenses | 5\. Distribution Expenses | — | Operation |
> | 588 | Miscellaneous distribution expenses | 5\. Distribution Expenses | — | Operation |
> | 589 | Rents | 5\. Distribution Expenses | — | Operation |
> | 590 | Maintenance supervision and engineering | 5\. Distribution Expenses | — | Major respondents only; Maintenance |
> | 591 | Maintenance of structures | 5\. Distribution Expenses | — | Major respondents only; Maintenance |
> | 592 | Maintenance of station equipment | 5\. Distribution Expenses | — | Major respondents only; Maintenance |
> | 592.1 | Maintenance of structures and equipment | 5\. Distribution Expenses | — | Sub-account of [592](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592>); Non-major respondents only; Maintenance |
> | 592.2 | Maintenance of computer hardware | 5\. Distribution Expenses | — | Sub-account of [592](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592>); Major respondents only; Maintenance |
> | 592.3 | Maintenance of computer software | 5\. Distribution Expenses | — | Sub-account of [592](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592>); Major respondents only; Maintenance |
> | 592.4 | Maintenance of communication equipment | 5\. Distribution Expenses | — | Sub-account of [592](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-592>); Major respondents only; Maintenance |
> | 593 | Maintenance of overhead lines | 5\. Distribution Expenses | — | Major respondents only; Maintenance |
> | 594 | Maintenance of underground lines | 5\. Distribution Expenses | — | Major respondents only; Maintenance |
> | 594.1 | Maintenance of lines | 5\. Distribution Expenses | — | Sub-account of [594](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-594>); Non-major respondents only; Maintenance |
> | 595 | Maintenance of line transformers | 5\. Distribution Expenses | — | Maintenance |
> | 596 | Maintenance of street lighting and signal systems | 5\. Distribution Expenses | — | Maintenance |
> | 597 | Maintenance of meters | 5\. Distribution Expenses | — | Maintenance |
> | 598 | Maintenance of miscellaneous distribution plant | 5\. Distribution Expenses | — | Maintenance |
> | 901 | Supervision | 6\. Customer Accounts Expenses | — | Major respondents only; Operation |
> | 902 | Meter reading expenses | 6\. Customer Accounts Expenses | — | Operation |
> | 903 | Customer records and collection expenses | 6\. Customer Accounts Expenses | — | Operation |
> | 904 | Uncollectible accounts | 6\. Customer Accounts Expenses | — | Operation |
> | 905 | Miscellaneous customer accounts expenses | 6\. Customer Accounts Expenses | — | Major respondents only; Operation |
> | 906 | Customer service and informational expenses | 7\. Customer Service and Informational Expenses | — | Non-major respondents only; Operation |
> | 907 | Supervision | 7\. Customer Service and Informational Expenses | — | Major respondents only; Operation |
> | 908 | Customer assistance expenses | 7\. Customer Service and Informational Expenses | — | Major respondents only; Operation |
> | 909 | Informational and instructional advertising expenses | 7\. Customer Service and Informational Expenses | — | Major respondents only; Operation |
> | 910 | Miscellaneous customer service and informational expenses | 7\. Customer Service and Informational Expenses | — | Major respondents only; Operation |
> | 911 | Supervision | 8\. Sales Expenses | — | Major respondents only; Operation |
> | 912 | Demonstrating and selling expenses | 8\. Sales Expenses | — | Major respondents only; Operation |
> | 913 | Advertising expenses | 8\. Sales Expenses | — | Major respondents only; Operation |
> | 916 | Miscellaneous sales expenses | 8\. Sales Expenses | — | Major respondents only; Operation |
> | 917 | Sales expenses | 8\. Sales Expenses | — | Non-major respondents only; Operation |
> | 920 | Administrative and general salaries | 9\. Administrative and General Expenses | — | Operation |
> | 921 | Office supplies and expenses | 9\. Administrative and General Expenses | — | Operation |
> | 922 | Administrative expenses transferred—Credit | 9\. Administrative and General Expenses | — | Operation |
> | 923 | Outside services employed | 9\. Administrative and General Expenses | — | Operation |
> | 924 | Property insurance | 9\. Administrative and General Expenses | — | Operation |
> | 925 | Injuries and damages | 9\. Administrative and General Expenses | — | Operation |
> | 926 | Employee pensions and benefits | 9\. Administrative and General Expenses | — | Operation |
> | 927 | Franchise requirements | 9\. Administrative and General Expenses | — | Operation |
> | 928 | Regulatory commission expenses | 9\. Administrative and General Expenses | — | Operation |
> | 929 | Duplicate charges—Credit | 9\. Administrative and General Expenses | — | Operation |
> | 930 | — | 9\. Administrative and General Expenses | — | Not listed on its own in the CFR; Operation |
> | 930.1 | General advertising expenses | 9\. Administrative and General Expenses | — | Sub-account of [930](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-930>); Operation |
> | 930.2 | Miscellaneous general expenses | 9\. Administrative and General Expenses | — | Sub-account of [930](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-930>); Operation |
> | 931 | Rents | 9\. Administrative and General Expenses | — | Operation |
> | 933 | Transportation expenses | 9\. Administrative and General Expenses | — | Non-major respondents only; Operation |
> | 935 | Maintenance of general plant | 9\. Administrative and General Expenses | — | Maintenance |
> | 935.1 | Maintenance of computer hardware | 9\. Administrative and General Expenses | — | Sub-account of [935](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-935>); Major respondents only; Maintenance |
> | 935.2 | Maintenance of computer software | 9\. Administrative and General Expenses | — | Sub-account of [935](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-935>); Major respondents only; Maintenance |
> | 935.3 | Maintenance of communication equipment | 9\. Administrative and General Expenses | — | Sub-account of [935](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-935>); Major respondents only; Maintenance |
