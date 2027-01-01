# FERC Form 2 Schedules and Accounts

This page lists the schedules and chart of accounts of FERC Form 2, and where the data for each is found in the raw data. It is generated from the compiled `ferc2_schedules.json` and `ferc2_accounts.json` files when the documentation is built. See [FERC charts of accounts and schedule indexes](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html#access-ferc-metadata>) to download them, and [FERC Form 2 -- Annual Report of Major Natural Gas Companies](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2.html>) for more about the form.

Every schedule and account has its own link target, so it can be linked to directly. The anchors are `#ferc2-schedule-<page>` and `#ferc2-account-<account>`, with any dots or underscores in the number written as hyphens.

## Schedules

Schedules are identified by the page number of the blank form on which they begin, as in the form's own list of schedules. The form has 84 schedules.

### Schedule 1: Identification

Respondent identification and corporate officer certification for the natural gas company: exact legal name, previous name and date of change, principal office address, contact person (name, title, address, telephone), whether the filing is an original or resubmission, the report date, and the certifying officer's attestation that the report conforms to the Uniform System of Accounts.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`corporate_officer_certification_001_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/corporate_officer_certification_001_duration>), [`identification_001_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/identification_001_duration>)
>
> **Raw DBF tables:** [`f2_001_ident_attsttn`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_001_ident_attsttn>), [`f2a_001_ident_attsttn`](<https://data.catalyst.coop/preview/ferc2_dbf/f2a_001_ident_attsttn>)

### Schedule 2: List of Schedules (Natural Gas Company)

The form's List of Schedules for natural gas companies (Pages 2-4), indexing every Form 2 schedule by title and reference page number, with a date-revised and remarks column in which the filer enters none, not applicable, or NA for schedules with no information. It carries no financial data of its own.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`list_of_schedules_002_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/list_of_schedules_002_duration>)
>
> **Raw DBF tables:** [`f2_002_list_schedules`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_002_list_schedules>), [`f2_002_list_schedules_a`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_002_list_schedules_a>), [`f2a_002_list_schedules`](<https://data.catalyst.coop/preview/ferc2_dbf/f2a_002_list_schedules>)

### Schedule 101: General Information

General corporate information: the officer with custody of the general books of account and where the books are kept, the state and date of incorporation (including any special law), whether the property was held by a receiver or trustee during the year, the type of gas utility service provided and the states served, any reorganization, merger or consolidation, and the number of employees.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`general_information_101_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/general_information_101_duration>)
>
> **Raw DBF tables:** [`f2_101_general_info`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_101_general_info>)

### Schedule 102: Control Over Respondent

Control over the respondent at year end: each corporation, partnership, business trust or similar organization that directly, indirectly, or jointly held control, with the type of control (M main parent, D direct, I indirect, J joint), state of incorporation, and percent of voting stock owned. Holding company chains and trustee details are given in footnotes.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`control_over_respondent_102_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/control_over_respondent_102_duration>), [`control_over_respondent_102_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/control_over_respondent_102_instant>)
>
> **Raw DBF tables:** [`f2_102_ctrl_over_resp`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_102_ctrl_over_resp>)

### Schedule 103: Corporations Controlled by Respondent

Corporations, business trusts, and similar organizations controlled directly or indirectly by the respondent at any time during the year: company name, type of control (D direct, I indirect, J joint), kind of business, percent of voting stock owned, and footnote references. Control is defined by the Uniform System of Accounts.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`corporations_controlled_by_respondent_103_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/corporations_controlled_by_respondent_103_duration>), [`corporations_controlled_by_respondent_103_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/corporations_controlled_by_respondent_103_instant>)
>
> **Raw DBF tables:** [`f2_103_co_ctrl_by_resp`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_103_co_ctrl_by_resp>)

### Schedule 107: Security Holders and Voting Powers

The ten security holders with the highest voting power at the most recent stock book closing: name, title and address, and the number of votes each could cast in total and by common stock, preferred stock, and other securities, with totals for all voting securities and the number of security holders. Trust particulars are given in footnotes.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`security_holders_and_voting_powers_107_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/security_holders_and_voting_powers_107_duration>), [`security_holders_and_voting_powers_107_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/security_holders_and_voting_powers_107_instant>), [`security_holders_and_voting_powers_sequence_107_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/security_holders_and_voting_powers_sequence_107_duration>), [`security_holders_and_voting_powers_sequence_107_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/security_holders_and_voting_powers_sequence_107_instant>)
>
> **Raw DBF tables:** [`f2_107_security_holder`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_107_security_holder>), [`f2_107_security_holder_a`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_107_security_holder_a>)

### Schedule 108: Important Changes During the Year

Narrative disclosure of important changes during the year, answered in numbered inquiries: franchise rights acquired or relinquished, acquisitions or mergers, purchases and sales of operating units, important leaseholds, important extensions or reductions of the transmission or distribution system, securities and obligations issued, contracts with officers and directors, wage scale changes, and regulatory proceedings and other significant events.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`important_changes_during_the_quarter_year_108_1_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/important_changes_during_the_quarter_year_108_1_duration>)
>
> **Raw DBF tables:** [`f2_108_important_changes`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_108_important_changes>)

### Schedule 110: Comparative Balance Sheet (Assets And Other Debits)

Comparative balance sheet, assets and other debits, at the end of the current year and the prior year-end, with a reference page for each line: utility plant (Accounts 101-106, 114), construction work in progress (107), accumulated provisions for depreciation, amortization and depletion (108, 110, 111, 115), nuclear fuel (120.1-120.6), other property and investments (121-128), current and accrued assets (131-174, including gas stored in Accounts 117.1-117.4 and 164.1-164.3), and deferred debits (181-190). The liabilities side is on Schedule 112.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`comparative_balance_sheet_assets_and_other_debits_110_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/comparative_balance_sheet_assets_and_other_debits_110_instant>), [`comparative_balance_sheet_liabilities_and_other_credits_110_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/comparative_balance_sheet_liabilities_and_other_credits_110_instant>)
>
> **Raw DBF tables:** [`f2_110_comp_bal_debit`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_110_comp_bal_debit>)
>
> **Accounts:** [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-101>), [101.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-101-1>), [102](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-102>), [103](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-103>), [104](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-104>), [105](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-105>), [105.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-105-1>), [106](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-106>), [107](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-107>), [108](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-108>), [111](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-111>), [114](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-114>), [115](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-115>), [116](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-116>), [117.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117-1>), [117.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117-2>), [117.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117-3>), [117.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117-4>), [121](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-121>), [122](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-122>), [123](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-123>), [123.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-123-1>), [124](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-124>), [125](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-125>), [126](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-126>), [128](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-128>), [131](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-131>), [132](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-132>), [133](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-133>), [134](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-134>), [135](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-135>), [136](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-136>), [141](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-141>), [142](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-142>), [143](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-143>), [144](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-144>), [145](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-145>), [146](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-146>), [151](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-151>), [152](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-152>), [153](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-153>), [154](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-154>), [155](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-155>), [156](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-156>), [163](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-163>), [164.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-164-1>), [164.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-164-2>), [164.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-164-3>), [165](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-165>), [166](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-166>), [167](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-167>), [171](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-171>), [172](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-172>), [173](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-173>), [174](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-174>), [175](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-175>), [176](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-176>), [181](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-181>), [182.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182-1>), [182.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182-2>), [182.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182-3>), [183.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-183-1>), [183.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-183-2>), [184](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-184>), [185](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-185>), [186](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-186>), [187](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-187>), [188](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-188>), [189](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-189>), [190](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-190>), [191](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-191>)
>
> **Form 1 accounts:** [120.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-1>), [120.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-2>), [120.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-3>), [120.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-4>), [120.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-5>), [120.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-120-6>), [127](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-127>), [157](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-157>), [158.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158-1>), [158.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-158-2>), [183](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-183>)

### Schedule 112: Comparative Balance Sheet (Liabilities and Other Credits)

Comparative balance sheet, liabilities and other credits, at the end of the current year and the prior year-end, with a reference page for each line: proprietary capital (Accounts 201-219), long-term debt (221-226), other noncurrent liabilities (227-230), current and accrued liabilities (231-245), and deferred credits (252-257, 281-283). Pairs with Schedule 110 (assets and other debits).

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f2_112_comp_bal_credit`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_112_comp_bal_credit>)
>
> **Accounts:** [201](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-201>), [202](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-202>), [203](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-203>), [204](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-204>), [205](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-205>), [206](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-206>), [207](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-207>), [208](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-208>), [209](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-209>), [210](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-210>), [211](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-211>), [212](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-212>), [213](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-213>), [214](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-214>), [215](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-215>), [216](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-216>), [216.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-216-1>), [217](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-217>), [219](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-219>), [221](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-221>), [222](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-222>), [223](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-223>), [224](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-224>), [225](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-225>), [226](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-226>), [227](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-227>), [228.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-228-1>), [228.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-228-2>), [228.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-228-3>), [228.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-228-4>), [229](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-229>), [230](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-230>), [231](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-231>), [232](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-232>), [233](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-233>), [234](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-234>), [235](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-235>), [236](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-236>), [237](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-237>), [238](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-238>), [239](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-239>), [240](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-240>), [241](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-241>), [242](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-242>), [243](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-243>), [244](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-244>), [245](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-245>), [252](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-252>), [253](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-253>), [254](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-254>), [255](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-255>), [256](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-256>), [257](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-257>), [281](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-281>), [282](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-282>), [283](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-283>)
>
> **Form 1 accounts:** [215.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-215-1>)

### Schedule 114: Statement of Income for the Year

Statement of income for the year (and by quarter in quarterly filings), in total and by electric, gas, and other utility function: gas operating revenues (Account 400 and revenue accounts), operation and maintenance expenses, depreciation, depletion and amortization (403-407), taxes (408.1-411), other income and deductions (415-421), interest charges (427-431), extraordinary items, and net income, with reference pages to the supporting schedules.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`statement_of_income_114_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/statement_of_income_114_duration>)
>
> **Raw DBF tables:** [`f2_114_stmt_income`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_114_stmt_income>)
>
> **Accounts:** [400](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-400>), [401](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-401>), [402](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-402>), [403](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-403>), [403.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-403-1>), [404.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404-1>), [404.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404-2>), [404.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404-3>), [405](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-405>), [406](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-406>), [407.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-407-1>), [407.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-407-2>), [407.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-407-3>), [407.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-407-4>), [408.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-408-1>), [408.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-408-2>), [409.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-409-1>), [409.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-409-2>), [409.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-409-3>), [410.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-410-1>), [410.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-410-2>), [411.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-1>), [411.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-2>), [411.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-4>), [411.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-5>), [411.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-6>), [411.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-7>), [411.10](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-10>), [412](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-412>), [413](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-413>), [414](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-414>), [415](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-415>), [416](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-416>), [417](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-417>), [417.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-417-1>), [418](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-418>), [418.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-418-1>), [419](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-419>), [419.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-419-1>), [420](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-420>), [421](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-421>), [421.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-421-1>), [421.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-421-2>), [425](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-425>), [426.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426-1>), [426.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426-2>), [426.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426-3>), [426.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426-4>), [426.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426-5>), [427](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-427>), [428](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-428>), [428.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-428-1>), [429](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-429>), [429.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-429-1>), [430](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-430>), [431](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-431>), [432](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-432>), [434](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-434>), [435](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-435>)
>
> **Form 1 accounts:** [411.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-8>), [411.9](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-411-9>)

### Schedule 117: Statement of Accumulated Comprehensive Income and Hedging Activities

Statement of accumulated comprehensive income and hedging activities for the year to date, net of tax: unrealized gains and losses on available-for-sale securities, minimum pension liability adjustments, foreign currency hedges, other adjustments, interest rate swap and other cash flow hedges, totals recorded in Account 219, and the link to net income and comprehensive income. Fair value hedges are explained in a footnote.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`statement_of_accumulated_other_comprehensive_income_and_hedging_activities_117_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/statement_of_accumulated_other_comprehensive_income_and_hedging_activities_117_duration>), [`statement_of_accumulated_other_comprehensive_income_and_hedging_activities_117_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/statement_of_accumulated_other_comprehensive_income_and_hedging_activities_117_instant>)
>
> **Raw DBF tables:** [`f2_117_cmpinc_hedge`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_117_cmpinc_hedge>), [`f2_117_cmpinc_hedge_a`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_117_cmpinc_hedge_a>)
>
> **Accounts:** [219](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-219>)

### Schedule 118: Statement of Retained Earnings for the Year

Statement of retained earnings for the year: beginning balances, credits and debits to unappropriated retained earnings (Accounts 433 and 436-439), appropriations (Accounts 215, 215.1), unappropriated undistributed subsidiary earnings (Account 216.1, with Account 418.1 equity earnings), dividends declared by class of stock, adjustments to opening balances, and ending balances for the current and previous periods.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`retained_earnings_118_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/retained_earnings_118_duration>), [`retained_earnings_118_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/retained_earnings_118_instant>), [`retained_earnings_adjustments_to_retained_earnings_118_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/retained_earnings_adjustments_to_retained_earnings_118_duration>), [`retained_earnings_appropriations_of_retained_earnings_118_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/retained_earnings_appropriations_of_retained_earnings_118_duration>), [`retained_earnings_common_stock_118_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/retained_earnings_common_stock_118_duration>), [`retained_earnings_preferred_stock_118_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/retained_earnings_preferred_stock_118_duration>), [`retained_earnings_unappropriated_undistributed_subsidiary_earnings_118_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/retained_earnings_unappropriated_undistributed_subsidiary_earnings_118_duration>)
>
> **Raw DBF tables:** [`f2_118_stmnt_ret_earn`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_118_stmnt_ret_earn>)
>
> **Accounts:** [215](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-215>), [216](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-216>), [216.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-216-1>), [418.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-418-1>), [433](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-433>), [436](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-436>), [437](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-437>), [438](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-438>), [439](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-439>)
>
> **Form 1 accounts:** [215.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html#ferc1-account-215-1>)

### Schedule 120: Statement of Cash Flows

Statement of cash flows for the year to date: cash flows from operating activities (net income, noncash charges and credits to income, changes in operating assets and liabilities), investing activities (gas plant construction and acquisition, investments, proceeds from disposals) and financing activities (debt and stock issuance and retirement, dividends), with the net change in cash and cash equivalents reconciled to the balance sheet. Current and previous year-to-date columns.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`statement_of_cash_flows_120_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/statement_of_cash_flows_120_duration>), [`statement_of_cash_flows_120_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/statement_of_cash_flows_120_instant>), [`statement_of_cash_flows_cash_provided_by_outside_sources_120_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/statement_of_cash_flows_cash_provided_by_outside_sources_120_duration>), [`statement_of_cash_flows_noncash_adjustments_to_cash_flows_from_operating_activities_120_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/statement_of_cash_flows_noncash_adjustments_to_cash_flows_from_operating_activities_120_duration>), [`statement_of_cash_flows_other_adjustments_from_financing_activities_120_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/statement_of_cash_flows_other_adjustments_from_financing_activities_120_duration>), [`statement_of_cash_flows_other_adjustments_from_investing_activities_120_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/statement_of_cash_flows_other_adjustments_from_investing_activities_120_duration>), [`statement_of_cash_flows_other_adjustments_from_operating_activities_120_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/statement_of_cash_flows_other_adjustments_from_operating_activities_120_duration>), [`statement_of_cash_flows_other_cash_outflows_for_plant_120_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/statement_of_cash_flows_other_cash_outflows_for_plant_120_duration>), [`statement_of_cash_flows_other_payment_for_retirement_to_financing_acitivities_120_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/statement_of_cash_flows_other_payment_for_retirement_to_financing_acitivities_120_duration>)
>
> **Raw DBF tables:** [`f2_120_stmnt_cash_flow`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_120_stmnt_cash_flow>)

### Schedule 122.1: Notes to Financial Statements

Notes to financial statements: disclosures on the balance sheet, income statement, retained earnings statement and cash flow statement, at the same level of detail required for general purpose financial statements, including significant contingent assets and liabilities, IRS actions on income taxes, dividends in arrears on cumulative preferred stock, accounting policy changes, and other required disclosures.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`notes_to_financial_statements_122_1_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/notes_to_financial_statements_122_1_duration>)
>
> **Raw DBF tables:** [`f2_122_note_fin_stmnt`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_122_note_fin_stmnt>)
>
> **Accounts:** [189](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-189>)

### Schedule 200: Summary of Utility Plant and Accumulated Provisions for Depreciation, Amortization, and Depletion

Summary of utility plant and the accumulated provisions for depreciation, amortization and depletion for the current quarter or year, split by function: total company, electric, gas, other, and common. Covers plant in service, plant leased to others, plant held for future use, construction work in progress, and acquisition adjustments, with the accumulated provisions that offset them (Accounts 101-103, 106, 107, 108 and related).

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`summary_of_utility_plant_and_accumulated_provisions_for_depreciation_amortization_and_depletion_200_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/summary_of_utility_plant_and_accumulated_provisions_for_depreciation_amortization_and_depletion_200_instant>)
>
> **Raw DBF tables:** [`f2_200_sum_util_plant`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_200_sum_util_plant>)
>
> **Accounts:** [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-101>), [102](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-102>), [103](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-103>), [106](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-106>), [107](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-107>), [108](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-108>)

### Schedule 204: Gas Plant in Service

Original cost of gas plant in service by prescribed plant account, covering Account 101 (Gas Plant in Service, classified), 102 (purchased or sold), 103 (experimental, unclassified) and 106 (completed construction not classified). Organized into intangible plant (301-303), production and gathering plant, products extraction, underground storage, other storage, transmission, distribution, and general plant accounts (through 399), each with beginning balance, additions, retirements, adjustments, transfers and ending balance.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`gas_plant_in_services_204_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_plant_in_services_204_duration>), [`gas_plant_in_services_204_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_plant_in_services_204_instant>)
>
> **Raw DBF tables:** [`f2_204_gas_plant_in_srv`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_204_gas_plant_in_srv>)
>
> **Accounts:** [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-101>), [102](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-102>), [103](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-103>), [106](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-106>), [399](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-399>)

### Schedule 210: Gas Plant in Service and Accumulated Provision for Depreciation by Function

Gas plant in service and the accumulated provision for depreciation, depletion and amortization by function, reported as end-of-quarter balances (columns for plant in service and accumulated depreciation balances, one row per functional line). Present only in the DBF-derived database (reports through 2020) and has no XBRL equivalent.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f2_210_plant_in_svc`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_210_plant_in_svc>)
>
> **Accounts:** [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-101>), [102](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-102>), [106](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-106>)

### Schedule 211: General Information on Plant and Operations

Free-text general information on plant and operations in the Form 2-A (non-major natural gas company) filing. Present only in the DBF-derived database (reports through 2020) and has no XBRL equivalent.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f2a_211_gen_info_plant_op`](<https://data.catalyst.coop/preview/ferc2_dbf/f2a_211_gen_info_plant_op>)

### Schedule 212: Gas Property and Capacity Leased from Others

Gas property and capacity leased from others for gas operations, for leases whose average annual payment over the initial term exceeds $500,000: lessor name and whether it is an associated company, a description of the leased property or capacity, and lease payments for the current year, with a total.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`gas_property_and_capacity_leased_from_others_212_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_property_and_capacity_leased_from_others_212_duration>), [`gas_property_and_capacity_leased_from_others_totals_212_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_property_and_capacity_leased_from_others_totals_212_duration>)
>
> **Raw DBF tables:** [`f2_212_prop_cap_lease_from`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_212_prop_cap_lease_from>)

### Schedule 213: Gas Property and Capacity Leased to Others

Gas property and capacity leased to others for gas operations, for leases whose average annual income over the initial term exceeds $500,000: lessee name and whether it is an associated company, a description of each facility or leased capacity classified as gas plant in service, and lease payments received for the year, with a total.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`gas_property_and_capacity_leased_to_others_213_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_property_and_capacity_leased_to_others_213_duration>), [`gas_property_and_capacity_leased_to_others_totals_213_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_property_and_capacity_leased_to_others_totals_213_duration>)
>
> **Raw DBF tables:** [`f2_213_prop_cap_lease_to`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_213_prop_cap_lease_to>)

### Schedule 214: Gas Plant Held for Future Use

Gas plant held for future use (Account 105): each property with original cost of $1,000,000 or more, listed with description and location, the date originally included in the account, the date expected to enter utility service, and the balance at end of year. Smaller items are grouped, and for property previously used in operations the dates utility use was discontinued and cost transferred to Account 105 are also given.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`gas_plant_held_for_future_use_214_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_plant_held_for_future_use_214_duration>), [`gas_plant_held_for_future_use_214_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_plant_held_for_future_use_214_instant>), [`gas_plant_held_for_future_use_totals_214_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_plant_held_for_future_use_totals_214_instant>)
>
> **Raw DBF tables:** [`f2_214_gas_held_future`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_214_gas_held_future>)
>
> **Accounts:** [104](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-104>), [105](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-105>)

### Schedule 216: Construction Work in Progress-Gas

Construction work in progress for gas plant (Account 107): description of each project in process of construction, its balance at end of year, and the estimated additional cost of the project. Research, development and demonstration projects are listed last, and minor projects (under $1,000,000) may be grouped.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`construction_work_in_progress_gas_216_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/construction_work_in_progress_gas_216_instant>), [`construction_work_in_progress_gas_details_216_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/construction_work_in_progress_gas_details_216_duration>), [`construction_work_in_progress_gas_details_216_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/construction_work_in_progress_gas_details_216_instant>)
>
> **Raw DBF tables:** [`f2_216_const_work_gas`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_216_const_work_gas>)
>
> **Accounts:** [107](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-107>)

### Schedule 217: Non-Traditional Rate Treatment Afforded New Projects

Non-traditional rate treatment afforded new projects under the Commission's Certificate Policy Statement for interstate pipelines: each facility granted such treatment, the CP docket number, the type of rate treatment approved (for example incremental or at risk), and the related amounts in gas plant in service (Account 101), accumulated depreciation (Account 108), and associated accounts such as accumulated deferred income taxes (190, 281-283) and depreciation expense.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`non_traditional_rate_treatment_afforded_new_projects_217_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/non_traditional_rate_treatment_afforded_new_projects_217_duration>), [`non_traditional_rate_treatment_afforded_new_projects_217_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/non_traditional_rate_treatment_afforded_new_projects_217_instant>), [`non_traditional_rate_treatment_afforded_new_projects_totals_217_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/non_traditional_rate_treatment_afforded_new_projects_totals_217_duration>), [`non_traditional_rate_treatment_afforded_new_projects_totals_217_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/non_traditional_rate_treatment_afforded_new_projects_totals_217_instant>)
>
> **Raw DBF tables:** [`f2_217_nontradrate_newproj`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_217_nontradrate_newproj>)
>
> **Accounts:** [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-101>), [108](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-108>), [190](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-190>), [281](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-281>), [282](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-282>), [283](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-283>), [401](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-401>)

### Schedule 218: General Description of Construction Overhead Procedure

Description of construction overhead procedures: for each overhead, the nature of work covered, the procedure for determining the amount capitalized, the method of distribution to construction jobs, whether rates differ by type of construction, and whether overhead is directly or indirectly assigned. Also shows the computation of allowance for funds used during construction (AFUDC) rates under Gas Plant Instruction 3(17): average short-term debt, short-term interest, long-term debt, preferred stock, and common equity with capitalization ratios and cost rates.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`general_description_of_construction_overhead_procedure_rate_218_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/general_description_of_construction_overhead_procedure_rate_218_instant>), [`general_description_of_construction_overhead_procedure_table_218_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/general_description_of_construction_overhead_procedure_table_218_duration>), [`general_description_of_construction_overhead_procedure_table_218_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/general_description_of_construction_overhead_procedure_table_218_instant>)
>
> **Raw DBF tables:** [`f2_218_oh_formula_cmpnts`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_218_oh_formula_cmpnts>), [`f2_218_oh_general`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_218_oh_general>), [`f2_218_oh_rates`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_218_oh_rates>)

### Schedule 219: Accumulated Provision for Depreciation of Gas Utility Plant

Accumulated provision for depreciation of gas utility plant (Account 108): beginning balance, depreciation provisions for the year (Accounts 403, 403.1 and related), net charges for plant retired, cost of removal, salvage and other adjustments, and the ending balance, in total and for gas plant in service, plant held for future use (Account 105) and plant leased to others (Account 104), followed by a breakdown by functional classification. Explains differences from retirements on Schedule 204.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`accumulated_provision_for_depreciation_of_gas_utility_plant_account_108_other_accounts_219_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_provision_for_depreciation_of_gas_utility_plant_account_108_other_accounts_219_duration>), [`accumulated_provision_for_depreciation_of_gas_utility_plant_account_108_other_debit_or_credit_items_219_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_provision_for_depreciation_of_gas_utility_plant_account_108_other_debit_or_credit_items_219_duration>), [`accumulated_provision_for_depreciation_of_gas_utility_plant_account_108_section_a_219_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_provision_for_depreciation_of_gas_utility_plant_account_108_section_a_219_duration>), [`accumulated_provision_for_depreciation_of_gas_utility_plant_account_108_section_a_219_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_provision_for_depreciation_of_gas_utility_plant_account_108_section_a_219_instant>), [`accumulated_provision_for_depreciation_of_gas_utility_plant_account_108_section_b_219_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_provision_for_depreciation_of_gas_utility_plant_account_108_section_b_219_instant>)
>
> **Raw DBF tables:** [`f2_219_depr_util_plant`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_219_depr_util_plant>)
>
> **Accounts:** [108](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-108>), [403](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-403>), [403.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-403-1>), [413](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-413>)

### Schedule 220: Gas Stored

Gas stored (Accounts 117.1-117.4 and 164.1-164.3) in dekatherms and dollars: base gas, system balancing gas, other noncurrent gas, gas owed to system gas, current gas (Account 164.1), and liquefied natural gas held for processing and for storage (164.2, 164.3), showing beginning balance, gas received and delivered, adjustments, encroachments on base gas, and the ending balance, with the basis for current and noncurrent segregation and the storage accounting method in footnotes.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`gas_stored_220_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_stored_220_duration>), [`gas_stored_220_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_stored_220_instant>)
>
> **Raw DBF tables:** [`f2_220_gas_stored`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_220_gas_stored>)
>
> **Accounts:** [117.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117-1>), [117.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117-2>), [117.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117-3>), [117.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117-4>), [164.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-164-1>), [164.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-164-2>), [164.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-164-3>)

### Schedule 222: Investments

Investments in Accounts 123 (investments in associated companies), 124 (other investments), and 136 (temporary cash investments), listed under each account by security: description (issuer, class and series, principal amount, interest rate), whether pledged, date acquired and matured, book cost at beginning of year, purchases, sales and other changes, and ending book cost, plus revenue and gain or loss. Minor investments are grouped.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`investments_account_123_124_and_136_222_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_account_123_124_and_136_222_duration>), [`investments_account_123_124_and_136_222_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_account_123_124_and_136_222_instant>), [`investments_account_123_124_and_136_totals_222_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_account_123_124_and_136_totals_222_duration>), [`investments_account_123_124_and_136_totals_222_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_account_123_124_and_136_totals_222_instant>), [`investments_in_associated_companies_account_123_222_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_in_associated_companies_account_123_222_duration>), [`investments_in_associated_companies_account_123_222_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_in_associated_companies_account_123_222_instant>), [`investments_in_associated_companies_account_123_totals_222_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_in_associated_companies_account_123_totals_222_duration>), [`investments_in_associated_companies_account_123_totals_222_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_in_associated_companies_account_123_totals_222_instant>), [`investments_in_other_investments_account_124_222_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_in_other_investments_account_124_222_duration>), [`investments_in_other_investments_account_124_222_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_in_other_investments_account_124_222_instant>), [`investments_in_other_investments_account_124_totals_222_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_in_other_investments_account_124_totals_222_duration>), [`investments_in_other_investments_account_124_totals_222_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_in_other_investments_account_124_totals_222_instant>), [`temporary_cash_investments_account_136_222_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/temporary_cash_investments_account_136_222_duration>), [`temporary_cash_investments_account_136_222_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/temporary_cash_investments_account_136_222_instant>), [`temporary_cash_investments_account_136_totals_222_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/temporary_cash_investments_account_136_totals_222_duration>), [`temporary_cash_investments_account_136_totals_222_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/temporary_cash_investments_account_136_totals_222_instant>)
>
> **Raw DBF tables:** [`f2_222_investments`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_222_investments>)
>
> **Accounts:** [123](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-123>), [124](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-124>), [136](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-136>), [145](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-145>), [146](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-146>)

### Schedule 224: Investments In Subsidiary Companies

Investments in subsidiary companies (Account 123.1), listed by subsidiary: securities owned (with date acquired and maturity), investment advances (notes and open accounts subject to repayment), and equity in undistributed subsidiary earnings (including Account 418.1 equity earnings), with amounts at beginning of year, revenues, disposals, and ending balance. Each company is sub-totaled.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`investments_in_subsidiary_companies_account_123_1_224_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_in_subsidiary_companies_account_123_1_224_duration>), [`investments_in_subsidiary_companies_account_123_1_224_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_in_subsidiary_companies_account_123_1_224_instant>), [`investments_in_subsidiary_companies_account_123_1_totals_224_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_in_subsidiary_companies_account_123_1_totals_224_duration>), [`investments_in_subsidiary_companies_account_123_1_totals_224_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/investments_in_subsidiary_companies_account_123_1_totals_224_instant>)
>
> **Raw DBF tables:** [`f2_224_123_1_total`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_224_123_1_total>), [`f2_224_subsid_invest`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_224_subsid_invest>)
>
> **Accounts:** [123.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-123-1>), [418.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-418-1>)

### Schedule 230a: Prepayments

Prepayments (Account 165) at end of year by nature of payment: prepaid insurance, prepaid rents, prepaid taxes, prepaid interest, and miscellaneous prepayments, with balances. The same form page also holds extraordinary property losses (Account 182.1) and unrecovered plant and regulatory study costs (Account 182.2), reported on 230b and 230c.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`prepayments_account_165_230a_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/prepayments_account_165_230a_instant>)
>
> **Raw DBF tables:** [`f2_230_prepayments`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_230_prepayments>)
>
> **Accounts:** [165](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-165>), [182.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182-1>), [182.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182-2>)

### Schedule 230b: Extraordinary Property Losses

Extraordinary property losses (Account 182.1): description of each loss including the date of loss, the date of Commission authorization to use the account and the amortization period, with the balance at beginning of year, losses recognized during the year, the account written off to, and the balance at end of year.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`extraordinary_property_losses_account_182_1_230b_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/extraordinary_property_losses_account_182_1_230b_duration>), [`extraordinary_property_losses_account_182_1_230b_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/extraordinary_property_losses_account_182_1_230b_instant>), [`extraordinary_property_losses_account_182_1_totals_230b_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/extraordinary_property_losses_account_182_1_totals_230b_duration>), [`extraordinary_property_losses_account_182_1_totals_230b_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/extraordinary_property_losses_account_182_1_totals_230b_instant>)
>
> **Raw DBF tables:** [`f2_230_extra_losses`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_230_extra_losses>)
>
> **Accounts:** [165](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-165>), [182.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182-1>), [182.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182-2>)

### Schedule 230c: Unrecovered Plant And Regulatory Study Costs

Unrecovered plant and regulatory study costs (Account 182.2): description of each item including the date of Commission authorization and the amortization period, with the balance at beginning of year, amounts recognized during the year, the account written off to, and the balance at end of year.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`unrecovered_plant_and_regulatory_study_costs_account_182_2_230c_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/unrecovered_plant_and_regulatory_study_costs_account_182_2_230c_duration>), [`unrecovered_plant_and_regulatory_study_costs_account_182_2_230c_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/unrecovered_plant_and_regulatory_study_costs_account_182_2_230c_instant>), [`unrecovered_plant_and_regulatory_study_costs_account_182_2_totals_230c_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/unrecovered_plant_and_regulatory_study_costs_account_182_2_totals_230c_duration>), [`unrecovered_plant_and_regulatory_study_costs_account_182_2_totals_230c_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/unrecovered_plant_and_regulatory_study_costs_account_182_2_totals_230c_instant>)
>
> **Raw DBF tables:** [`f2_230_unrec_costs`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_230_unrec_costs>)
>
> **Accounts:** [165](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-165>), [182.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182-1>), [182.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182-2>)

### Schedule 232: Other Regulatory Assets

Other regulatory assets (Account 182.3) created through ratemaking actions, listed by description and purpose with the amortization period and the regulatory citation (Commission order, state order, or court decision) authorizing each: balance at beginning of period, debits, credits (with the account charged), and balance at end of period. Minor items (under 5 percent of the balance or $250,000, whichever is less) may be grouped, and deferred regulatory commission expenses reported on Schedule 350 are shown separately.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`other_regulatory_assets_account_182_3_232_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_regulatory_assets_account_182_3_232_duration>), [`other_regulatory_assets_account_182_3_232_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_regulatory_assets_account_182_3_232_instant>), [`other_regulatory_assets_account_182_3_totals_232_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_regulatory_assets_account_182_3_totals_232_duration>), [`other_regulatory_assets_account_182_3_totals_232_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_regulatory_assets_account_182_3_totals_232_instant>)
>
> **Raw DBF tables:** [`f2_232_othr_reg_assets`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_232_othr_reg_assets>)
>
> **Accounts:** [182.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182-3>)

### Schedule 233: Miscellaneous Deferred Debits

Miscellaneous deferred debits (Account 186) itemized by description with the amortization period: balance at beginning of year (excluding miscellaneous work in progress), debits, credits (with the account credited and amount), and balance at end of year. Minor items under $250,000 may be grouped by class.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`miscellaneous_deferred_debits_account_186_233_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/miscellaneous_deferred_debits_account_186_233_duration>), [`miscellaneous_deferred_debits_account_186_233_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/miscellaneous_deferred_debits_account_186_233_instant>), [`miscellaneous_deferred_debits_account_186_totals_233_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/miscellaneous_deferred_debits_account_186_totals_233_duration>), [`miscellaneous_deferred_debits_account_186_totals_233_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/miscellaneous_deferred_debits_account_186_totals_233_instant>)
>
> **Raw DBF tables:** [`f2_233_misc_dfrrd_db`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_233_misc_dfrrd_db>)
>
> **Accounts:** [186](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-186>)

### Schedule 234: Accumulated Deferred Income Taxes

Accumulated deferred income taxes (Account 190) by account subdivision for electric, gas, and other functions: balance at beginning of year, amounts debited to Account 410.1 and credited to Account 411.1 (utility operating income) and to Accounts 410.2 and 411.2 (other income and deductions), adjustments with the accounts debited and credited, and balance at end of year. A footnote summarizes the type and amount of deferred taxes that could be included in jurisdictional recourse rates.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`accumulated_deferred_income_taxes_account_190_classified_by_business_activities_234_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_deferred_income_taxes_account_190_classified_by_business_activities_234_duration>), [`accumulated_deferred_income_taxes_account_190_classified_by_business_activities_234_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_deferred_income_taxes_account_190_classified_by_business_activities_234_instant>), [`accumulated_deferred_income_taxes_account_190_classified_by_tax_types_234_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_deferred_income_taxes_account_190_classified_by_tax_types_234_duration>), [`accumulated_deferred_income_taxes_account_190_classified_by_tax_types_234_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_deferred_income_taxes_account_190_classified_by_tax_types_234_instant>)
>
> **Raw DBF tables:** [`f2_234_accum_dfrrd_tax`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_234_accum_dfrrd_tax>)
>
> **Accounts:** [190](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-190>), [410.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-410-1>), [410.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-410-2>), [411.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-1>), [411.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-2>)

### Schedule 250: Capital Stock

Common and preferred capital stock at year end (Accounts 201 and 204; reacquired stock in Account 217): class and series of stock and name of stock exchange, shares authorized, par or stated value, call price, shares and amounts outstanding per the balance sheet, and shares and amounts held by the respondent as reacquired stock or in sinking and other funds, with separate totals for common and preferred stock and dividend rates for preferred.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`capital_stock_accounts_201_and_204_250_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_accounts_201_and_204_250_duration>), [`capital_stock_accounts_201_and_204_250_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_accounts_201_and_204_250_instant>), [`capital_stock_accounts_201_and_204_totals_250_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_accounts_201_and_204_totals_250_instant>), [`capital_stock_common_stock_account_201_250_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_common_stock_account_201_250_duration>), [`capital_stock_common_stock_account_201_250_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_common_stock_account_201_250_instant>), [`capital_stock_common_stock_account_201_totals_250_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_common_stock_account_201_totals_250_instant>), [`capital_stock_preferred_stock_account_204_250_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_preferred_stock_account_204_250_duration>), [`capital_stock_preferred_stock_account_204_250_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_preferred_stock_account_204_250_instant>), [`capital_stock_preferred_stock_account_204_totals_250_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_preferred_stock_account_204_totals_250_instant>)
>
> **Raw DBF tables:** [`f2_250_capital_stock`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_250_capital_stock>), [`f2a_250_capital_stock`](<https://data.catalyst.coop/preview/ferc2_dbf/f2a_250_capital_stock>), [`f2a_250_long_term_debt`](<https://data.catalyst.coop/preview/ferc2_dbf/f2a_250_long_term_debt>)
>
> **Accounts:** [201](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-201>), [204](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-204>), [217](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-217>)

### Schedule 252: Capital Stock Subscribed, Capital Stock Liability for Conversion, Premium on Capital Stock, and Installments Received on Capital Stock

Capital stock subscribed (Accounts 202 common, 205 preferred), capital stock liability for conversion (203 common, 206 preferred), premium on capital stock (207), and installments received on capital stock (212): for each account the amounts and number of shares applying to each class and series of stock, with the subscription price and balance due for subscribed stock and a footnote describing any conversion liability.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`capital_stock_common_stock_converted_account_203_252_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_common_stock_converted_account_203_252_duration>), [`capital_stock_common_stock_converted_account_203_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_common_stock_converted_account_203_252_instant>), [`capital_stock_common_stock_converted_account_203_totals_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_common_stock_converted_account_203_totals_252_instant>), [`capital_stock_common_stock_subscribed_account_202_252_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_common_stock_subscribed_account_202_252_duration>), [`capital_stock_common_stock_subscribed_account_202_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_common_stock_subscribed_account_202_252_instant>), [`capital_stock_common_stock_subscribed_account_202_totals_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_common_stock_subscribed_account_202_totals_252_instant>), [`capital_stock_installments_on_capital_stock_account_212_252_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_installments_on_capital_stock_account_212_252_duration>), [`capital_stock_installments_on_capital_stock_account_212_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_installments_on_capital_stock_account_212_252_instant>), [`capital_stock_installments_on_capital_stock_account_212_totals_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_installments_on_capital_stock_account_212_totals_252_instant>), [`capital_stock_preferred_stock_liability_for_conversion_account_206_252_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_preferred_stock_liability_for_conversion_account_206_252_duration>), [`capital_stock_preferred_stock_liability_for_conversion_account_206_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_preferred_stock_liability_for_conversion_account_206_252_instant>), [`capital_stock_preferred_stock_liability_for_conversion_account_206_totals_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_preferred_stock_liability_for_conversion_account_206_totals_252_instant>), [`capital_stock_preferred_stock_subscribed_account_205_252_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_preferred_stock_subscribed_account_205_252_duration>), [`capital_stock_preferred_stock_subscribed_account_205_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_preferred_stock_subscribed_account_205_252_instant>), [`capital_stock_preferred_stock_subscribed_account_205_totals_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_preferred_stock_subscribed_account_205_totals_252_instant>), [`capital_stock_premium_on_capital_stock_account_207_252_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_premium_on_capital_stock_account_207_252_duration>), [`capital_stock_premium_on_capital_stock_account_207_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_premium_on_capital_stock_account_207_252_instant>), [`capital_stock_premium_on_capital_stock_account_207_totals_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_premium_on_capital_stock_account_207_totals_252_instant>), [`capital_stock_subscribed_liability_for_conversion_premium_on_and_installments_recieved_on_accts_202_203_205_206_207_and_212_252_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_subscribed_liability_for_conversion_premium_on_and_installments_recieved_on_accts_202_203_205_206_207_and_212_252_duration>), [`capital_stock_subscribed_liability_for_conversion_premium_on_and_installments_recieved_on_accts_202_203_205_206_207_and_212_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_subscribed_liability_for_conversion_premium_on_and_installments_recieved_on_accts_202_203_205_206_207_and_212_252_instant>), [`capital_stock_subscribed_liability_for_conversion_premium_on_and_installments_recieved_on_accts_202_203_205_206_207_and_212_totals_252_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_subscribed_liability_for_conversion_premium_on_and_installments_recieved_on_accts_202_203_205_206_207_and_212_totals_252_instant>)
>
> **Raw DBF tables:** [`f2_252_cap_stock`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_252_cap_stock>)
>
> **Accounts:** [202](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-202>), [203](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-203>), [205](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-205>), [206](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-206>), [207](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-207>), [212](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-212>)

### Schedule 253: Other Paid-In Capital

Other paid-in capital by account, each with beginning balance, changes, and ending balance reconciled to the balance sheet (Schedule 112): donations received from stockholders (Account 208), reduction in par or stated value of capital stock (209), gain on resale or cancellation of reacquired capital stock (210), and miscellaneous paid-in capital (211). Changes in each account are explained with the accounting entries.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`other_paid_in_capital_accounts_208_211_253_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_paid_in_capital_accounts_208_211_253_duration>), [`other_paid_in_capital_accounts_208_211_donations_received_from_stockholders_253_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_paid_in_capital_accounts_208_211_donations_received_from_stockholders_253_duration>), [`other_paid_in_capital_accounts_208_211_miscellaneous_paid_in_capital_253_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_paid_in_capital_accounts_208_211_miscellaneous_paid_in_capital_253_duration>), [`other_paid_in_capital_accounts_208_211_reduction_in_par_or_stated_value_of_capital_stock_253_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_paid_in_capital_accounts_208_211_reduction_in_par_or_stated_value_of_capital_stock_253_duration>), [`other_paid_in_capital_accounts_208_211_required_capital_stock_253_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_paid_in_capital_accounts_208_211_required_capital_stock_253_duration>), [`other_paid_in_capital_accounts_208_211_total_253_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_paid_in_capital_accounts_208_211_total_253_duration>), [`other_paid_in_capital_accounts_208_211_total_253_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_paid_in_capital_accounts_208_211_total_253_instant>)
>
> **Raw DBF tables:** [`f2_253_other_capital`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_253_other_capital>)
>
> **Accounts:** [208](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-208>), [209](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-209>), [210](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-210>), [211](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-211>)

### Schedule 254: Discount on Capital Stock

Unamortized discount on capital stock (Account 213) and capital stock issuance expense (Account 214) by class and series.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`capital_stock_expense_account_214_254_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_expense_account_214_254_duration>), [`capital_stock_expense_account_214_254_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_expense_account_214_254_instant>), [`capital_stock_expense_account_214_totals_254_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/capital_stock_expense_account_214_totals_254_instant>), [`discount_on_capital_stock_account_213_254_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/discount_on_capital_stock_account_213_254_duration>), [`discount_on_capital_stock_account_213_254_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/discount_on_capital_stock_account_213_254_instant>), [`discount_on_capital_stock_account_213_totals_254_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/discount_on_capital_stock_account_213_totals_254_instant>)
>
> **Raw DBF tables:** [`f2_254_cap_stk_expense`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_254_cap_stk_expense>), [`f2_254_discount_cap_stk`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_254_discount_cap_stk>)
>
> **Accounts:** [213](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-213>), [214](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-214>)

### Schedule 255.1: Securities Issued Or Assumed And Securities Refunded Or Retired During The Year

Supplemental statement describing security financing and refinancing transactions during the year: securities issued or assumed and securities refunded or retired, identified by Commission authorization numbers and dates, with the full accounting for the principal, par or stated value of each class and series and for premiums, discounts, expenses, and gains or losses, including unamortized amounts on securities retired or refunded. Free-text.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`securities_issued_or_assumed_and_securities_refunded_or_retired_during_the_year_255_1_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/securities_issued_or_assumed_and_securities_refunded_or_retired_during_the_year_255_1_duration>)
>
> **Raw DBF tables:** [`f2_255_securities`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_255_securities>)

### Schedule 256: Long-Term Debt

Long-term debt in Accounts 221 (bonds), 222 (reacquired bonds), 223 (advances from associated companies) and 224 (other long-term debt), by class and series of obligation and name of stock exchange: nominal date of issue, date of maturity, amount outstanding, interest rate and interest for the year (Accounts 427 and 430), and amounts held by the respondent. Advances from associated companies are split into notes and open accounts, and receivers' certificates show the court and order date.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`long_term_debt_accounts_221_222_223_and_224_256_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_accounts_221_222_223_and_224_256_duration>), [`long_term_debt_accounts_221_222_223_and_224_256_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_accounts_221_222_223_and_224_256_instant>), [`long_term_debt_accounts_221_222_223_and_224_totals_256_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_accounts_221_222_223_and_224_totals_256_duration>), [`long_term_debt_accounts_221_222_223_and_224_totals_256_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_accounts_221_222_223_and_224_totals_256_instant>), [`long_term_debt_advances_from_associated_companies_223_256_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_advances_from_associated_companies_223_256_duration>), [`long_term_debt_advances_from_associated_companies_223_256_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_advances_from_associated_companies_223_256_instant>), [`long_term_debt_advances_from_associated_companies_223_totals_256_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_advances_from_associated_companies_223_totals_256_duration>), [`long_term_debt_advances_from_associated_companies_223_totals_256_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_advances_from_associated_companies_223_totals_256_instant>), [`long_term_debt_bonds_221_256_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_bonds_221_256_duration>), [`long_term_debt_bonds_221_256_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_bonds_221_256_instant>), [`long_term_debt_bonds_221_totals_256_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_bonds_221_totals_256_duration>), [`long_term_debt_bonds_221_totals_256_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_bonds_221_totals_256_instant>), [`long_term_debt_other_long_term_debt_224_256_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_other_long_term_debt_224_256_duration>), [`long_term_debt_other_long_term_debt_224_256_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_other_long_term_debt_224_256_instant>), [`long_term_debt_other_long_term_debt_224_totals_256_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_other_long_term_debt_224_totals_256_duration>), [`long_term_debt_other_long_term_debt_224_totals_256_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_other_long_term_debt_224_totals_256_instant>), [`long_term_debt_reacquired_bonds_222_256_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_reacquired_bonds_222_256_duration>), [`long_term_debt_reacquired_bonds_222_256_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_reacquired_bonds_222_256_instant>), [`long_term_debt_reacquired_bonds_222_totals_256_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_reacquired_bonds_222_totals_256_duration>), [`long_term_debt_reacquired_bonds_222_totals_256_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/long_term_debt_reacquired_bonds_222_totals_256_instant>)
>
> **Raw DBF tables:** [`f2_256_long_term_debt`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_256_long_term_debt>)
>
> **Accounts:** [221](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-221>), [222](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-222>), [223](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-223>), [224](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-224>), [427](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-427>), [430](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-430>)

### Schedule 258: Unamortized Debt Expense, Premium And Discount On Long-Term Debt

Unamortized debt expense (Account 181), unamortized premium on long-term debt (Account 225), and unamortized discount on long-term debt (Account 226), by designation of long-term debt: principal amount originally issued, total expense, premium or discount, amortization period start and end dates, balance at beginning and end of year, and amortization charged to Accounts 428 and 429. Treatment of issues redeemed during the year is given in footnotes.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`discount_on_long_term_debt_account_226_258_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/discount_on_long_term_debt_account_226_258_duration>), [`discount_on_long_term_debt_account_226_258_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/discount_on_long_term_debt_account_226_258_instant>), [`premium_on_long_term_debt_account_225_258_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/premium_on_long_term_debt_account_225_258_duration>), [`premium_on_long_term_debt_account_225_258_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/premium_on_long_term_debt_account_225_258_instant>), [`unamortized_debt_expense_account_181_258_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/unamortized_debt_expense_account_181_258_duration>), [`unamortized_debt_expense_account_181_258_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/unamortized_debt_expense_account_181_258_instant>), [`unamortized_debt_expense_premium_and_discount_on_long_term_debt_accounts_181_225_226_258_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/unamortized_debt_expense_premium_and_discount_on_long_term_debt_accounts_181_225_226_258_duration>), [`unamortized_debt_expense_premium_and_discount_on_long_term_debt_accounts_181_225_226_258_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/unamortized_debt_expense_premium_and_discount_on_long_term_debt_accounts_181_225_226_258_instant>)
>
> **Raw DBF tables:** [`f2_258_unamort_debt`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_258_unamort_debt>)
>
> **Accounts:** [181](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-181>), [225](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-225>), [226](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-226>), [428](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-428>), [429](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-429>)

### Schedule 260: Unamortized Loss And Gain On Reacquired Debt

Unamortized loss (Account 189) and unamortized gain (Account 257) on reacquired debt, by designation of long-term debt: maturity date, date reacquired, principal amount reacquired, net gain or loss on reacquisition (General Instruction 17), balance at beginning and end of year, and amortization through Accounts 428.1 and 429.1.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`unamortized_gain_account_257_260_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/unamortized_gain_account_257_260_duration>), [`unamortized_gain_account_257_260_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/unamortized_gain_account_257_260_instant>), [`unamortized_loss_account_189_260_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/unamortized_loss_account_189_260_duration>), [`unamortized_loss_account_189_260_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/unamortized_loss_account_189_260_instant>), [`unamortized_loss_and_gain_on_reacquired_debt_account_189_257_260_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/unamortized_loss_and_gain_on_reacquired_debt_account_189_257_260_duration>), [`unamortized_loss_and_gain_on_reacquired_debt_account_189_257_260_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/unamortized_loss_and_gain_on_reacquired_debt_account_189_257_260_instant>)
>
> **Raw DBF tables:** [`f2_260_unamort_loss_gain`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_260_unamort_loss_gain>)
>
> **Accounts:** [189](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-189>), [257](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-257>), [428.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-428-1>), [429.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-429-1>)

### Schedule 261: Reconciliation of Reported Net Income with Taxable Income for Federal Income Taxes

Reconciliation of reported net income with taxable income for federal income taxes, following the detail of Schedule M-1 of the tax return: net income for the year (Schedule 114), taxable income not reported on books, deductions on the return not charged against book income, income recorded on books not included in the return, and deductions on the return not charged against book income, then the computation of the federal income tax accrual. Requires a reconciliation even when there is no taxable income, and for consolidated groups shows each member's tax assigned.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_261_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_261_duration>), [`reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_deductions_on_return_not_charged_against_book_income_261_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_deductions_on_return_not_charged_against_book_income_261_duration>), [`reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_deductions_recorded_on_books_not_deducted_for_return_261_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_deductions_recorded_on_books_not_deducted_for_return_261_duration>), [`reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_income_recorded_on_books_not_included_in_return_261_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_income_recorded_on_books_not_included_in_return_261_duration>), [`reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_show_computation_of_tax_261_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_show_computation_of_tax_261_duration>), [`reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_taxable_income_not_reported_on_books_261_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/reconciliation_of_reported_net_income_with_taxable_income_for_federal_income_taxes_taxable_income_not_reported_on_books_261_duration>)
>
> **Raw DBF tables:** [`f2_261_reconcil_net_inc`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_261_reconcil_net_inc>)

### Schedule 262: Taxes Accrued, Prepaid And Charged During Year, Distribution Of Taxes Charged

Taxes accrued, prepaid, and charged during the year, by kind and type of tax (federal income, state and local income, property, payroll, and others), jurisdiction, and tax year: balance at beginning of year accrued (Account 236) and prepaid (Account 165), taxes charged during the year, taxes paid, adjustments, and end-of-year balances, plus the distribution of taxes charged to Accounts 408.1, 409.1 and other operating and non-operating accounts by utility department. Gasoline and sales taxes charged to the taxed material's account are excluded.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`taxes_accrued_prepaid_and_charged_during_year_distribution_of_taxes_charged_show_utility_dept_where_applicable_and_acct_charged_262_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/taxes_accrued_prepaid_and_charged_during_year_distribution_of_taxes_charged_show_utility_dept_where_applicable_and_acct_charged_262_duration>), [`taxes_accrued_prepaid_and_charged_during_year_distribution_of_taxes_charged_show_utility_dept_where_applicable_and_acct_charged_262_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/taxes_accrued_prepaid_and_charged_during_year_distribution_of_taxes_charged_show_utility_dept_where_applicable_and_acct_charged_262_instant>), [`taxes_accrued_prepaid_and_charged_during_year_distribution_of_taxes_charged_total_262_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/taxes_accrued_prepaid_and_charged_during_year_distribution_of_taxes_charged_total_262_duration>), [`taxes_accrued_prepaid_and_charged_during_year_distribution_of_taxes_charged_total_262_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/taxes_accrued_prepaid_and_charged_during_year_distribution_of_taxes_charged_total_262_instant>)
>
> **Raw DBF tables:** [`f2_262_taxes_accrued`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_262_taxes_accrued>)
>
> **Accounts:** [165](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-165>), [236](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-236>), [408.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-408-1>), [408.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-408-2>), [409.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-409-1>), [409.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-409-2>), [409.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-409-3>), [439](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-439>)

### Schedule 268: Miscellaneous Current And Accrued Liabilities

Miscellaneous current and accrued liabilities (Account 242): each item described with its balance at end of year, with minor items (under $250,000) grouped under appropriate titles, and a total.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`miscellaneous_current_and_accrued_liabilities_account_242_268_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/miscellaneous_current_and_accrued_liabilities_account_242_268_duration>), [`miscellaneous_current_and_accrued_liabilities_account_242_268_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/miscellaneous_current_and_accrued_liabilities_account_242_268_instant>), [`miscellaneous_current_and_accrued_liabilities_account_242_totals_268_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/miscellaneous_current_and_accrued_liabilities_account_242_totals_268_instant>)
>
> **Raw DBF tables:** [`f2_268_misc_curr_liab`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_268_misc_curr_liab>)
>
> **Accounts:** [242](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-242>)

### Schedule 269: Other Deferred Credits

Other deferred credits (Account 253) itemized by description: balance at beginning of year, debits (with the contra account and amount), credits, and balance at end of year. The amortization period is shown for items being amortized, and minor items (under $250,000) may be grouped by class.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`other_deferred_credits_account_253_269_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_deferred_credits_account_253_269_duration>), [`other_deferred_credits_account_253_269_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_deferred_credits_account_253_269_instant>), [`other_deferred_credits_account_253_totals_269_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_deferred_credits_account_253_totals_269_duration>), [`other_deferred_credits_account_253_totals_269_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_deferred_credits_account_253_totals_269_instant>)
>
> **Raw DBF tables:** [`f2_269_other_dfrrd_cr`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_269_other_dfrrd_cr>)
>
> **Accounts:** [253](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-253>)

### Schedule 274: Accumulated Deferred Income Taxes-Other Property (Account 282)

Accumulated deferred income taxes for property not subject to accelerated amortization (Account 282), by account subdivision for electric, gas, and other functions: balance at beginning of year, amounts debited to Account 410.1 and credited to Account 411.1 (utility operating income) and to Accounts 410.2 and 411.2 (other income and deductions), adjustments with accounts debited and credited, and balance at end of year. A footnote summarizes the deferred taxes that could be included in jurisdictional recourse rates.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`accumulated_deferred_income_taxes_other_property_account_282_classified_by_business_activities_274_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_deferred_income_taxes_other_property_account_282_classified_by_business_activities_274_duration>), [`accumulated_deferred_income_taxes_other_property_account_282_classified_by_business_activities_274_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_deferred_income_taxes_other_property_account_282_classified_by_business_activities_274_instant>), [`accumulated_deferred_income_taxes_other_property_account_282_classified_by_tax_types_274_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_deferred_income_taxes_other_property_account_282_classified_by_tax_types_274_duration>), [`accumulated_deferred_income_taxes_other_property_account_282_classified_by_tax_types_274_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_deferred_income_taxes_other_property_account_282_classified_by_tax_types_274_instant>)
>
> **Raw DBF tables:** [`f2_274_dfrrd_tax_prop`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_274_dfrrd_tax_prop>)
>
> **Accounts:** [282](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-282>), [410.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-410-1>), [410.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-410-2>), [411.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-1>), [411.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-2>)

### Schedule 276: Accumulated Deferred Income Taxes-Other (Account 283)

Accumulated deferred income taxes for items other than property (Account 283), by account subdivision for electric, gas, and other functions: balance at beginning of year, amounts debited to Account 410.1 and credited to Account 411.1 (utility operating income) and to Accounts 410.2 and 411.2 (other income and deductions), adjustments with accounts debited and credited, and balance at end of year. A footnote summarizes the deferred taxes that could be included in jurisdictional recourse rates.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`accumulated_deferred_income_taxes_other_account_283_classified_by_business_activities_276_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_deferred_income_taxes_other_account_283_classified_by_business_activities_276_duration>), [`accumulated_deferred_income_taxes_other_account_283_classified_by_business_activities_276_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_deferred_income_taxes_other_account_283_classified_by_business_activities_276_instant>), [`accumulated_deferred_income_taxes_other_account_283_classified_by_tax_types_276_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_deferred_income_taxes_other_account_283_classified_by_tax_types_276_duration>), [`accumulated_deferred_income_taxes_other_account_283_classified_by_tax_types_276_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/accumulated_deferred_income_taxes_other_account_283_classified_by_tax_types_276_instant>)
>
> **Raw DBF tables:** [`f2_276_dfrrd_tax_other`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_276_dfrrd_tax_other>)
>
> **Accounts:** [283](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-283>), [410.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-410-1>), [410.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-410-2>), [411.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-1>), [411.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411-2>)

### Schedule 278: Other Regulatory Liabilities

Other regulatory liabilities (Account 254) created through ratemaking actions, listed by description and purpose with the amortization period: balance at beginning of period, amounts written off or refunded (with the account credited), credits, and balance at end of period. Minor items (under 5 percent of the balance or $250,000, whichever is less) may be grouped, and a footnote gives the regulatory citation directing each refund.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`other_regulatory_liabilities_278_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_regulatory_liabilities_278_duration>), [`other_regulatory_liabilities_278_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_regulatory_liabilities_278_instant>), [`other_regulatory_liabilities_totals_278_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_regulatory_liabilities_totals_278_duration>), [`other_regulatory_liabilities_totals_278_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_regulatory_liabilities_totals_278_instant>)
>
> **Raw DBF tables:** [`f2_278_other_reg_liab`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_278_other_reg_liab>)
>
> **Accounts:** [254](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-254>)

### Schedule 299: Monthly Quantity & Revenue Data

Monthly quantity and revenue data by rate schedule for gas transportation, storage, and other services, in dekatherms (Dth) and dollars, with USofA account references in parentheses (Accounts 480-495). For each of the three months of the quarter, reports the quantity, revenues for transition costs and take-or-pay, revenues for GRI and ACA, other revenues (reservation plus usage charges), and total revenue. Quantities are not adjusted for discounts; for storage, Dth withdrawn from storage is reported.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`monthly_quantity_revenue_data_by_rate_schedule_299_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/monthly_quantity_revenue_data_by_rate_schedule_299_duration>), [`monthly_quantity_revenue_data_by_rate_schedule_storage_299_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/monthly_quantity_revenue_data_by_rate_schedule_storage_299_duration>), [`monthly_quantity_revenue_data_by_rate_schedule_transportation_299_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/monthly_quantity_revenue_data_by_rate_schedule_transportation_299_duration>)
>
> **Raw DBF tables:** [`f2_299_mthqtr_rev_sched`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_299_mthqtr_rev_sched>)
>
> **Accounts:** [480](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-480>), [481](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-481>), [482](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-482>), [483](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-483>), [484](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-484>), [485](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-485>), [487](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-487>), [488](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-488>), [489.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-1>), [489.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-4>), [490](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-490>), [491](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-491>), [492](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-492>), [493](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-493>), [494](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-494>), [495](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-495>), [496](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-496>)

### Schedule 300: Gas Operating Revenues

Gas operating revenues by prescribed account (Accounts 480-495: sales of gas by customer class, transportation of gas of others through gathering facilities (489.1) and transmission facilities (489.2), transportation for distribution (489.3), storing gas of others (489.4), other gas revenues (495), and related accounts), for the current and previous year. Each account is split into revenues for transition costs and take-or-pay, revenues for GRI and ACA, other revenues (reservation plus usage charges), and total, and must agree with the detail on later schedules.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`gas_operating_revenues_300_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_operating_revenues_300_duration>)
>
> **Raw DBF tables:** [`f2_300_gas_op_rev`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_300_gas_op_rev>)
>
> **Accounts:** [480](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-480>), [481](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-481>), [482](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-482>), [483](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-483>), [484](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-484>), [485](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-485>), [487](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-487>), [488](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-488>), [489.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-1>), [489.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-2>), [489.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-3>), [489.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-4>), [490](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-490>), [491](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-491>), [492](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-492>), [493](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-493>), [494](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-494>), [495](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-495>), [496](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-496>)

### Schedule 302: Revenues From Transportation Of Gas Of Others Through Gathering Facilities

Revenues from transportation of gas of others through gathering facilities (Account 489.1), by rate schedule and zone of receipt (the state where gas enters the system): revenues for transition costs and take-or-pay, GRI and ACA revenues, other revenues, total revenues, and the Dth of gas delivered, for the current and previous year. Penalty revenues are reported on Schedule 308.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`revenues_from_transporation_of_gas_of_others_through_gathering_facilities_account_489_1_302_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/revenues_from_transporation_of_gas_of_others_through_gathering_facilities_account_489_1_302_duration>)
>
> **Raw DBF tables:** [`f2_302_rev_gas_gather`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_302_rev_gas_gather>)
>
> **Accounts:** [489.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-1>)

### Schedule 304: Revenues From Transportation Of Gas Of Others Through Transmission Facilities

Revenues from transportation of gas of others through transmission facilities (Account 489.2), by zone of delivery and rate schedule (or by rate schedule if there are no zones), with totals: revenues for transition costs and take-or-pay, GRI and ACA revenues, other revenues (reservation plus usage charges for transportation and hub services), total revenues, and Dth delivered for the current and previous year. Each incremental or individually certificated rate schedule is reported separately.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`revenues_from_transportation_of_gas_of_others_through_transmission_facilities_account_489_2_304_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/revenues_from_transportation_of_gas_of_others_through_transmission_facilities_account_489_2_304_duration>), [`revenues_from_transportation_of_gas_of_others_through_transmission_facilities_account_489_2_by_rate_schedule_304_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/revenues_from_transportation_of_gas_of_others_through_transmission_facilities_account_489_2_by_rate_schedule_304_duration>), [`revenues_from_transportation_of_gas_of_others_through_transmission_facilities_account_489_2_by_zone_304_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/revenues_from_transportation_of_gas_of_others_through_transmission_facilities_account_489_2_by_zone_304_duration>)
>
> **Raw DBF tables:** [`f2_304_rev_gas_trans`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_304_rev_gas_trans>)
>
> **Accounts:** [489.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-2>)

### Schedule 306: Revenues From Storing Gas Of Others

Revenues from storing gas of others (Account 489.4), by rate schedule and in total: revenues for transition costs and take-or-pay, GRI and ACA revenues, other revenues (reservation, deliverability, injection and withdrawal charges), total revenues, and Dth of gas withdrawn from storage for the current and previous year.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`revenues_from_storing_gas_of_others_account_489_4_306_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/revenues_from_storing_gas_of_others_account_489_4_306_duration>)
>
> **Raw DBF tables:** [`f2_306_rev_store_gas`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_306_rev_store_gas>)
>
> **Accounts:** [489.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-4>)

### Schedule 308: Other Gas Revenues

Other gas revenues (Account 495): each transaction of $250,000 or more (for example commissions on sale or distribution of gas of others, compensation for minor or incidental services, and profit or loss on sale of materials and supplies not ordinarily purchased for resale) with its amount, plus a single grouped amount and item count for transactions below $250,000.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`other_gas_revenues_account_495_308_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_gas_revenues_account_495_308_duration>), [`other_gas_revenues_account_495_breakdown_308_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_gas_revenues_account_495_breakdown_308_duration>)
>
> **Raw DBF tables:** [`f2_308_other_gas_rev`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_308_other_gas_rev>)
>
> **Accounts:** [495](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-495>)

### Schedule 309: Natural Gas Company Gas Revenues and Dekatherms

Natural gas operating revenues and dekatherms of gas sold for each prescribed account.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f2_309_gas_rev_and_deks`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_309_gas_rev_and_deks>)
>
> **Accounts:** [480](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-480>), [481](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-481>), [482](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-482>), [483](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-483>), [484](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-484>), [485](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-485>), [487](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-487>), [488](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-488>), [489.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-1>), [489.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-2>), [489.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-3>), [489.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-4>), [490](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-490>), [491](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-491>), [492](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-492>), [493](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-493>), [494](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-494>), [495](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-495>), [496](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-496>)

### Schedule 310: Gas Production and Other Gas Supply Expenses

Gas production and other gas supply expenses.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f2_310_gas_prod_sply_exp`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_310_gas_prod_sply_exp>)
>
> **Accounts:** [700](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-700>), [701](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-701>), [702](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-702>), [703](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-703>), [704](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-704>), [705](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-705>), [706](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-706>), [707](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-707>), [708](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-708>), [710](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-710>), [711](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-711>), [712](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-712>), [713](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-713>), [714](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-714>), [715](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-715>), [716](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-716>), [717](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-717>), [718](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-718>), [719](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-719>), [720](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-720>), [721](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-721>), [722](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-722>), [723](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-723>), [724](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-724>), [725](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-725>), [726](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-726>), [727](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-727>), [728](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-728>), [729](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-729>), [730](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-730>), [731](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-731>), [732](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-732>), [733](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-733>), [734](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-734>), [735](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-735>), [736](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-736>), [740](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-740>), [741](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-741>), [742](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-742>), [750](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-750>), [751](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-751>), [752](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-752>), [753](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-753>), [754](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-754>), [755](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-755>), [756](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-756>), [757](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-757>), [758](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-758>), [759](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-759>), [760](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-760>), [761](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-761>), [762](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-762>), [763](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-763>), [764](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-764>), [765](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-765>), [766](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-766>), [767](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-767>), [768](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-768>), [769](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-769>), [770](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-770>), [771](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-771>), [772](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-772>), [773](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-773>), [774](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-774>), [775](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-775>), [776](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-776>), [777](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-777>), [778](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-778>), [779](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-779>), [780](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-780>), [781](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-781>), [782](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-782>), [783](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-783>), [784](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-784>), [785](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-785>), [786](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-786>), [787](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-787>), [788](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-788>), [789](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-789>), [790](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-790>), [791](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-791>), [795](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-795>), [796](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-796>), [797](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-797>), [798](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-798>), [800](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-800>), [800.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-800-1>), [801](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-801>), [802](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-802>), [803](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-803>), [804](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-804>), [804.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-804-1>), [805](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-805>), [805.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-805-1>), [806](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-806>), [807.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-807-1>), [807.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-807-2>), [807.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-807-3>), [807.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-807-4>), [807.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-807-5>), [808.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-808-1>), [808.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-808-2>), [809.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-809-1>), [809.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-809-2>), [810](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-810>), [811](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-811>), [812](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-812>), [813](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-813>)

### Schedule 311: Natural Gas Storage, Terminaling, Processing Services

Natural gas storage, terminaling, processing, transmission and distribution expenses.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f2_311_gas_stor_exp`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_311_gas_stor_exp>)
>
> **Accounts:** [814](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-814>), [815](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-815>), [816](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-816>), [817](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-817>), [818](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-818>), [819](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-819>), [820](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-820>), [821](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-821>), [822](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-822>), [823](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-823>), [824](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-824>), [825](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-825>), [826](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-826>), [830](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-830>), [831](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-831>), [832](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-832>), [833](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-833>), [834](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-834>), [835](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-835>), [836](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-836>), [837](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-837>), [840](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-840>), [841](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-841>), [842](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-842>), [842.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-842-1>), [842.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-842-2>), [842.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-842-3>), [843.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843-1>), [843.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843-2>), [843.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843-3>), [843.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843-4>), [843.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843-5>), [843.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843-6>), [843.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843-7>), [843.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843-8>), [843.9](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843-9>), [844.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844-1>), [844.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844-2>), [844.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844-3>), [844.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844-4>), [844.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844-5>), [844.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844-6>), [844.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844-7>), [844.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844-8>), [845.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-845-1>), [845.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-845-2>), [845.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-845-3>), [845.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-845-4>), [845.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-845-5>), [845.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-845-6>), [846.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-846-1>), [846.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-846-2>), [847.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847-1>), [847.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847-2>), [847.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847-3>), [847.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847-4>), [847.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847-5>), [847.6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847-6>), [847.7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847-7>), [847.8](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847-8>), [850](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-850>), [851](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-851>), [852](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-852>), [853](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-853>), [854](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-854>), [855](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-855>), [856](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-856>), [857](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-857>), [858](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-858>), [859](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-859>), [860](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-860>), [861](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-861>), [862](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-862>), [863](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-863>), [864](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-864>), [865](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-865>), [866](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-866>), [867](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-867>), [870](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-870>), [871](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-871>), [872](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-872>), [873](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-873>), [874](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-874>), [875](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-875>), [876](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-876>), [877](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-877>), [878](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-878>), [879](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-879>), [880](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-880>), [881](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-881>), [885](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-885>), [886](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-886>), [887](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-887>), [888](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-888>), [889](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-889>), [890](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-890>), [891](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-891>), [892](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-892>), [893](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-893>), [894](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-894>)

### Schedule 312: Gas Customer Accounts, Service, Sales, Administrative and General Expenses

Customer accounts, service, sales, and administrative and general expenses.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f2_312_gas_admin_exp`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_312_gas_admin_exp>)
>
> **Accounts:** [901](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-901>), [902](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-902>), [903](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-903>), [904](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-904>), [905](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-905>), [907](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-907>), [908](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-908>), [909](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-909>), [910](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-910>), [911](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-911>), [912](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-912>), [913](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-913>), [914](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-914>), [915](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-915>), [916](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-916>)

### Schedule 313: Discounted Rate Services And Negotiated Rate Services

Discounted rate services and negotiated rate services by account: revenues and volumes of services provided under discounted rates, and revenues and volumes of services provided under negotiated rates.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`discounted_rate_services_and_negotiated_rate_services_313_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/discounted_rate_services_and_negotiated_rate_services_313_duration>), [`discounted_rate_services_and_negotiated_rate_services_totals_313_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/discounted_rate_services_and_negotiated_rate_services_totals_313_duration>)
>
> **Raw DBF tables:** [`f2_313_disc_neg_rate_serv`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_313_disc_neg_rate_serv>)
>
> **Accounts:** [489.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-1>), [489.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-2>), [489.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-4>), [495](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-495>)

### Schedule 317: Gas Operation And Maintenance Expenses

Gas operation and maintenance expenses for the current and previous year by prescribed expense account (Accounts 700-935): production expenses (manufactured gas, natural gas production and gathering, products extraction, exploration and development, and other gas supply expenses), underground storage, other storage, transmission, distribution, customer accounts, customer service and informational, sales, and administrative and general, each split into operation and maintenance, with totals.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`gas_operation_and_maintenance_expense_317_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_operation_and_maintenance_expense_317_duration>)
>
> **Raw DBF tables:** [`f2_317_gas_op_maint`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_317_gas_op_maint>)

### Schedule 328: Exchange And Imbalance Transactions

Exchange and imbalance transactions by zone and rate schedule: gas quantities and related dollar amounts of imbalances associated with system balancing and no-notice service, and certificated natural gas exchange transactions during the year. For each zone or rate schedule, reports gas received from and delivered to others in dollars and dekatherms (Dth), with subtotals for imbalance and no-notice quantities. Minor exchange transactions (under 100,000 Dth) may be grouped.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`exchange_and_imbalance_transactions_328_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/exchange_and_imbalance_transactions_328_duration>), [`exchange_and_imbalance_transactions_totals_328_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/exchange_and_imbalance_transactions_totals_328_duration>)
>
> **Raw DBF tables:** [`f2_328_exchange_imbalance`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_328_exchange_imbalance>)

### Schedule 331: Gas Used In Utility Operations

Gas used in utility operations: credits during the year to Accounts 810 (gas used for compressor station fuel), 811 (gas used for products extraction) and 812 (gas used for other utility operations), by purpose, with the account charged, Dth of gas used, and the dollar amount of the credit. Gas used without a charge to an operating expense account is listed by Dth only.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`gas_used_in_utility_operations_331_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_used_in_utility_operations_331_duration>), [`gas_used_in_utility_operations_totals_331_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_used_in_utility_operations_totals_331_duration>)
>
> **Raw DBF tables:** [`f2_331_gas_utility_op`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_331_gas_utility_op>)
>
> **Accounts:** [810](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-810>), [811](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-811>), [812](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-812>)

### Schedule 332: Transmission And Compression Of Gas By Others

Transmission and compression of gas by others (Account 858): gas transported or compressed for the respondent by others exceeding 1,000,000 Dth, with company name and description of service, points of delivery and receipt, whether the company is associated, amount of payment (including transition costs paid to upstream pipelines), and Dth of gas delivered. Smaller items are grouped.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`transmission_and_compression_of_gas_by_others_account_858_332_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_and_compression_of_gas_by_others_account_858_332_duration>), [`transmission_and_compression_of_gas_by_others_account_858_totals_332_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_and_compression_of_gas_by_others_account_858_totals_332_duration>)
>
> **Raw DBF tables:** [`f2_332_trans_comp_other`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_332_trans_comp_other>)
>
> **Accounts:** [858](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-858>)

### Schedule 334: Other Gas Supply Expenses

Other gas supply expenses (Account 813) by descriptive title: maintenance expenses, revaluation of monthly encroachments recorded in Account 117.4, and losses on settlements of imbalances and gas losses not associated with storage, each with its functional classification, purpose, and amount. Items of $250,000 or more are listed separately.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`other_gas_supply_expenses_account_813_334_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_gas_supply_expenses_account_813_334_duration>), [`other_gas_supply_expenses_account_813_totals_334_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/other_gas_supply_expenses_account_813_totals_334_duration>)
>
> **Raw DBF tables:** [`f2_334_oth_spply_expns`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_334_oth_spply_expns>)
>
> **Accounts:** [117.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117-4>), [813](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-813>)

### Schedule 335: Miscellaneous General Expenses-Gas

Miscellaneous general expenses (Account 930.2) for gas operations, itemized: industry association dues, experimental and general research expenses (including Gas Research Institute (GRI) funding and other research), publication and distribution of information to stockholders, and other expenses showing purpose, recipient and amount. Items of $250,000 or more are listed separately and smaller items grouped with the item count shown.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`miscellaneous_general_expenses_account_930_2_335_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/miscellaneous_general_expenses_account_930_2_335_duration>), [`miscellaneous_general_expenses_account_930_2_breakdown_335_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/miscellaneous_general_expenses_account_930_2_breakdown_335_duration>)
>
> **Raw DBF tables:** [`f2_335_misc_gen_expense`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_335_misc_gen_expense>)
>
> **Accounts:** [930.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-930-2>)

### Schedule 336: Section A. Summary of Depreciation, Depletion, and Amortization Charges

Section A of the depreciation, depletion and amortization of gas plant (Accounts 403, 403.1, 404.1, 404.2, 404.3 and 405, excluding amortization of acquisition adjustments): expense for the year by plant functional classification (production and gathering, products extraction, underground storage, transmission, distribution, general), covering depreciation expense (403), asset retirement cost amortization (403.1), amortization and depletion of producing natural gas land and land rights (404.1), amortization of underground storage land and land rights (404.2), amortization of other limited-term gas plant (404.3), amortization of other gas plant (405), and their total.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`depreciation_depletion_and_amortization_of_gas_plant_section_a_336_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/depreciation_depletion_and_amortization_of_gas_plant_section_a_336_duration>), [`depreciation_depletion_and_amortization_of_gas_plant_section_b_336_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/depreciation_depletion_and_amortization_of_gas_plant_section_b_336_duration>), [`depreciation_depletion_and_amortization_of_gas_plant_section_b_details_336_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/depreciation_depletion_and_amortization_of_gas_plant_section_b_details_336_duration>)
>
> **Raw DBF tables:** [`f2_336_depr_depl_amort_a`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_336_depr_depl_amort_a>)
>
> **Accounts:** [403](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-403>), [403.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-403-1>), [404.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404-1>), [404.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404-2>), [404.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404-3>), [405](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-405>), [406](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-406>)

### Schedule 338: Section B. Factors Used in Estimating Depreciation Charges

Section B of the depreciation, depletion and amortization of gas plant: for each plant functional classification (production and gathering, products extraction, underground storage, transmission, distribution, general), the depreciable or amortizable plant base in thousands of dollars to which rates are applied, and the applied depreciation or amortization rate in percent (a composite rate where composite rates are prescribed), with a composite total. The form states that the method of averaging balances must be footnoted.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f2_338_depr_depl_amort_b`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_338_depr_depl_amort_b>)
>
> **Accounts:** [403](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-403>), [404.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404-1>), [404.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404-2>), [404.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404-3>), [405](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-405>), [406](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-406>)

### Schedule 339: Depreciation, Depletion and Amortization of Gas Plant Except Amortization of Acquisition Adjustments

Year to date amounts of depreciation expense, asset retirement cost depreciation, depletion and amortization, except amortization of acquisition adjustments for the accounts indicated and classified according to the plant functional groups described

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw DBF tables:** [`f2_339_depr_gas_plant`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_339_depr_gas_plant>)
>
> **Accounts:** [403](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-403>), [403.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-403-1>), [404.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404-1>), [404.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404-2>), [404.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404-3>), [405](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-405>)

### Schedule 340: Particulars Concerning Certain Income Deductions And Interest Charges Accounts

Particulars concerning certain income deductions and interest charges accounts, reported in order: miscellaneous amortization (Account 425) with the nature of items, contra account, charges and amortization period; miscellaneous income deductions (Accounts 426.1 donations, 426.2 life insurance, 426.3 penalties, 426.4 civic, political and related activities, 426.5 other deductions) with nature, payee and amount (items under $250,000 grouped); and interest on debt to associated companies (430), other interest expense (431), and related amortization of debt expense and premiums (427-429) with creditor, rate, and amount.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_donations_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_donations_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_donations_totals_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_donations_totals_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_interest_on_debt_to_associated_companies_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_interest_on_debt_to_associated_companies_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_interest_on_debt_to_associated_companies_totals_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_interest_on_debt_to_associated_companies_totals_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_life_insurance_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_life_insurance_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_life_insurance_totals_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_life_insurance_totals_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_miscellaneous_amortization_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_miscellaneous_amortization_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_miscellaneous_amortization_totals_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_miscellaneous_amortization_totals_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_other_deductions_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_other_deductions_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_other_deductions_totals_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_other_deductions_totals_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_other_interest_expense_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_other_interest_expense_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_other_interest_expense_totals_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_other_interest_expense_totals_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_penalties_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_penalties_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_penalties_totals_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_penalties_totals_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_political_and_related_activities_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_political_and_related_activities_340_duration>), [`particulars_concerning_certain_income_deductions_and_interest_charges_accounts_political_and_related_activities_totals_340_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/particulars_concerning_certain_income_deductions_and_interest_charges_accounts_political_and_related_activities_totals_340_duration>)
>
> **Raw DBF tables:** [`f2_340_partic_inc_int`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_340_partic_inc_int>)
>
> **Accounts:** [425](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-425>), [426.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426-1>), [426.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426-2>), [426.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426-3>), [426.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426-4>), [426.5](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426-5>), [427](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-427>), [428](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-428>), [429](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-429>), [430](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-430>), [431](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-431>)

### Schedule 350: Regulatory Commission Expenses

Regulatory commission expenses (Account 928) incurred during the year or in previous years and being amortized, for formal cases before a regulatory body: description (commission or body, docket or case number, case description), whether the expenses were assessed by the commission or incurred by the utility, total expenses, deferred amounts in Account 182.3, amounts charged currently to income, plant, or other accounts, amounts amortized with the period and account, and the deferred balance at end of year. Annual charge adjustments (ACA) are identified separately and minor items (under $250,000) may be grouped.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`regulatory_commission_expenses_account_928_350_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/regulatory_commission_expenses_account_928_350_duration>), [`regulatory_commission_expenses_account_928_350_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/regulatory_commission_expenses_account_928_350_instant>), [`regulatory_commission_expenses_account_928_total_350_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/regulatory_commission_expenses_account_928_total_350_duration>), [`regulatory_commission_expenses_account_928_total_350_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/regulatory_commission_expenses_account_928_total_350_instant>)
>
> **Raw DBF tables:** [`f2_350_reg_comm_expense`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_350_reg_comm_expense>)
>
> **Accounts:** [182.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182-3>), [928](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-928>)

### Schedule 352: Employee Pensions And Benefits (Account 926)

Employee pensions and benefits (Account 926) by expense type: defined benefit pensions, other pensions, post-retirement benefits other than pensions (PBOP), post-employment benefit plans, and other (specify), with the amount for each.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`employee_pensions_and_benefits_account_926_352_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/employee_pensions_and_benefits_account_926_352_duration>), [`employee_pensions_and_benefits_account_926_breakdown_352_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/employee_pensions_and_benefits_account_926_breakdown_352_duration>)
>
> **Raw DBF tables:** [`f2_352_emp_benefits`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_352_emp_benefits>)
>
> **Accounts:** [926](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-926>)

### Schedule 354: Distribution Of Salaries And Wages

Distribution of total salaries and wages for the year between operation and maintenance of the electric, gas, and other utility departments, construction, plant removals, and other accounts. Columns give direct payroll distribution, payroll billed by affiliated companies, the allocation of payroll charged to clearing accounts, and the total. Payroll billed by affiliates is assigned to the operating function it relates to.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`distribution_of_salaries_and_wages_354_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/distribution_of_salaries_and_wages_354_duration>), [`distribution_of_salaries_and_wages_other_account_details_354_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/distribution_of_salaries_and_wages_other_account_details_354_duration>)
>
> **Raw DBF tables:** [`f2_354_dist_wages`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_354_dist_wages>)

### Schedule 357: Charges For Outside Professional And Other Consultative Services

Charges for outside professional and other consultative services exceeding $250,000 in aggregate during the year to any corporation, partnership, organization, or individual (rate, management, construction, engineering, research, financial, valuation, legal, accounting, purchasing, advertising, labor relations, public relations, and similar services, including legislative services except those reported in Account 426.4): description of the person or organization and service, and the amount charged.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`charges_for_outside_professional_and_other_consultative_services_357_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/charges_for_outside_professional_and_other_consultative_services_357_duration>), [`charges_for_outside_professional_and_other_consultative_services_totals_357_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/charges_for_outside_professional_and_other_consultative_services_totals_357_duration>)
>
> **Raw DBF tables:** [`f2_357_chrgs_services`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_357_chrgs_services>)
>
> **Accounts:** [426.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426-4>)

### Schedule 358: Transactions With Associated (Affiliated) Companies

Transactions with associated (affiliated) companies: goods or services received from or provided to affiliates amounting to more than $250,000, with a description of each good or service, the affiliated company name, the account or accounts charged or credited, and the amount. Amounts of $250,000 or less are summed under Other, and allocation bases are explained in footnotes.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`transactions_with_associated_affiliated_companies_provided_by_affiliated_company_358_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transactions_with_associated_affiliated_companies_provided_by_affiliated_company_358_duration>), [`transactions_with_associated_affiliated_companies_provided_by_affiliated_company_totals_358_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transactions_with_associated_affiliated_companies_provided_by_affiliated_company_totals_358_duration>)
>
> **Raw DBF tables:** [`f2_358_trans_affil`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_358_trans_affil>)

### Schedule 508: Compressor Stations

Compressor stations by type (field, products extraction, underground storage, transmission, distribution, and other): name and location (with production areas for field stations), compressor type, number of units, certificated horsepower, plant cost, expenses other than depreciation and taxes, fuel or power cost, and related operating data. Stations held under less than full ownership are identified with the owner and percent ownership in footnotes.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`compressor_stations_508_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/compressor_stations_508_duration>), [`compressor_stations_total_508_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/compressor_stations_total_508_duration>)
>
> **Raw DBF tables:** [`f2_508_comp_stations`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_508_comp_stations>)

### Schedule 512: Gas Storage Projects

Gas storage projects, monthly injections and withdrawals: Dth of gas delivered to storage and withdrawn from storage for each month, split between gas belonging to the respondent and gas belonging to others, with totals for all storage projects used by the respondent.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`gas_storage_projects_by_months_gas_delivered_to_storage_512_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_storage_projects_by_months_gas_delivered_to_storage_512_duration>), [`gas_storage_projects_by_months_gas_withdrawn_from_storage_512_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_storage_projects_by_months_gas_withdrawn_from_storage_512_duration>)
>
> **Raw DBF tables:** [`f2_512_gas_storage`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_512_gas_storage>)

### Schedule 513: Gas Storage Projects

Gas storage project statistics at year end: top or working gas, cushion gas (including native gas), total gas in the reservoir, the storage capacity certificated by FERC, and other storage characteristics such as the number of injection and withdrawal wells and compressor capacity, in Dth or another stated unit (with the conversion factor from Mcf footnoted).

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`gas_storage_projects_by_capacities_513_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_storage_projects_by_capacities_513_duration>)
>
> **Raw DBF tables:** [`f2_513_gas_storage_cont`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_513_gas_storage_cont>)

### Schedule 514: Transmission Lines

Transmission lines by state: for each transmission system operated at year end, the designation of the line or group of lines, state, type of operation and ownership, and total miles of pipe to one decimal place. Lines held under less than full ownership are flagged as true or false (with an asterisk on older forms) and footnoted with the owner and percent ownership, and lines not operated during the past year are reported with the disposition of their book cost.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`transmission_lines_514_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_lines_514_duration>), [`transmission_lines_514_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_lines_514_instant>), [`transmission_lines_total_514_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_lines_total_514_duration>), [`transmission_lines_total_514_instant`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_lines_total_514_instant>)
>
> **Raw DBF tables:** [`f2_514_trans_lines`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_514_trans_lines>)

### Schedule 518: Transmission System Peak Deliveries

Transmission system peak deliveries: total gas deliveries (excluding deliveries to storage) in Dth during the heating season peak periods, by single-day peak, three-day peak, and other peak periods, split into no-notice transportation, other firm transportation, interruptible, and other volumes delivered to interstate pipelines and to others, with the dates of each peak.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`transmission_system_peak_deliveries_single_day_gas_transported_518_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_system_peak_deliveries_single_day_gas_transported_518_duration>), [`transmission_system_peak_deliveries_single_day_gas_withdrawn_518_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_system_peak_deliveries_single_day_gas_withdrawn_518_duration>), [`transmission_system_peak_deliveries_single_day_other_operational_activities_518_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_system_peak_deliveries_single_day_other_operational_activities_518_duration>), [`transmission_system_peak_deliveries_single_day_peak_deliveries_518_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_system_peak_deliveries_single_day_peak_deliveries_518_duration>), [`transmission_system_peak_deliveries_three_day_gas_transported_518_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_system_peak_deliveries_three_day_gas_transported_518_duration>), [`transmission_system_peak_deliveries_three_day_gas_withdrawn_518_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_system_peak_deliveries_three_day_gas_withdrawn_518_duration>), [`transmission_system_peak_deliveries_three_day_other_operational_activities_518_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_system_peak_deliveries_three_day_other_operational_activities_518_duration>), [`transmission_system_peak_deliveries_three_day_peak_deliveries_518_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/transmission_system_peak_deliveries_three_day_peak_deliveries_518_duration>)
>
> **Raw DBF tables:** [`f2_518_trans_peak`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_518_trans_peak>)

### Schedule 519: Auxiliary Peaking Facilities

Auxiliary peaking facilities used to meet seasonal peak demand (underground storage projects, liquefied petroleum gas installations, gas liquefaction plants, oil gas sets, and similar): location or name of facility, type of facility, maximum daily delivery capacity in Dth (for storage projects, delivery capacity on February 1 of the heating season), cost of facility in dollars, and an indicator of whether the cost includes jointly used plant.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`auxiliary_peaking_facilities_519_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/auxiliary_peaking_facilities_519_duration>)
>
> **Raw DBF tables:** [`f2_519_aux_peak`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_519_aux_peak>)

### Schedule 520: Gas Account - Natural Gas

Gas account for natural gas: the quantity in Dth of natural gas received and delivered by the respondent, year to date and for the current quarter, with the reference page of the source schedule. Receipts cover gas purchases (Accounts 800-805), gas of others received for gathering, transmission, distribution and storage, and exchanges; deliveries cover sales to customers (Accounts 480-484), transportation and storage of gas of others (489.1-489.4), gas used by the respondent, and unaccounted-for gas. Quantities of bundled sales and transportation gas are footnoted.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`gas_account_natural_gas_520_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_account_natural_gas_520_duration>), [`gas_account_natural_gas_delivered_for_other_operations_520_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_account_natural_gas_delivered_for_other_operations_520_duration>), [`gas_account_natural_gas_received_from_other_operations_520_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/gas_account_natural_gas_received_from_other_operations_520_duration>)
>
> **Raw DBF tables:** [`f2_520_nat_gas`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_520_nat_gas>)
>
> **Accounts:** [480](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-480>), [481](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-481>), [482](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-482>), [483](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-483>), [484](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-484>), [489.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-1>), [489.2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-2>), [489.3](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-3>), [489.4](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489-4>), [490](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-490>), [491](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-491>), [800](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-800>), [800.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-800-1>), [801](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-801>), [802](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-802>), [803](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-803>), [804](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-804>), [804.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-804-1>), [805](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-805>), [805.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-805-1>), [806](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-806>), [858](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-858>)

### Schedule 521: Shipper Supplied Gas for the Current Quarter

Shipper supplied gas for the current quarter, reported monthly: Dth of gas provided by shippers under tariff terms for gathering, production, extraction and processing, transmission, distribution and storage service, and its use for compressor fuel, other operational purposes, and lost and unaccounted-for gas, split by discounted, negotiated and recourse rates with amounts, waived Dth, the disposition of any excess or the source of gas used to meet a deficiency, and the accounts debited and credited.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`shipper_supplied_gas_for_the_current_quarter_521_m1_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/shipper_supplied_gas_for_the_current_quarter_521_m1_duration>), [`shipper_supplied_gas_for_the_current_quarter_521_m2_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/shipper_supplied_gas_for_the_current_quarter_521_m2_duration>), [`shipper_supplied_gas_for_the_current_quarter_521_m3_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/shipper_supplied_gas_for_the_current_quarter_521_m3_duration>), [`shipper_supplied_gas_for_the_current_quarter_other_disposition_of_excess_gas_521_m1_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/shipper_supplied_gas_for_the_current_quarter_other_disposition_of_excess_gas_521_m1_duration>), [`shipper_supplied_gas_for_the_current_quarter_other_disposition_of_excess_gas_521_m2_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/shipper_supplied_gas_for_the_current_quarter_other_disposition_of_excess_gas_521_m2_duration>), [`shipper_supplied_gas_for_the_current_quarter_other_disposition_of_excess_gas_521_m3_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/shipper_supplied_gas_for_the_current_quarter_other_disposition_of_excess_gas_521_m3_duration>), [`shipper_supplied_gas_for_the_current_quarter_other_gas_acquired_to_meet_deficiency_521_m1_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/shipper_supplied_gas_for_the_current_quarter_other_gas_acquired_to_meet_deficiency_521_m1_duration>), [`shipper_supplied_gas_for_the_current_quarter_other_gas_acquired_to_meet_deficiency_521_m2_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/shipper_supplied_gas_for_the_current_quarter_other_gas_acquired_to_meet_deficiency_521_m2_duration>), [`shipper_supplied_gas_for_the_current_quarter_other_gas_acquired_to_meet_deficiency_521_m3_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/shipper_supplied_gas_for_the_current_quarter_other_gas_acquired_to_meet_deficiency_521_m3_duration>)
>
> **Raw DBF tables:** [`f2_521_fwd_bck_haul`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_521_fwd_bck_haul>), [`f2_521_month_1`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_521_month_1>), [`f2_521_month_2`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_521_month_2>), [`f2_521_month_3`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_521_month_3>), [`f2_521_ship_supplied_gas`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_521_ship_supplied_gas>)

### Schedule 522.1: System Maps

System maps: a description of the system map furnished with the report showing transmission lines, incremental facilities, gathering areas, zones and rate areas, storage fields, natural gas fields, compressor stations, and normal direction of gas flow. Maps need not be refiled if no important change has occurred, in which case the report references the earlier year's filing. Free-text; contains no numeric data.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`system_map_522_duration`](<https://data.catalyst.coop/preview/ferc2_xbrl/system_map_522_duration>)
>
> **Raw DBF tables:** [`f2_522_sys_map_files`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_522_sys_map_files>), [`f2_522_system_maps`](<https://data.catalyst.coop/preview/ferc2_dbf/f2_522_system_maps>)

## Chart of accounts

The chart has 607 accounts, in the order of the regulation. Accounts the regulation implies but doesn't list on their own are included so that every sub-account has a parent.

### Balance sheet

Defined in [18 CFR Part 201](<https://www.ecfr.gov/current/title-18/part-201>).

> [!NOTE]
>
> **Show the 141 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 101 | Gas plant in service | Assets and Other Debits | Utility Plant | — |
> | 101.1 | Property under capital leases | Assets and Other Debits | Utility Plant | Sub-account of [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-101>) |
> | 102 | Gas plant purchased or sold | Assets and Other Debits | Utility Plant | — |
> | 103 | Experimental gas plant unclassified | Assets and Other Debits | Utility Plant | — |
> | 104 | Gas plant leased to others | Assets and Other Debits | Utility Plant | — |
> | 105 | Gas plant held for future use | Assets and Other Debits | Utility Plant | — |
> | 105.1 | Production properties held for future use | Assets and Other Debits | Utility Plant | Sub-account of [105](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-105>) |
> | 106 | Completed construction not classified—Gas | Assets and Other Debits | Utility Plant | — |
> | 107 | Construction work in progress—Gas | Assets and Other Debits | Utility Plant | — |
> | 108 | Accumulated provision for depreciation of gas utility plant | Assets and Other Debits | Utility Plant | — |
> | 109 | \[Reserved\] | Assets and Other Debits | Utility Plant | Reserved |
> | 111 | Accumulated provision for amortization and depletion of gas utility plant | Assets and Other Debits | Utility Plant | — |
> | 111.1 | \[Reserved\] | Assets and Other Debits | Utility Plant | Sub-account of [111](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-111>); Reserved |
> | 111.2 | \[Reserved\] | Assets and Other Debits | Utility Plant | Sub-account of [111](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-111>); Reserved |
> | 112 | \[Reserved\] | Assets and Other Debits | Utility Plant | Reserved |
> | 113 | — | Assets and Other Debits | Utility Plant | Not listed on its own in the CFR |
> | 113.1 | \[Reserved\] | Assets and Other Debits | Utility Plant | Sub-account of [113](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-113>); Reserved |
> | 113.2 | \[Reserved\] | Assets and Other Debits | Utility Plant | Sub-account of [113](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-113>); Reserved |
> | 114 | Gas plant acquisition adjustments | Assets and Other Debits | Utility Plant | — |
> | 115 | Accumulated provision for amortization of gas plant acquisition adjustments | Assets and Other Debits | Utility Plant | — |
> | 116 | Other gas plant adjustments | Assets and Other Debits | Utility Plant | — |
> | 117 | — | Assets and Other Debits | Utility Plant | Not listed on its own in the CFR |
> | 117.1 | Gas stored-Base gas | Assets and Other Debits | Utility Plant | Sub-account of [117](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117>) |
> | 117.2 | System balancing gas | Assets and Other Debits | Utility Plant | Sub-account of [117](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117>) |
> | 117.3 | Gas stored in reservoirs and pipelines-noncurrent | Assets and Other Debits | Utility Plant | Sub-account of [117](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117>) |
> | 117.4 | Gas owed to system gas | Assets and Other Debits | Utility Plant | Sub-account of [117](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-117>) |
> | 118 | Other utility plant | Assets and Other Debits | Utility Plant | — |
> | 119 | Accumulated provision for depreciation and amortization of other utility plant | Assets and Other Debits | Utility Plant | — |
> | 121 | Nonutility property | Assets and Other Debits | Other Property and Investments | — |
> | 122 | Accumulated provision for depreciation and amortization of nonutility property | Assets and Other Debits | Other Property and Investments | — |
> | 123 | Investment in associated companies | Assets and Other Debits | Other Property and Investments | — |
> | 123.1 | Investment in subsidiary companies | Assets and Other Debits | Other Property and Investments | Sub-account of [123](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-123>) |
> | 124 | Other investments | Assets and Other Debits | Other Property and Investments | — |
> | 125 | Sinking funds | Assets and Other Debits | Other Property and Investments | — |
> | 126 | Depreciation fund | Assets and Other Debits | Other Property and Investments | — |
> | 128 | Other special funds | Assets and Other Debits | Other Property and Investments | — |
> | 131 | Cash | Assets and Other Debits | Current and Accrued Assets | — |
> | 132 | Interest special deposits | Assets and Other Debits | Current and Accrued Assets | — |
> | 133 | Dividend special deposits | Assets and Other Debits | Current and Accrued Assets | — |
> | 134 | Other special deposits | Assets and Other Debits | Current and Accrued Assets | — |
> | 135 | Working funds | Assets and Other Debits | Current and Accrued Assets | — |
> | 136 | Temporary cash investments | Assets and Other Debits | Current and Accrued Assets | — |
> | 141 | Notes receivable | Assets and Other Debits | Current and Accrued Assets | — |
> | 142 | Customer accounts receivable | Assets and Other Debits | Current and Accrued Assets | — |
> | 143 | Other accounts receivable | Assets and Other Debits | Current and Accrued Assets | — |
> | 144 | Accumulated provision for uncollectible accounts—Cr | Assets and Other Debits | Current and Accrued Assets | — |
> | 145 | Notes receivable from associated companies | Assets and Other Debits | Current and Accrued Assets | — |
> | 146 | Accounts receivable from associated companies | Assets and Other Debits | Current and Accrued Assets | — |
> | 151 | Fuel stock | Assets and Other Debits | Current and Accrued Assets | — |
> | 152 | Fuel stock expenses undistributed | Assets and Other Debits | Current and Accrued Assets | — |
> | 153 | Residuals and extracted products | Assets and Other Debits | Current and Accrued Assets | — |
> | 154 | Plant materials and operating supplies | Assets and Other Debits | Current and Accrued Assets | Major respondents only |
> | 155 | Merchandise | Assets and Other Debits | Current and Accrued Assets | — |
> | 156 | Other materials and supplies | Assets and Other Debits | Current and Accrued Assets | — |
> | 163 | Stores expense undistributed | Assets and Other Debits | Current and Accrued Assets | — |
> | 164 | — | Assets and Other Debits | Current and Accrued Assets | Not listed on its own in the CFR |
> | 164.1 | Gas stored—current | Assets and Other Debits | Current and Accrued Assets | Sub-account of [164](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-164>) |
> | 164.2 | Liquefied natural gas stored | Assets and Other Debits | Current and Accrued Assets | Sub-account of [164](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-164>) |
> | 164.3 | Liquefied natural gas held for processing | Assets and Other Debits | Current and Accrued Assets | Sub-account of [164](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-164>) |
> | 165 | Prepayments | Assets and Other Debits | Current and Accrued Assets | — |
> | 166 | Advances for gas exploration, development, and production | Assets and Other Debits | Current and Accrued Assets | — |
> | 167 | Other advances for gas | Assets and Other Debits | Current and Accrued Assets | — |
> | 171 | Interest and dividends receivable | Assets and Other Debits | Current and Accrued Assets | — |
> | 172 | Rents receivable | Assets and Other Debits | Current and Accrued Assets | — |
> | 173 | Accrued utility revenues | Assets and Other Debits | Current and Accrued Assets | — |
> | 174 | Miscellaneous current and accrued assets | Assets and Other Debits | Current and Accrued Assets | — |
> | 181 | Unamortized debt expense | Assets and Other Debits | Deferred Debits | — |
> | 182 | — | Assets and Other Debits | Deferred Debits | Not listed on its own in the CFR |
> | 182.1 | Extraordinary property losses | Assets and Other Debits | Deferred Debits | Sub-account of [182](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182>) |
> | 182.2 | Unrecovered plant and regulatory study costs | Assets and Other Debits | Deferred Debits | Sub-account of [182](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182>) |
> | 182.3 | Other regulatory assets | Assets and Other Debits | Deferred Debits | Sub-account of [182](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-182>) |
> | 183 | — | Assets and Other Debits | Deferred Debits | Not listed on its own in the CFR |
> | 183.1 | Preliminary natural gas survey and investigation charges | Assets and Other Debits | Deferred Debits | Sub-account of [183](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-183>) |
> | 183.2 | Other preliminary survey and investigation charges | Assets and Other Debits | Deferred Debits | Sub-account of [183](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-183>) |
> | 184 | Clearing accounts | Assets and Other Debits | Deferred Debits | — |
> | 185 | Temporary facilities | Assets and Other Debits | Deferred Debits | — |
> | 186 | Miscellaneous deferred debits | Assets and Other Debits | Deferred Debits | — |
> | 187 | Deferred losses from disposition of utility plant | Assets and Other Debits | Deferred Debits | — |
> | 188 | Research, development, and demonstration expenditures | Assets and Other Debits | Deferred Debits | — |
> | 189 | Unamortized loss on reacquired debt | Assets and Other Debits | Deferred Debits | — |
> | 190 | Accumulated deferred income taxes | Assets and Other Debits | Deferred Debits | — |
> | 191 | Unrecovered purchased gas costs | Assets and Other Debits | Deferred Debits | — |
> | 201 | Common stock issued | Liabilities and Other Credits | Proprietary Capital | — |
> | 202 | Common stock subscribed | Liabilities and Other Credits | Proprietary Capital | — |
> | 203 | Common stock liability for conversion | Liabilities and Other Credits | Proprietary Capital | — |
> | 204 | Preferred stock issued | Liabilities and Other Credits | Proprietary Capital | — |
> | 205 | Preferred stock subscribed | Liabilities and Other Credits | Proprietary Capital | — |
> | 206 | Preferred stock liability for conversion | Liabilities and Other Credits | Proprietary Capital | — |
> | 207 | Premium on capital stock | Liabilities and Other Credits | Proprietary Capital | — |
> | 208 | Donations received from stockholders | Liabilities and Other Credits | Proprietary Capital | — |
> | 209 | Reduction in par or stated value of capital stock | Liabilities and Other Credits | Proprietary Capital | — |
> | 210 | Gain on resale or cancellation of reacquired capital stock | Liabilities and Other Credits | Proprietary Capital | — |
> | 211 | Miscellaneous paid-in capital | Liabilities and Other Credits | Proprietary Capital | — |
> | 212 | Installments received on capital stock | Liabilities and Other Credits | Proprietary Capital | — |
> | 213 | Discount on capital stock | Liabilities and Other Credits | Proprietary Capital | — |
> | 214 | Capital stock expense | Liabilities and Other Credits | Proprietary Capital | — |
> | 215 | Appropriated retained earnings | Liabilities and Other Credits | Proprietary Capital | — |
> | 216 | Unappropriated retained earnings | Liabilities and Other Credits | Proprietary Capital | — |
> | 216.1 | Unappropriated undistributed subsidiary earnings | Liabilities and Other Credits | Proprietary Capital | Sub-account of [216](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-216>) |
> | 217 | Reacquired capital stock | Liabilities and Other Credits | Proprietary Capital | — |
> | 221 | Bonds | Liabilities and Other Credits | Long-Term Debt | — |
> | 222 | Reacquired bonds | Liabilities and Other Credits | Long-Term Debt | — |
> | 223 | Advances from associated companies | Liabilities and Other Credits | Long-Term Debt | — |
> | 224 | Other long-term debt | Liabilities and Other Credits | Long-Term Debt | — |
> | 225 | Unamortized premium on long-term debt | Liabilities and Other Credits | Long-Term Debt | — |
> | 226 | Unamortized discount on long-term debt—Debit | Liabilities and Other Credits | Long-Term Debt | — |
> | 227 | Obligations under capital leases—noncurrent | Liabilities and Other Credits | Other Noncurrent Liabilities | — |
> | 228 | — | Liabilities and Other Credits | Other Noncurrent Liabilities | Not listed on its own in the CFR |
> | 228.1 | Accumulated provision for property insurance | Liabilities and Other Credits | Other Noncurrent Liabilities | Sub-account of [228](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-228>) |
> | 228.2 | Accumulated provision for injuries and damages | Liabilities and Other Credits | Other Noncurrent Liabilities | Sub-account of [228](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-228>) |
> | 228.3 | Accumulated provision for pensions and benefits | Liabilities and Other Credits | Other Noncurrent Liabilities | Sub-account of [228](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-228>) |
> | 228.4 | Accumulated miscellaneous operating provisions | Liabilities and Other Credits | Other Noncurrent Liabilities | Sub-account of [228](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-228>) |
> | 229 | Accumulated provision for rate refunds | Liabilities and Other Credits | Other Noncurrent Liabilities | — |
> | 231 | Notes payable | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 232 | Accounts payable | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 233 | Notes payable to associated companies | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 234 | Accounts payable to associated companies | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 235 | Customer deposits | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 236 | Taxes accrued | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 237 | Interest accrued | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 238 | Dividends declared | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 239 | Matured long-term debt | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 240 | Matured interest | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 241 | Tax collections payable | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 242 | Miscellaneous current and accrued liabilities | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 243 | Obligations under capital leases—current | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 252 | Customer advances for construction | Liabilities and Other Credits | Deferred Credits | — |
> | 253 | Other deferred credits | Liabilities and Other Credits | Deferred Credits | — |
> | 254 | Other regulatory liabilities | Liabilities and Other Credits | Deferred Credits | — |
> | 255 | Accumulated deferred investment tax credits | Liabilities and Other Credits | Deferred Credits | — |
> | 256 | Deferred gains from disposition of utility plant | Liabilities and Other Credits | Deferred Credits | — |
> | 257 | Unamortized gain on reacquired debt | Liabilities and Other Credits | Deferred Credits | — |
> | 281 | Accumulated deferred income taxes—Accelerated amortization property | Liabilities and Other Credits | Deferred Credits | — |
> | 282 | Accumulated deferred income taxes—Other property | Liabilities and Other Credits | Deferred Credits | — |
> | 283 | Accumulated deferred income taxes—Other | Liabilities and Other Credits | Deferred Credits | — |
> | 175 | Derivative instrument assets | Assets and Other Debits | Current and Accrued Assets | — |
> | 176 | Derivative instrument assets—Hedges | Assets and Other Debits | Current and Accrued Assets | — |
> | 219 | Accumulated other comprehensive income | Liabilities and Other Credits | Proprietary Capital | — |
> | 230 | Asset retirement obligations | Liabilities and Other Credits | Other Noncurrent Liabilities | — |
> | 244 | Derivative instrument liabilities | Liabilities and Other Credits | Current and Accrued Liabilities | — |
> | 245 | Derivative instrument liabilities—Hedges | Liabilities and Other Credits | Current and Accrued Liabilities | — |

### Gas plant

Defined in [18 CFR Part 201](<https://www.ecfr.gov/current/title-18/part-201>).

> [!NOTE]
>
> **Show the 128 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 301 | Organization | 1\. Intangible Plant | — | — |
> | 302 | Franchises and consents | 1\. Intangible Plant | — | — |
> | 303 | Miscellaneous intangible plant | 1\. Intangible Plant | — | — |
> | 304 | Land and land rights | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 305 | Structures and improvements | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 306 | Boiler plant equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 307 | Other power equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 308 | Coke ovens | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 309 | Producer gas equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 310 | Water gas generating equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 311 | Liquefied petroleum gas equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 312 | Oil gas generating equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 313 | Generating equipment—Other processes | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 314 | Coal, coke, and ash handling equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 315 | Catalytic cracking equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 316 | Other reforming equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 317 | Purification equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 318 | Residual refining equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 319 | Gas mixing equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 320 | Other equipment | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 325 | — | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | Not listed on its own in the CFR |
> | 325.1 | Producing lands | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | Sub-account of [325](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-325>) |
> | 325.2 | Producing leaseholds | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | Sub-account of [325](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-325>) |
> | 325.3 | Gas rights | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | Sub-account of [325](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-325>) |
> | 325.4 | Rights-of-way | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | Sub-account of [325](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-325>) |
> | 325.5 | Other land and land rights | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | Sub-account of [325](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-325>) |
> | 326 | Gas well structures | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 327 | Field compressor station structures | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 328 | Field measuring and regulating station structures | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 329 | Other structures | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 330 | Producing gas wells—Well construction | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 331 | Producing gas wells—Well equipment | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 332 | Field lines | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 333 | Field compressor station equipment | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 334 | Field measuring and regulating station equipment | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 335 | Drilling and cleaning equipment | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 336 | Purification equipment | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 337 | Other equipment | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 338 | Unsuccessful exploration and development costs | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 340 | Land and land rights | 2\. Production Plant | Natural Gas Production Plant / Products Extraction Plant | — |
> | 341 | Structures and improvements | 2\. Production Plant | Natural Gas Production Plant / Products Extraction Plant | — |
> | 342 | Extraction and refining equipment | 2\. Production Plant | Natural Gas Production Plant / Products Extraction Plant | — |
> | 343 | Pipe lines | 2\. Production Plant | Natural Gas Production Plant / Products Extraction Plant | — |
> | 344 | Extracted product storage equipment | 2\. Production Plant | Natural Gas Production Plant / Products Extraction Plant | — |
> | 345 | Compressor equipment | 2\. Production Plant | Natural Gas Production Plant / Products Extraction Plant | — |
> | 346 | Gas measuring and regulating equipment | 2\. Production Plant | Natural Gas Production Plant / Products Extraction Plant | — |
> | 347 | Other equipment | 2\. Production Plant | Natural Gas Production Plant / Products Extraction Plant | — |
> | 350 | — | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | Not listed on its own in the CFR |
> | 350.1 | Land | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | Sub-account of [350](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-350>) |
> | 350.2 | Rights-of-way | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | Sub-account of [350](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-350>) |
> | 351 | Structures and improvements | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | — |
> | 352 | Wells | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | — |
> | 352.1 | Storage leaseholds and rights | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | Sub-account of [352](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-352>) |
> | 352.2 | Reservoirs | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | Sub-account of [352](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-352>) |
> | 352.3 | Nonrecoverable natural gas | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | Sub-account of [352](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-352>) |
> | 353 | Lines | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | — |
> | 354 | Compressor station equipment | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | — |
> | 355 | Measuring and regulating equipment | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | — |
> | 356 | Purification equipment | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | — |
> | 357 | Other equipment | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | — |
> | 360 | Land and land rights | 3\. Natural Gas Storage and Processing Plant | Other Storage Plant | — |
> | 361 | Structures and improvements | 3\. Natural Gas Storage and Processing Plant | Other Storage Plant | — |
> | 362 | Gas holders | 3\. Natural Gas Storage and Processing Plant | Other Storage Plant | — |
> | 363 | Purification equipment | 3\. Natural Gas Storage and Processing Plant | Other Storage Plant | — |
> | 363.1 | Liquefaction equipment | 3\. Natural Gas Storage and Processing Plant | Other Storage Plant | Sub-account of [363](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-363>) |
> | 363.2 | Vaporizing equipment | 3\. Natural Gas Storage and Processing Plant | Other Storage Plant | Sub-account of [363](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-363>) |
> | 363.3 | Compressor equipment | 3\. Natural Gas Storage and Processing Plant | Other Storage Plant | Sub-account of [363](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-363>) |
> | 363.4 | Measuring and regulating equipment | 3\. Natural Gas Storage and Processing Plant | Other Storage Plant | Sub-account of [363](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-363>) |
> | 363.5 | Other equipment | 3\. Natural Gas Storage and Processing Plant | Other Storage Plant | Sub-account of [363](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-363>) |
> | 364 | — | 3\. Natural Gas Storage and Processing Plant | Base Load Liquefied Natural Gas Terminaling and Processing Plant | Not listed on its own in the CFR |
> | 364.1 | Land and land rights | 3\. Natural Gas Storage and Processing Plant | Base Load Liquefied Natural Gas Terminaling and Processing Plant | Sub-account of [364](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-364>) |
> | 364.2 | Structures and improvements | 3\. Natural Gas Storage and Processing Plant | Base Load Liquefied Natural Gas Terminaling and Processing Plant | Sub-account of [364](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-364>) |
> | 364.3 | LNG processing terminal equipment | 3\. Natural Gas Storage and Processing Plant | Base Load Liquefied Natural Gas Terminaling and Processing Plant | Sub-account of [364](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-364>) |
> | 364.4 | LNG transportation equipment | 3\. Natural Gas Storage and Processing Plant | Base Load Liquefied Natural Gas Terminaling and Processing Plant | Sub-account of [364](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-364>) |
> | 364.5 | Measuring and regulating equipment | 3\. Natural Gas Storage and Processing Plant | Base Load Liquefied Natural Gas Terminaling and Processing Plant | Sub-account of [364](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-364>) |
> | 364.6 | Compressor station equipment | 3\. Natural Gas Storage and Processing Plant | Base Load Liquefied Natural Gas Terminaling and Processing Plant | Sub-account of [364](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-364>) |
> | 364.7 | Communication equipment | 3\. Natural Gas Storage and Processing Plant | Base Load Liquefied Natural Gas Terminaling and Processing Plant | Sub-account of [364](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-364>) |
> | 364.8 | Other equipment | 3\. Natural Gas Storage and Processing Plant | Base Load Liquefied Natural Gas Terminaling and Processing Plant | Sub-account of [364](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-364>) |
> | 365 | — | 4\. Transmission Plant | — | Not listed on its own in the CFR |
> | 365.1 | Land and land rights | 4\. Transmission Plant | — | Sub-account of [365](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-365>) |
> | 365.2 | Rights-of-way | 4\. Transmission Plant | — | Sub-account of [365](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-365>) |
> | 366 | Structures and improvements | 4\. Transmission Plant | — | — |
> | 367 | Mains | 4\. Transmission Plant | — | — |
> | 368 | Compressor station equipment | 4\. Transmission Plant | — | — |
> | 369 | Measuring and regulating station equipment | 4\. Transmission Plant | — | — |
> | 370 | Communication equipment | 4\. Transmission Plant | — | — |
> | 371 | Other equipment | 4\. Transmission Plant | — | — |
> | 374 | Land and land rights | 5\. Distribution Plant | — | — |
> | 375 | Structures and improvements | 5\. Distribution Plant | — | — |
> | 376 | Mains | 5\. Distribution Plant | — | — |
> | 377 | Compressor station equipment | 5\. Distribution Plant | — | — |
> | 378 | Measuring and regulating station equipment—General | 5\. Distribution Plant | — | — |
> | 379 | Measuring and regulating station equipment—City gate check stations | 5\. Distribution Plant | — | — |
> | 380 | Services | 5\. Distribution Plant | — | — |
> | 381 | Meters | 5\. Distribution Plant | — | — |
> | 382 | Meter installations | 5\. Distribution Plant | — | — |
> | 383 | House regulators | 5\. Distribution Plant | — | — |
> | 384 | House regulatory installations | 5\. Distribution Plant | — | — |
> | 385 | Industrial measuring and regulating station equipment | 5\. Distribution Plant | — | — |
> | 386 | Other property on customers' premises | 5\. Distribution Plant | — | — |
> | 387 | Other equipment | 5\. Distribution Plant | — | — |
> | 389 | Land and land rights | 6\. General Plant | — | — |
> | 390 | Structures and improvements | 6\. General Plant | — | — |
> | 391 | Office furniture and equipment | 6\. General Plant | — | — |
> | 392 | Transportation equipment | 6\. General Plant | — | — |
> | 393 | Stores equipment | 6\. General Plant | — | — |
> | 394 | Tools, shop and garage equipment | 6\. General Plant | — | — |
> | 395 | Laboratory equipment | 6\. General Plant | — | — |
> | 396 | Power operated equipment | 6\. General Plant | — | — |
> | 397 | Communication equipment | 6\. General Plant | — | — |
> | 398 | Miscellaneous equipment | 6\. General Plant | — | — |
> | 399 | Other tangible property | 6\. General Plant | — | — |
> | 351.1 | Well structures | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | Sub-account of [351](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-351>) |
> | 351.2 | Compressor station structures | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | Sub-account of [351](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-351>) |
> | 351.3 | Measuring and regulating station structures | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | Sub-account of [351](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-351>) |
> | 351.4 | Other structures | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | Sub-account of [351](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-351>) |
> | 321 | Asset retirement costs for manufactured gas production plant | 2\. Production Plant | Manufactured Gas Production Plant | — |
> | 339 | Asset retirement costs for natural gas production and gathering plant | 2\. Production Plant | Natural Gas Production Plant / Natural Gas Production and Gathering Plant | — |
> | 348 | Asset retirement costs for products extraction plant | 2\. Production Plant | Natural Gas Production Plant / Products Extraction Plant | — |
> | 358 | Asset retirement costs for underground storage plant | 3\. Natural Gas Storage and Processing Plant | Underground Storage Plant | — |
> | 363.6 | Asset retirement costs for other storage plant | 3\. Natural Gas Storage and Processing Plant | Other Storage Plant | Sub-account of [363](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-363>) |
> | 364.9 | Asset retirement costs for base load liquefied natural gas terminaling and processing plant | 3\. Natural Gas Storage and Processing Plant | Base Load Liquefied Natural Gas Terminaling and Processing Plant | Sub-account of [364](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-364>) |
> | 366.1 | Compressor station structures | 4\. Transmission Plant | — | Sub-account of [366](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-366>) |
> | 366.2 | Measuring and regulating station structures | 4\. Transmission Plant | — | Sub-account of [366](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-366>) |
> | 366.3 | Other structures | 4\. Transmission Plant | — | Sub-account of [366](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-366>) |
> | 372 | Asset retirement costs for transmission plant | 4\. Transmission Plant | — | — |
> | 388 | Asset retirement costs for distribution plant | 5\. Distribution Plant | — | — |
> | 399.1 | Asset retirement costs for general plant | 6\. General Plant | — | Sub-account of [399](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-399>) |

### Income

Defined in [18 CFR Part 201](<https://www.ecfr.gov/current/title-18/part-201>).

> [!NOTE]
>
> **Show the 67 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 400 | Operating revenues | 1\. Utility Operating Income | Operating Expenses | — |
> | 401 | Operation expense | 1\. Utility Operating Income | Operating Expenses | — |
> | 402 | Maintenance expense | 1\. Utility Operating Income | Operating Expenses | — |
> | 403 | Depreciation expense | 1\. Utility Operating Income | Operating Expenses | — |
> | 404 | — | 1\. Utility Operating Income | Operating Expenses | Not listed on its own in the CFR |
> | 404.1 | Amortization and depletion of producing natural gas land and land rights | 1\. Utility Operating Income | Operating Expenses | Sub-account of [404](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404>) |
> | 404.2 | Amortization of underground storage land and land rights | 1\. Utility Operating Income | Operating Expenses | Sub-account of [404](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404>) |
> | 404.3 | Amortization of other limited-term gas plant | 1\. Utility Operating Income | Operating Expenses | Sub-account of [404](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-404>) |
> | 405 | Amortization of other gas plant | 1\. Utility Operating Income | Operating Expenses | — |
> | 406 | Amortization of gas plant acquisition adjustments | 1\. Utility Operating Income | Operating Expenses | — |
> | 407 | — | 1\. Utility Operating Income | Operating Expenses | Not listed on its own in the CFR |
> | 407.1 | Amortization of property losses, unrecovered plant and regulatory study costs | 1\. Utility Operating Income | Operating Expenses | Sub-account of [407](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-407>) |
> | 407.2 | Amortization of conversion expense | 1\. Utility Operating Income | Operating Expenses | Sub-account of [407](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-407>) |
> | 407.3 | Regulatory debits | 1\. Utility Operating Income | Operating Expenses | Sub-account of [407](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-407>) |
> | 407.4 | Regulatory credits | 1\. Utility Operating Income | Operating Expenses | Sub-account of [407](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-407>) |
> | 408 | \[Reserved\] | 1\. Utility Operating Income | Operating Expenses | Reserved |
> | 408.1 | Taxes other than income taxes, utility operating income | 1\. Utility Operating Income | Operating Expenses | Sub-account of [408](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-408>) |
> | 409 | \[Reserved\] | 1\. Utility Operating Income | Operating Expenses | Reserved |
> | 409.1 | Income taxes, utility operating income | 1\. Utility Operating Income | Operating Expenses | Sub-account of [409](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-409>) |
> | 410 | \[Reserved\] | 1\. Utility Operating Income | Operating Expenses | Reserved |
> | 410.1 | Provision for deferred income taxes, utility operating income | 1\. Utility Operating Income | Operating Expenses | Sub-account of [410](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-410>) |
> | 411 | \[Reserved\] | 1\. Utility Operating Income | Operating Expenses | Reserved |
> | 411.1 | Provision for deferred income taxes—Credit, utility operating income | 1\. Utility Operating Income | Operating Expenses | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411>) |
> | 411.3 | \[Reserved\] | 1\. Utility Operating Income | Operating Expenses | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411>); Reserved |
> | 411.4 | Investment tax credit adjustments, utility operations | 1\. Utility Operating Income | Operating Expenses | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411>) |
> | 411.6 | Gains from disposition of utility plant | 1\. Utility Operating Income | Operating Expenses | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411>) |
> | 411.7 | Losses from disposition of utility plant. Total utility operating expenses | 1\. Utility Operating Income | Operating Expenses | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411>) |
> | 412 | Revenues from gas plant leased to others | 1\. Utility Operating Income | Other Operating Income | — |
> | 413 | Expenses of gas plant leased to others | 1\. Utility Operating Income | Other Operating Income | — |
> | 414 | Other utility operating income. Net utility operating income | 1\. Utility Operating Income | Other Operating Income | — |
> | 415 | Revenues from merchandising, jobbing and contract work | 2\. Other Income and Deductions | Other Income | — |
> | 416 | Costs and expenses of merchandising, jobbing and contract work | 2\. Other Income and Deductions | Other Income | — |
> | 417 | Revenues from nonutility operations | 2\. Other Income and Deductions | Other Income | — |
> | 417.1 | Expenses of nonutility operations | 2\. Other Income and Deductions | Other Income | Sub-account of [417](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-417>) |
> | 418 | Nonoperating rental income | 2\. Other Income and Deductions | Other Income | — |
> | 418.1 | Equity in earnings of subsidiary companies | 2\. Other Income and Deductions | Other Income | Sub-account of [418](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-418>) |
> | 419 | Interest and dividend income | 2\. Other Income and Deductions | Other Income | — |
> | 419.1 | Allowance for other funds used during construction | 2\. Other Income and Deductions | Other Income | Sub-account of [419](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-419>) |
> | 421 | Miscellaneous nonoperating income | 2\. Other Income and Deductions | Other Income | — |
> | 421.1 | Gain on disposition of property. Total other income | 2\. Other Income and Deductions | Other Income | Sub-account of [421](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-421>) |
> | 421.2 | Loss on disposition of property | 2\. Other Income and Deductions | Other Income Deductions | Sub-account of [421](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-421>) |
> | 425 | Miscellaneous amortization | 2\. Other Income and Deductions | Other Income Deductions | — |
> | 426 | \[Reserved\] | 2\. Other Income and Deductions | Other Income Deductions | Reserved |
> | 426.1 | Donations | 2\. Other Income and Deductions | Other Income Deductions | Sub-account of [426](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426>) |
> | 426.2 | Life insurance | 2\. Other Income and Deductions | Other Income Deductions | Sub-account of [426](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426>) |
> | 426.3 | Penalties | 2\. Other Income and Deductions | Other Income Deductions | Sub-account of [426](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426>) |
> | 426.4 | Expenditures for certain civic, political and related activities | 2\. Other Income and Deductions | Other Income Deductions | Sub-account of [426](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426>) |
> | 426.5 | Other deductions. Total other income deductions. Total other income and deductions | 2\. Other Income and Deductions | Other Income Deductions | Sub-account of [426](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-426>) |
> | 408.2 | Taxes other than income taxes, other income and deductions | 2\. Other Income and Deductions | Taxes Applicable to Other Income and Deductions | Sub-account of [408](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-408>) |
> | 409.2 | Income taxes, other income and deductions | 2\. Other Income and Deductions | Taxes Applicable to Other Income and Deductions | Sub-account of [409](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-409>) |
> | 410.2 | Provision for deferred income taxes, other income and deductions | 2\. Other Income and Deductions | Taxes Applicable to Other Income and Deductions | Sub-account of [410](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-410>) |
> | 411.2 | Provision for deferred income taxes—Credit, other income and deductions | 2\. Other Income and Deductions | Taxes Applicable to Other Income and Deductions | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411>) |
> | 411.5 | Investment tax credit adjustments, nonutility operations | 2\. Other Income and Deductions | Taxes Applicable to Other Income and Deductions | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411>) |
> | 420 | Investment tax credits. Total taxes on other income and deductions. Net other income and deductions | 2\. Other Income and Deductions | Taxes Applicable to Other Income and Deductions | — |
> | 427 | Interest on long-term debt | 3\. Interest Charges | — | — |
> | 428 | Amortization of debt discount and expense | 3\. Interest Charges | — | — |
> | 428.1 | Amortization of loss on reacquired debt | 3\. Interest Charges | — | Sub-account of [428](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-428>) |
> | 429 | Amortization of premium on debt—Credit | 3\. Interest Charges | — | — |
> | 429.1 | Amortization of gain on reacquired debt—Credit | 3\. Interest Charges | — | Sub-account of [429](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-429>) |
> | 430 | Interest on debt to associated companies | 3\. Interest Charges | — | — |
> | 431 | Other interest expense | 3\. Interest Charges | — | — |
> | 432 | Allowance for borrowed funds used during construction—Credit. Net interest charges | 3\. Interest Charges | — | — |
> | 434 | Extraordinary income | 4\. Extraordinary Items | — | — |
> | 435 | Extraordinary deductions | 4\. Extraordinary Items | — | — |
> | 409.3 | Income taxes, extraordinary items. Net income | 4\. Extraordinary Items | — | Sub-account of [409](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-409>) |
> | 403.1 | Depreciation expense for asset retirement costs | 1\. Utility Operating Income | Operating Expenses | Sub-account of [403](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-403>) |
> | 411.10 | Accretion expense | 1\. Utility Operating Income | Operating Expenses | Sub-account of [411](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-411>) |

### Retained earnings

Defined in [18 CFR Part 201](<https://www.ecfr.gov/current/title-18/part-201>).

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

Defined in [18 CFR Part 201](<https://www.ecfr.gov/current/title-18/part-201>).

> [!NOTE]
>
> **Show the 20 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 480 | Residential sales | 1\. Sales of Gas | — | — |
> | 481 | Commercial and industrial sales | 1\. Sales of Gas | — | — |
> | 482 | Other sales to public authorities | 1\. Sales of Gas | — | — |
> | 483 | Sales for resale | 1\. Sales of Gas | — | — |
> | 484 | Interdepartmental sales | 1\. Sales of Gas | — | — |
> | 485 | Intracompany transfers | 1\. Sales of Gas | — | — |
> | 487 | Forfeited discounts | 2\. Other Operating Revenues | — | — |
> | 488 | Miscellaneous service revenues | 2\. Other Operating Revenues | — | — |
> | 489 | — | 2\. Other Operating Revenues | — | Not listed on its own in the CFR |
> | 489.1 | Revenues from transportation of gas of others through gathering facilities | 2\. Other Operating Revenues | — | Sub-account of [489](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489>) |
> | 489.2 | Revenues from transportation of gas of others through transmission facilities | 2\. Other Operating Revenues | — | Sub-account of [489](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489>) |
> | 489.3 | Revenues from transportation of gas of others through distribution facilities | 2\. Other Operating Revenues | — | Sub-account of [489](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489>) |
> | 489.4 | Revenues from storing gas of others | 2\. Other Operating Revenues | — | Sub-account of [489](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-489>) |
> | 490 | Sales of products extracted from natural gas | 2\. Other Operating Revenues | — | — |
> | 491 | Revenues from natural gas processed by others | 2\. Other Operating Revenues | — | — |
> | 492 | Incidental gasoline and oil sales | 2\. Other Operating Revenues | — | — |
> | 493 | Rent from gas property | 2\. Other Operating Revenues | — | — |
> | 494 | Interdepartmental rents | 2\. Other Operating Revenues | — | — |
> | 495 | Other gas revenues | 2\. Other Operating Revenues | — | — |
> | 496 | Provision for rate refunds | 2\. Other Operating Revenues | — | — |

### Operation and maintenance expenses

Defined in [18 CFR Part 201](<https://www.ecfr.gov/current/title-18/part-201>).

> [!NOTE]
>
> **Show the 246 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 700 | Operation supervision and engineering | 1\. Production Expenses | Manufactured Gas Production / Steam Production | Operation |
> | 701 | Operation labor | 1\. Production Expenses | Manufactured Gas Production / Steam Production | Operation |
> | 702 | Boiler fuel | 1\. Production Expenses | Manufactured Gas Production / Steam Production | Operation |
> | 703 | Miscellaneous steam expenses | 1\. Production Expenses | Manufactured Gas Production / Steam Production | Operation |
> | 704 | Steam transferred—Credit | 1\. Production Expenses | Manufactured Gas Production / Steam Production | Operation |
> | 705 | Maintenance supervision and engineering | 1\. Production Expenses | Manufactured Gas Production / Steam Production | Maintenance |
> | 706 | Maintenance of structures and improvements | 1\. Production Expenses | Manufactured Gas Production / Steam Production | Maintenance |
> | 707 | Maintenance of boiler plant equipment | 1\. Production Expenses | Manufactured Gas Production / Steam Production | Maintenance |
> | 708 | Maintenance of other steam production plant | 1\. Production Expenses | Manufactured Gas Production / Steam Production | Maintenance |
> | 710 | Operation supervision and engineering | 1\. Production Expenses | Manufactured Gas Production | Operation |
> | 711 | Steam expenses | 1\. Production Expenses | Manufactured Gas Production / Production Labor and Expenses | — |
> | 712 | Other power expenses | 1\. Production Expenses | Manufactured Gas Production / Production Labor and Expenses | — |
> | 713 | Coke oven expenses | 1\. Production Expenses | Manufactured Gas Production / Production Labor and Expenses | — |
> | 714 | Producer gas expenses | 1\. Production Expenses | Manufactured Gas Production / Production Labor and Expenses | — |
> | 715 | Water gas generating expenses | 1\. Production Expenses | Manufactured Gas Production / Production Labor and Expenses | — |
> | 716 | Oil gas generating expenses | 1\. Production Expenses | Manufactured Gas Production / Production Labor and Expenses | — |
> | 717 | Liquefied petroleum gas expenses | 1\. Production Expenses | Manufactured Gas Production / Production Labor and Expenses | — |
> | 718 | Other process production expenses | 1\. Production Expenses | Manufactured Gas Production / Production Labor and Expenses | — |
> | 719 | Fuel under coke ovens | 1\. Production Expenses | Manufactured Gas Production / Gas Fuels | — |
> | 720 | Producer gas fuel | 1\. Production Expenses | Manufactured Gas Production / Gas Fuels | — |
> | 721 | Water gas generator fuel | 1\. Production Expenses | Manufactured Gas Production / Gas Fuels | — |
> | 722 | Fuel for oil gas | 1\. Production Expenses | Manufactured Gas Production / Gas Fuels | — |
> | 723 | Fuel for liquefied petroleum gas process | 1\. Production Expenses | Manufactured Gas Production / Gas Fuels | — |
> | 724 | Other gas fuels | 1\. Production Expenses | Manufactured Gas Production / Gas Fuels | — |
> | 725 | Coal carbonized in coke ovens | 1\. Production Expenses | Manufactured Gas Production / Gas Raw Materials | — |
> | 726 | Oil for water gas | 1\. Production Expenses | Manufactured Gas Production / Gas Raw Materials | — |
> | 727 | Oil for oil gas | 1\. Production Expenses | Manufactured Gas Production / Gas Raw Materials | — |
> | 728 | Liquefied petroleum gas | 1\. Production Expenses | Manufactured Gas Production / Gas Raw Materials | — |
> | 729 | Raw materials for other gas processes | 1\. Production Expenses | Manufactured Gas Production / Gas Raw Materials | — |
> | 730 | Residuals expenses | 1\. Production Expenses | Manufactured Gas Production / Gas Raw Materials | — |
> | 731 | Residuals produced—Credit | 1\. Production Expenses | Manufactured Gas Production / Gas Raw Materials | — |
> | 732 | Purification expenses | 1\. Production Expenses | Manufactured Gas Production / Gas Raw Materials | — |
> | 733 | Gas mixing expenses | 1\. Production Expenses | Manufactured Gas Production / Gas Raw Materials | — |
> | 734 | Duplicate charges—Credit | 1\. Production Expenses | Manufactured Gas Production / Gas Raw Materials | — |
> | 735 | Miscellaneous production expenses | 1\. Production Expenses | Manufactured Gas Production / Gas Raw Materials | — |
> | 736 | Rents | 1\. Production Expenses | Manufactured Gas Production / Gas Raw Materials | — |
> | 740 | Maintenance supervision and engineering | 1\. Production Expenses | Manufactured Gas Production | Maintenance |
> | 741 | Maintenance of structures and improvements | 1\. Production Expenses | Manufactured Gas Production | Maintenance |
> | 742 | Maintenance of production equipment | 1\. Production Expenses | Manufactured Gas Production | Maintenance |
> | 750 | Operation supervision and engineering | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Operation |
> | 751 | Production maps and records | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Operation |
> | 752 | Gas wells expenses | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Operation |
> | 753 | Field lines expenses | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Operation |
> | 754 | Field compressor station expenses | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Operation |
> | 755 | Field compressor station fuel and power | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Operation |
> | 756 | Field measuring and regulating station expenses | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Operation |
> | 757 | Purification expenses | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Operation |
> | 758 | Gas well royalties | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Operation |
> | 759 | Other expenses | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Operation |
> | 760 | Rents | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Operation |
> | 761 | Maintenance supervision and engineering | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Maintenance |
> | 762 | Maintenance of structures and improvements | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Maintenance |
> | 763 | Maintenance of producing gas wells | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Maintenance |
> | 764 | Maintenance of field lines | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Maintenance |
> | 765 | Maintenance of field compressor station equipment | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Maintenance |
> | 766 | Maintenance of field measuring and regulating station equipment | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Maintenance |
> | 767 | Maintenance of purification equipment | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Maintenance |
> | 768 | Maintenance of drilling and cleaning equipment | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Maintenance |
> | 769 | Maintenance of other equipment | 1\. Production Expenses | Natural Gas Production Expenses / Natural Gas Production and Gathering | Maintenance |
> | 770 | Operation supervision and engineering | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 771 | Operation labor | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 772 | Gas shrinkage | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 773 | Fuel | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 774 | Power | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 775 | Materials | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 776 | Operation supplies and expenses | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 777 | Gas processed by others | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 778 | Royalties on products extracted | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 779 | Marketing expenses | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 780 | Products purchased for resale | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 781 | Variation in products inventory | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 782 | Extracted products used by the utility—Credit | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 783 | Rents | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Operation |
> | 784 | Maintenance supervision and engineering | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Maintenance |
> | 785 | Maintenance of structures and improvements | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Maintenance |
> | 786 | Maintenance of extraction and refining equipment | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Maintenance |
> | 787 | Maintenance of pipe lines | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Maintenance |
> | 788 | Maintenance of extracted products storage equipment | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Maintenance |
> | 789 | Maintenance of compressor equipment | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Maintenance |
> | 790 | Maintenance of gas measuring and regulating equipment | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Maintenance |
> | 791 | Maintenance of other equipment | 1\. Production Expenses | Natural Gas Production Expenses / Products Extraction | Maintenance |
> | 795 | Delay rentals | 1\. Production Expenses | Exploration and Development Expenses | Operation |
> | 796 | Nonproductive well drilling | 1\. Production Expenses | Exploration and Development Expenses | Operation |
> | 797 | Abandoned leases | 1\. Production Expenses | Exploration and Development Expenses | Operation |
> | 798 | Other exploration | 1\. Production Expenses | Exploration and Development Expenses | Operation |
> | 800 | Natural gas well head purchases | 1\. Production Expenses | Other Gas Supply Expenses | Operation |
> | 800.1 | Natural gas well head purchases, intracompany transfers | 1\. Production Expenses | Other Gas Supply Expenses | Sub-account of [800](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-800>); Operation |
> | 801 | Natural gas field line purchases | 1\. Production Expenses | Other Gas Supply Expenses | Operation |
> | 802 | Natural gas gasoline plant outlet purchases | 1\. Production Expenses | Other Gas Supply Expenses | Operation |
> | 803 | Natural gas transmission line purchases | 1\. Production Expenses | Other Gas Supply Expenses | Operation |
> | 804 | Natural gas city gate purchases | 1\. Production Expenses | Other Gas Supply Expenses | Operation |
> | 804.1 | Liquefied natural gas purchases | 1\. Production Expenses | Other Gas Supply Expenses | Sub-account of [804](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-804>); Operation |
> | 805 | Other gas purchases | 1\. Production Expenses | Other Gas Supply Expenses | Operation |
> | 805.1 | Purchased gas cost adjustments | 1\. Production Expenses | Other Gas Supply Expenses | Sub-account of [805](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-805>); Operation |
> | 806 | Exchange gas | 1\. Production Expenses | Other Gas Supply Expenses | Operation |
> | 807 | Purchased gas expenses | 1\. Production Expenses | Other Gas Supply Expenses | Operation |
> | 808 | — | 1\. Production Expenses | Other Gas Supply Expenses | Not listed on its own in the CFR; Operation |
> | 808.1 | Gas withdrawn from storage—Debt | 1\. Production Expenses | Other Gas Supply Expenses | Sub-account of [808](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-808>); Operation |
> | 808.2 | Gas delivered to storage—Credit | 1\. Production Expenses | Other Gas Supply Expenses | Sub-account of [808](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-808>); Operation |
> | 809 | — | 1\. Production Expenses | Other Gas Supply Expenses | Not listed on its own in the CFR; Operation |
> | 809.1 | Withdrawals of liquefied natural gas held for processing—Debt | 1\. Production Expenses | Other Gas Supply Expenses | Sub-account of [809](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-809>); Operation |
> | 809.2 | Deliveries of natural gas for processing—Credit | 1\. Production Expenses | Other Gas Supply Expenses | Sub-account of [809](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-809>); Operation |
> | 810 | Gas used for compressor station fuel—Credit | 1\. Production Expenses | Other Gas Supply Expenses | Operation |
> | 811 | Gas used for products extraction—Credit | 1\. Production Expenses | Other Gas Supply Expenses | Operation |
> | 812 | Gas used for other utility operations—Credit | 1\. Production Expenses | Other Gas Supply Expenses | Operation |
> | 813 | Other gas supply expenses | 1\. Production Expenses | Other Gas Supply Expenses | Operation |
> | 814 | Operation supervision and engineering | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 815 | Maps and records | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 816 | Wells expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 817 | Lines expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 818 | Compressor station expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 819 | Compressor station fuel and power | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 820 | Measuring and regulating station expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 821 | Purification expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 822 | Exploration and development | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 823 | Gas losses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 824 | Other expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 825 | Storage well royalties | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 826 | Rents | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | — |
> | 830 | Maintenance supervision and engineering | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | Maintenance |
> | 831 | Maintenance of structures and improvements | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | Maintenance |
> | 832 | Maintenance of reservoirs and wells | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | Maintenance |
> | 833 | Maintenance of lines | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | Maintenance |
> | 834 | Maintenance of compressor station equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | Maintenance |
> | 835 | Maintenance of measuring and regulating station equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | Maintenance |
> | 836 | Maintenance of purification equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | Maintenance |
> | 837 | Maintenance of other equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Underground Storage Expenses | Maintenance |
> | 840 | Operation supervision and engineering | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Operation |
> | 841 | Operation labor and expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Operation |
> | 842 | Rents | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Operation |
> | 842.1 | Fuel | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Sub-account of [842](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-842>); Operation |
> | 842.2 | Power | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Sub-account of [842](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-842>); Operation |
> | 842.3 | Gas losses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Sub-account of [842](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-842>); Operation |
> | 843 | — | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Not listed on its own in the CFR; Maintenance |
> | 843.1 | Maintenance supervision and engineering | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Sub-account of [843](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843>); Maintenance |
> | 843.2 | Maintenance of structures and improvements | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Sub-account of [843](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843>); Maintenance |
> | 843.3 | Maintenance of gas holders | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Sub-account of [843](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843>); Maintenance |
> | 843.4 | Maintenance of purification equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Sub-account of [843](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843>); Maintenance |
> | 843.5 | Maintenance of liquefaction equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Sub-account of [843](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843>); Maintenance |
> | 843.6 | Maintenance of vaporizing equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Sub-account of [843](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843>); Maintenance |
> | 843.7 | Maintenance of compressor equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Sub-account of [843](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843>); Maintenance |
> | 843.8 | Maintenance of measuring and regulating equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Sub-account of [843](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843>); Maintenance |
> | 843.9 | Maintenance of other equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Other Storage Expenses | Sub-account of [843](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-843>); Maintenance |
> | 844 | — | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Not listed on its own in the CFR; Operation |
> | 844.1 | Operation supervision and engineering | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [844](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844>); Operation |
> | 844.2 | LNG processing terminal labor and expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [844](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844>); Operation |
> | 844.3 | Liquefaction processing labor and expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [844](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844>); Operation |
> | 844.4 | LNG transportation labor and expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [844](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844>); Operation |
> | 844.5 | Measuring and regulating labor and expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [844](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844>); Operation |
> | 844.6 | Compressor station labor and expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [844](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844>); Operation |
> | 844.7 | Communication system expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [844](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844>); Operation |
> | 844.8 | System control and load dispatching | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [844](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-844>); Operation |
> | 845 | — | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Not listed on its own in the CFR; Operation |
> | 845.1 | Fuel | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [845](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-845>); Operation |
> | 845.2 | Power | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [845](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-845>); Operation |
> | 845.3 | Rents | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [845](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-845>); Operation |
> | 845.4 | Demurrage charges | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [845](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-845>); Operation |
> | 845.5 | Wharfage receipts—credit | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [845](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-845>); Operation |
> | 845.6 | Processing liquefied or vaporized gas by others | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [845](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-845>); Operation |
> | 846 | — | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Not listed on its own in the CFR; Operation |
> | 846.1 | Gas losses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [846](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-846>); Operation |
> | 846.2 | Other expenses | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [846](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-846>); Operation |
> | 847 | — | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Not listed on its own in the CFR; Maintenance |
> | 847.1 | Maintenance supervision and engineering | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [847](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847>); Maintenance |
> | 847.2 | Maintenance of structures and improvements | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [847](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847>); Maintenance |
> | 847.3 | Maintenance of LNG processing terminal equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [847](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847>); Maintenance |
> | 847.4 | Maintenance of LNG transportation equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [847](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847>); Maintenance |
> | 847.5 | Maintenance of measuring and regulating equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [847](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847>); Maintenance |
> | 847.6 | Maintenance of compressor station equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [847](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847>); Maintenance |
> | 847.7 | Maintenance of communication equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [847](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847>); Maintenance |
> | 847.8 | Maintenance of other equipment | 2\. Natural Gas Storage, Terminaling and Processing Expenses | Liquefied Natural Gas Terminaling and Processing Expenses | Sub-account of [847](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-847>); Maintenance |
> | 850 | Operation supervision and engineering | 3\. Transmission Expenses | — | Operation |
> | 851 | System control and load dispatching | 3\. Transmission Expenses | — | Operation |
> | 852 | Communication system expenses | 3\. Transmission Expenses | — | Operation |
> | 853 | Compressor station labor and expenses | 3\. Transmission Expenses | — | Operation |
> | 854 | Gas for compressor station fuel | 3\. Transmission Expenses | — | Operation |
> | 855 | Other fuel and power for compressor stations | 3\. Transmission Expenses | — | Operation |
> | 856 | Mains expenses | 3\. Transmission Expenses | — | Operation |
> | 857 | Measuring and regulating station expenses | 3\. Transmission Expenses | — | Operation |
> | 858 | Transmission and compression of gas by others | 3\. Transmission Expenses | — | Operation |
> | 859 | Other expenses | 3\. Transmission Expenses | — | Operation |
> | 860 | Rents | 3\. Transmission Expenses | — | Operation |
> | 861 | Maintenance supervision and engineering | 3\. Transmission Expenses | — | Maintenance |
> | 862 | Maintenance of structures and improvements | 3\. Transmission Expenses | — | Maintenance |
> | 863 | Maintenance of mains | 3\. Transmission Expenses | — | Maintenance |
> | 864 | Maintenance of compressor station equipment | 3\. Transmission Expenses | — | Maintenance |
> | 865 | Maintenance of measuring and regulating station equipment | 3\. Transmission Expenses | — | Maintenance |
> | 866 | Maintenance of communication equipment | 3\. Transmission Expenses | — | Maintenance |
> | 867 | Maintenance of other equipment | 3\. Transmission Expenses | — | Maintenance |
> | 870 | Operation supervision and engineering | 3\. Transmission Expenses | — | Maintenance |
> | 871 | Distribution load dispatching | 4\. Distribution Expenses | — | Operation |
> | 872 | Compressor station labor and expenses | 4\. Distribution Expenses | — | Operation |
> | 873 | Compressor station fuel and power | 4\. Distribution Expenses | — | Major respondents only; Operation |
> | 874 | Mains and services expenses | 4\. Distribution Expenses | — | Operation |
> | 875 | Measuring and regulating station expenses—General | 4\. Distribution Expenses | — | Operation |
> | 876 | Measuring and regulating station expenses—Industrial | 4\. Distribution Expenses | — | Operation |
> | 877 | Measuring and regulating station expenses—City gate check stations | 4\. Distribution Expenses | — | Operation |
> | 878 | Meter and house regulator expenses | 4\. Distribution Expenses | — | Operation |
> | 879 | Customer installations expenses | 4\. Distribution Expenses | — | Operation |
> | 880 | Other expenses | 4\. Distribution Expenses | — | Operation |
> | 881 | Rents | 4\. Distribution Expenses | — | Operation |
> | 885 | Maintenance supervision and engineering | 4\. Distribution Expenses | — | Maintenance |
> | 886 | Maintenance of structures and improvements | 4\. Distribution Expenses | — | Maintenance |
> | 887 | Maintenance of mains | 4\. Distribution Expenses | — | Maintenance |
> | 888 | Maintenance of compressor station equipment | 4\. Distribution Expenses | — | Maintenance |
> | 889 | Maintenance of measuring and regulating station equipment—General | 4\. Distribution Expenses | — | Maintenance |
> | 890 | Maintenance of measuring and regulating station equipment—Industrial | 4\. Distribution Expenses | — | Maintenance |
> | 891 | Maintenance of measuring and regulating station equipment—City gate check stations | 4\. Distribution Expenses | — | Maintenance |
> | 892 | Maintenance of services | 4\. Distribution Expenses | — | Maintenance |
> | 893 | Maintenance of meters and house regulators | 4\. Distribution Expenses | — | Maintenance |
> | 894 | Maintenance of other equipment | 4\. Distribution Expenses | — | Maintenance |
> | 901 | Supervision | 5\. Customer Accounts Expenses | — | Operation |
> | 902 | Meter reading expenses | 5\. Customer Accounts Expenses | — | Operation |
> | 903 | Customer records and collection expenses | 5\. Customer Accounts Expenses | — | Operation |
> | 904 | Uncollectible accounts | 5\. Customer Accounts Expenses | — | Operation |
> | 905 | Miscellaneous customer accounts expenses | 5\. Customer Accounts Expenses | — | Operation |
> | 907 | Supervision | 6\. Customer Service and Informational Expenses | — | Operation |
> | 908 | Customer assistance expenses | 6\. Customer Service and Informational Expenses | — | Operation |
> | 909 | Informational and instructional advertising expenses | 6\. Customer Service and Informational Expenses | — | Operation |
> | 910 | Miscellaneous customer service and informational expenses | 6\. Customer Service and Informational Expenses | — | Operation |
> | 911 | Supervision | 7\. Sales Expenses | — | Operation |
> | 912 | Demonstrating and selling expenses | 7\. Sales Expenses | — | Operation |
> | 913 | Advertising expenses | 7\. Sales Expenses | — | Operation |
> | 914 | \[Reserved\] | 7\. Sales Expenses | — | Reserved; Operation |
> | 915 | \[Reserved\] | 7\. Sales Expenses | — | Reserved; Operation |
> | 916 | Miscellaneous sales expenses | 7\. Sales Expenses | — | Operation |
> | 920 | Administrative and general salaries | 8\. Administrative and General Expenses | — | Operation |
> | 921 | Office supplies and expenses | 8\. Administrative and General Expenses | — | Operation |
> | 922 | Administrative expenses transferred—Credit | 8\. Administrative and General Expenses | — | Operation |
> | 923 | Outside services employed | 8\. Administrative and General Expenses | — | Operation |
> | 924 | Property insurance | 8\. Administrative and General Expenses | — | Operation |
> | 925 | Injuries and damages | 8\. Administrative and General Expenses | — | Operation |
> | 926 | Employee pensions and benefits | 8\. Administrative and General Expenses | — | Operation |
> | 927 | Franchise requirements | 8\. Administrative and General Expenses | — | Operation |
> | 928 | Regulatory commission expenses | 8\. Administrative and General Expenses | — | Operation |
> | 929 | Duplicate charges—Credit | 8\. Administrative and General Expenses | — | Operation |
> | 930 | — | 8\. Administrative and General Expenses | — | Not listed on its own in the CFR; Operation |
> | 930.1 | General advertising expenses | 8\. Administrative and General Expenses | — | Sub-account of [930](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-930>); Operation |
> | 930.2 | Miscellaneous general expenses | 8\. Administrative and General Expenses | — | Sub-account of [930](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-930>); Operation |
> | 931 | Rents | 8\. Administrative and General Expenses | — | Operation |
> | 932 | Maintenance of general plant | 8\. Administrative and General Expenses | — | Maintenance |
> | 807.1 | Well expenses—Purchased gas | 1\. Production Expenses | Other Gas Supply Expenses | Sub-account of [807](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-807>); Operation |
> | 807.2 | Operation of purchased gas measuring stations | 1\. Production Expenses | Other Gas Supply Expenses | Sub-account of [807](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-807>); Operation |
> | 807.3 | Maintenance of purchased gas measuring stations | 1\. Production Expenses | Other Gas Supply Expenses | Sub-account of [807](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-807>); Operation |
> | 807.4 | Purchased gas calculations expenses | 1\. Production Expenses | Other Gas Supply Expenses | Sub-account of [807](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-807>); Operation |
> | 807.5 | Other purchased gas expenses | 1\. Production Expenses | Other Gas Supply Expenses | Sub-account of [807](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html#ferc2-account-807>); Operation |
